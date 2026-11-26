"""blockline-usdt status page: the node, the snapshot stream and the ETL. Read-only.

  python3 dashboard/server.py [--port 8288] [--bind ADDR ...]   (the blockline-usdt-dashboard unit runs this)
  --bind is repeatable and defaults to 127.0.0.1; each address listed is also accepted as a Host name.
  ssh -L 8288:127.0.0.1:8288 debian@<server>     then open http://localhost:8288 on your own machine

Sources, all local; nothing here writes or calls out:
  - systemd: the blockline-usdt units (state, memory, restarts)
  - /srv/blockline-usdt/state/snapshot.json, written by `blockline-usdt snapshot`
  - /srv/blockline-usdt/state/snapshot-next.json, written by `blockline-usdt snapshot-next`
  - the node's HTTP APIs on 127.0.0.1:18090 (head) and 18091 (solidified)
  - /srv/blockline-usdt/state/etl.json, written by the ETL once it exists (contract in docs/DASHBOARD.md)
  - /srv/blockline-shared/bandwidth.json, the host traffic ledger
  - journalctl, when the service may read the journal
  - the history plan and every range worker's cursor (state/etl-history.json, state/etl-range-*.json)
  - ClickHouse on 127.0.0.1:18123, read-only SELECTs: table sizes, merges, and the investigation signals
    (blacklist events, activations, watched contracts...), refreshed in a background thread
  - /proc/pressure (I/O and CPU stall) and /proc/self/mounts (which filesystem holds the data root)
Stdlib only, so it runs on the system python3 with no virtualenv.
"""
import argparse
import collections
import json
import os
import shutil
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(os.environ.get("BLOCKLINE_USDT_ROOT", "/srv/blockline-usdt"))
STATE = ROOT / "state"
NODE = ROOT / "node"
LEDGER = Path("/srv/blockline-shared/bandwidth.json")
PAGE = Path(__file__).with_name("index.html")
HTTP_PORT, SOLIDITY_PORT = 18090, 18091
UNITS = ["blockline-usdt-snapshot", "blockline-usdt-snapshot-next", "blockline-usdt-catchup", "blockline-usdt-node", "blockline-usdt-clickhouse", "blockline-usdt-etl",
         "blockline-usdt-history",
         "blockline-usdt-dashboard"]
LOGS = {"snapshot": "blockline-usdt-snapshot", "snapshot-next": "blockline-usdt-snapshot-next", "catchup": "blockline-usdt-catchup", "node": "blockline-usdt-node", "etl": "blockline-usdt-etl",
        "history": "blockline-usdt-history", "clickhouse": "blockline-usdt-clickhouse"}
LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "[::1]", ""})
SAMPLE_EVERY, SAMPLES = 60, 24 * 60  # one point a minute, a day of history (in memory; restarts start empty)
CH_URL = os.environ.get("BLOCKLINE_USDT_CH", "http://127.0.0.1:18123/")
CH_DB = os.environ.get("BLOCKLINE_USDT_CH_DB", "usdt")
EPOCH = 201_600            # blocks per epoch (etl/store.py)
CH_EVERY, SIGNALS_EVERY = 60, 300   # seconds between ClickHouse size and investigation-signal refreshes
DAY_BLOCKS = 28_800        # one day of TRON blocks (3 s)


def host_of(header):
    header = (header or "").strip().lower()
    if header.startswith("["):
        return header.split("]", 1)[0] + "]"
    return header.rsplit(":", 1)[0] if header.count(":") == 1 else header


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as err:
        return {"error": f"unreadable: {err}"}


def api(path, port):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as r:
            return json.load(r)
    except Exception as err:  # noqa: BLE001 - the page must always render
        return {"error": str(err)}


def unit(name):
    props = "LoadState,ActiveState,SubState,ActiveEnterTimestamp,MemoryCurrent,NRestarts,Result,IPIngressBytes,IPEgressBytes"
    try:
        out = subprocess.run(["systemctl", "show", f"{name}.service", "-p", props],
                             capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.TimeoutExpired) as err:
        return {"error": str(err)}
    info = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    for key in ("MemoryCurrent", "NRestarts", "IPIngressBytes", "IPEgressBytes"):
        info[key] = int(info[key]) if info.get(key, "").isdigit() else None
    return info


def journal(name, lines=60):
    try:
        out = subprocess.run(["journalctl", "-u", f"{name}.service", "-n", str(lines), "--no-pager", "-o", "short-iso", "-q"],
                             capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired) as err:
        return [f"journalctl failed: {err}"]
    text = out.stdout.strip()
    logfile = ROOT / "state" / "logs" / f"{name.removeprefix('blockline-usdt-')}.log"
    if not text and logfile.exists():   # a process started by hand (nohup) logs to a file instead of the journal
        with open(logfile, "rb") as f:
            f.seek(max(0, f.seek(0, 2) - 20000))
            return f.read().decode("utf-8", "replace").splitlines()[-lines:]
    if not text:
        return ["(no entries, or this service may not read the journal: add it to the systemd-journal group)"]
    return text.splitlines()


def block_summary(block):
    if not block or "error" in block:
        return {"error": (block or {}).get("error", "no answer")}
    raw = block.get("block_header", {}).get("raw_data", {})
    ts = raw.get("timestamp")
    return {"number": raw.get("number"), "timestamp": ts,
            "behind_s": None if ts is None else round(time.time() - ts / 1000, 1),
            "txs": len(block.get("transactions", []))}


def node_view():
    head = block_summary(api("/wallet/getnowblock", HTTP_PORT))
    if "error" in head:
        return {"up": False, "error": head["error"]}
    solid = block_summary(api("/walletsolidity/getnowblock", SOLIDITY_PORT))
    info = api("/wallet/getnodeinfo", HTTP_PORT)
    cfg = info.get("configNodeInfo", {}) if isinstance(info, dict) else {}
    machine = info.get("machineInfo", {}) if isinstance(info, dict) else {}
    # the network head is not known without asking outside; estimate it from the clock (one block every 3 s)
    expected = None if head.get("timestamp") is None else head["number"] + max(0, int(head["behind_s"] // 3))
    return {"up": True, "head": head, "solid": solid, "expected_head": expected,
            "peers": info.get("currentConnectCount"), "active_peers": info.get("activeConnectCount"),
            "version": cfg.get("codeVersion"), "p2p_version": cfg.get("p2pVersion"),
            "jvm_used": machine.get("javaHeapUsed") if isinstance(machine, dict) else None,
            "jvm_max": machine.get("jvmTotalMemory") if isinstance(machine, dict) else None}


def history_view():
    """The history plan and every range worker's cursor (one per epoch it has started)."""
    plan = read_json(STATE / "etl-history.json")
    workers = []
    for p in sorted(STATE.glob("etl-range-*.json")):
        c = read_json(p) or {}
        if "start_block" not in c:
            continue
        workers.append({k: c.get(k) for k in ("start_block", "stop_block", "next_block", "blocks_per_s", "blocks_done",
                                               "started", "updated", "finished", "error")})
    done = sum(max(0, (w["next_block"] or 0) - (w["start_block"] or 0)) for w in workers)
    return {"plan": plan, "workers": workers, "blocks_done": done, "epoch": EPOCH}


def pressure():
    """Share of time some / all tasks stalled on I/O and CPU (/proc/pressure, %), avg10 and avg60."""
    out = {}
    for kind in ("io", "cpu", "memory"):
        try:
            for line in Path(f"/proc/pressure/{kind}").read_text().splitlines():
                level, *fields = line.split()
                vals = dict(f.split("=") for f in fields)
                out[f"{kind}_{level}"] = {"avg10": float(vals["avg10"]), "avg60": float(vals["avg60"])}
        except (OSError, ValueError, KeyError):
            pass
    return out


def mount_of(path):
    """Filesystem holding `path`: mount point, source and type (an NFS data root slows the node's database)."""
    real = os.path.realpath(path)
    best = None
    try:
        for line in Path("/proc/self/mounts").read_text().splitlines():
            src, target, fstype = line.split()[:3]
            target = target.replace("\\040", " ")
            if (real == target or real.startswith(target.rstrip("/") + "/")) and (best is None or len(target) > len(best[1])):
                best = (src, target, fstype)
    except OSError:
        return None
    return None if best is None else {"source": best[0], "mount": best[1], "fstype": best[2], "path": real}


def ch_query(sql, timeout=20):
    """One read-only SELECT against ClickHouse -> list of rows (dicts). Raises on any error."""
    params = urllib.parse.urlencode({"readonly": 1, "max_execution_time": timeout, "default_format": "JSONCompact"})
    req = urllib.request.Request(CH_URL + "?" + params, data=sql.encode())
    with urllib.request.urlopen(req, timeout=timeout + 5) as r:
        res = json.load(r)
    names = [m["name"] for m in res["meta"]]
    return [dict(zip(names, row)) for row in res["data"]]


class ClickHouseStats:
    """Refreshed in the background so the page never waits on ClickHouse: table sizes every minute, the
    investigation signals every 5 minutes (small tables, or the last day of USDT legs only)."""

    def __init__(self):
        self.data = {"tables": None, "signals": None, "error": None, "updated": None, "signals_updated": None}
        self.lock = threading.Lock()

    def get(self):
        with self.lock:
            return dict(self.data)

    def _set(self, **kw):
        with self.lock:
            self.data.update(kw)

    def refresh_tables(self):
        db = CH_DB
        tables = ch_query(f"SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes, "
                          f"sum(data_uncompressed_bytes) AS raw, count() AS parts FROM system.parts "
                          f"WHERE database = '{db}' AND active GROUP BY table ORDER BY table")
        merges = ch_query(f"SELECT count() AS n, round(avg(progress), 3) AS progress FROM system.merges WHERE database = '{db}'")
        disks = ch_query("SELECT name, path, free_space AS free, total_space AS total FROM system.disks")
        info = ch_query("SELECT version() AS version, uptime() AS uptime")
        inserts = None
        try:   # rows written in the last 10 minutes, when the query log is on
            inserts = ch_query(f"SELECT sum(written_rows) AS rows FROM system.query_log WHERE event_time > now() - 600 "
                               f"AND type = 'QueryFinish' AND query_kind = 'Insert' AND has(databases, '{db}')")[0]["rows"]
        except Exception:  # noqa: BLE001 - optional
            pass
        self._set(tables=tables, merges=merges[0] if merges else None, disks=disks, info=info[0] if info else None,
                  inserts_10min=inserts, error=None, updated=int(time.time()))

    def refresh_signals(self):
        db = CH_DB
        q = {
            "admin": f"SELECT event, count() AS n, sum(toInt128OrZero(ifNull(amount_dec, ''))) AS amount, "
                     f"max(block) AS last_block FROM {db}.usdt_admin GROUP BY event ORDER BY n DESC",
            "listed_now": f"SELECT countIf(listed) AS listed, count() AS ever FROM {db}.blacklist_current",
            "latest_blacklist": f"SELECT tron(assumeNotNull(address)) AS address, event, toString(ts) AS ts, block, "
                                f"lower(hex(tx_hash)) AS tx FROM {db}.usdt_admin WHERE event IN "
                                f"('AddedBlackList', 'RemovedBlackList', 'DestroyedBlackFunds') "
                                f"ORDER BY block DESC, log_index DESC LIMIT 8",
            "multisig": f"SELECT contract_name, countIf(selector = 'c6427474') AS submissions, count() AS calls, "
                        f"max(block) AS last_block FROM {db}.watched_calls GROUP BY contract_name",
            "activations": f"SELECT method, count() AS n FROM {db}.account_activations GROUP BY method ORDER BY n DESC",
            "tokens": f"SELECT token, count() AS n, uniqExact(tx_hash) AS txs FROM {db}.token_transfers GROUP BY token ORDER BY n DESC",
            "signers": f"SELECT contract_type, count() AS n FROM {db}.tx_signers GROUP BY contract_type ORDER BY n DESC LIMIT 6",
            # The last day of chain held, from usdt_tx_costs (sorted by block, so this stays cheap at any size; the
            # legs table is sorted by address and would be scanned whole). A direct zero-value transferFrom is the
            # poisoning signature; poisoning through batch contracts is only in usdt_legs.spoofed.
            "poisoning_day": f"SELECT countIf(method = 'transferFrom' AND call_value_dec = '0') AS n_zero_transfer_from, "
                             f"count() AS n_usdt_txs, uniqExactIf(caller, method = 'transferFrom' AND "
                             f"call_value_dec = '0') AS n_poisoners FROM {db}.usdt_tx_costs "
                             f"WHERE block > (SELECT max(block) FROM {db}.block_headers) - {DAY_BLOCKS}",
            "names": f"SELECT count() AS n FROM {db}.account_names",
        }
        out, errors = {}, {}
        for key, sql in q.items():
            try:
                out[key] = ch_query(sql, timeout=30)
            except Exception as err:  # noqa: BLE001 - one slow or missing query must not hide the others
                errors[key] = str(err)[:200]
        self._set(signals=out, signal_errors=errors, signals_updated=int(time.time()))

    def run(self):
        last_signals = 0
        while True:
            try:
                self.refresh_tables()
            except Exception as err:  # noqa: BLE001 - ClickHouse down: show it, keep trying
                self._set(error=str(err)[:300], updated=int(time.time()))
            if time.time() - last_signals >= SIGNALS_EVERY:
                last_signals = time.time()
                try:
                    self.refresh_signals()
                except Exception as err:  # noqa: BLE001
                    self._set(signal_errors={"all": str(err)[:300]})
            time.sleep(CH_EVERY)


class Sampler:
    """Keeps a day of one-a-minute points (snapshot bytes, node head, ETL block, history blocks, ClickHouse rows,
    I/O stall) for the rate charts."""

    def __init__(self):
        self.points = collections.deque(maxlen=SAMPLES)
        self.lock = threading.Lock()

    def take(self, snapshot, node, etl, history=None, ch=None, psi=None):
        tables = (ch or {}).get("tables") or []
        point = {"t": int(time.time()),
                 "snap": (snapshot or {}).get("bytes"),
                 "head": node.get("head", {}).get("number") if node.get("up") else None,
                 "solid": node.get("solid", {}).get("number") if node.get("up") else None,
                 "etl": ((etl or {}).get("live") or {}).get("last_block"),
                 "hist": (history or {}).get("blocks_done"),
                 "rows": sum(int(t["rows"]) for t in tables) if tables else None,
                 "bytes": sum(int(t["bytes"]) for t in tables) if tables else None,
                 "io": ((psi or {}).get("io_full") or {}).get("avg60")}
        with self.lock:
            self.points.append(point)

    def series(self):
        with self.lock:
            return list(self.points)

    def run(self, collector):
        while True:
            try:
                view = collector.collect(fresh=True)
                self.take(view["snapshot"], view["node"], view["etl"], view["history"], view["clickhouse"],
                          view["pressure"])
            except Exception:  # noqa: BLE001 - never let the sampler die
                pass
            time.sleep(SAMPLE_EVERY)


class Collector:
    def __init__(self):
        self.cache, self.cached_at = None, 0.0
        self.lock = threading.Lock()
        self.sampler = Sampler()
        self.ch = ClickHouseStats()

    def collect(self, fresh=False):
        with self.lock:
            if not fresh and self.cache and time.time() - self.cached_at < 3:
                return self.cache
        usage = shutil.disk_usage(ROOT)
        mem = {}
        try:
            for line in Path("/proc/meminfo").read_text().splitlines():
                key, val = line.split(":", 1)
                mem[key] = int(val.split()[0]) * 1024
        except OSError:
            pass
        view = {
            "now": int(time.time()),
            "units": {name: unit(name) for name in UNITS},
            "snapshot": read_json(STATE / "snapshot.json"),
            "snapshot_verified": (NODE / ".snapshot-verified").exists(),
            # a newer snapshot streamed beside the live database (`blockline-usdt snapshot-next`)
            "snapshot_next": read_json(STATE / "snapshot-next.json"),
            "snapshot_next_waiting": (NODE / "next" / ".snapshot-verified").exists(),
            "catchup": read_json(STATE / "catchup.json"),   # the catch-up watchdog's last decision
            "node": node_view(),
            "etl": read_json(STATE / "etl.json"),
            "disk": {"total": usage.total, "used": usage.used, "free": usage.free},
            "memory": {"total": mem.get("MemTotal"), "available": mem.get("MemAvailable")},
            "load": os.getloadavg(),
            "cpus": os.cpu_count(),
            "traffic": read_json(LEDGER),
            "history": history_view(),
            "clickhouse": self.ch.get(),
            "pressure": pressure(),
            "data_mount": mount_of(ROOT),
        }
        with self.lock:
            self.cache, self.cached_at = view, time.time()
        return view


def handler(collector, allowed_hosts):
    class Handler(BaseHTTPRequestHandler):
        def send(self, code, body, kind):
            data = body if isinstance(body, bytes) else body.encode()
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            # only the addresses it listens on (and loopback names); other Host names would be DNS rebinding
            if host_of(self.headers.get("Host")) not in allowed_hosts:
                return self.send(421, "this page answers only on the addresses it listens on", "text/plain")
            url = urlparse(self.path)
            if url.path == "/":
                self.send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
            elif url.path == "/api/status":
                view = dict(collector.collect())
                view["series"] = collector.sampler.series()
                self.send(200, json.dumps(view), "application/json")
            elif url.path == "/api/log":
                name = LOGS.get(parse_qs(url.query).get("unit", [""])[0])
                if not name:
                    return self.send(400, "unknown unit", "text/plain")
                self.send(200, json.dumps(journal(name)), "application/json")
            else:
                self.send(404, "not found", "text/plain")

        def log_message(self, *args):  # quiet: the page polls every few seconds
            pass
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=8288)
    parser.add_argument("--bind", action="append", metavar="ADDR",
                        help="address to listen on; repeat for several (default 127.0.0.1)")
    parser.add_argument("--allow-host", action="append", default=[], metavar="NAME",
                        help="extra Host name to accept without binding it, e.g. a public IP NAT'd to a bound address")
    args = parser.parse_args()
    binds = list(dict.fromkeys(args.bind or ["127.0.0.1"]))
    allowed = LOCAL_HOSTS | {b.lower() for b in binds} | {f"[{b.lower()}]" for b in binds if ":" in b}
    allowed |= {h.lower() for h in args.allow_host}
    collector = Collector()
    threading.Thread(target=collector.ch.run, daemon=True).start()
    threading.Thread(target=collector.sampler.run, args=(collector,), daemon=True).start()
    servers = [ThreadingHTTPServer((b, args.port), handler(collector, allowed)) for b in binds]
    for b in binds:
        print(f"blockline-usdt status on http://{f'[{b}]' if ':' in b else b}:{args.port}", flush=True)
    for s in servers[1:]:
        threading.Thread(target=s.serve_forever, daemon=True).start()
    servers[0].serve_forever()


if __name__ == "__main__":
    main()
