# Status page

One read-only page on `127.0.0.1:8288` and the LAN address `10.120.130.105:8288` (PLAN.md 2.2, 2.5) that shows the snapshot stream, the node and the ETL.
`dashboard/server.py` (stdlib Python, no virtualenv) serves `dashboard/index.html` and a JSON feed; the page refreshes
every 5 seconds. It writes nothing and calls nothing outside the machine.

On the LAN, open http://10.120.130.105:8288 directly. It has no login, so anyone who can reach that address can read
it. The addresses come from `--bind` in the unit (repeatable; default 127.0.0.1 only). From elsewhere, use an SSH tunnel
(SSH listens on port 7722):

    ssh -p 7722 -L 8288:127.0.0.1:8288 blocklineadm@10.120.130.105
    # then http://localhost:8288

It runs as the `blockline-usdt-dashboard` unit (user `usdt`, in the `systemd-journal` group so the log panel can read
the snapshot, node and ETL logs). `sudo systemctl restart blockline-usdt-dashboard` after a `git pull`.
Requests with any Host other than 127.0.0.1 / localhost or a `--bind` address get 421, so a web page cannot read it by DNS rebinding.

## What it shows

| Panel | What it answers | Source |
|---|---|---|
| Pipeline | where data is moving right now: node → ETL → ClickHouse → investigation data, with blocks/s and rows/min on each link; the lifecycle from snapshot to go-lite below it | the panels below |
| Headline figures | history extracted (and finish date at the current speed), rows written a minute, size on disk and compression, how far the node is behind the network | the panels below |
| Chain coverage | one square per epoch (201,600 blocks): done, being extracted (filled to its progress), waiting, failed, live; hover for blocks and approximate chain date | `state/etl-history.json`, `state/etl-range-*.json` |
| History workers | each running worker: epoch, chain date, progress, speed, time left, last write (silent for 15 min = warning) | `state/etl-range-*.json` |
| TRON node | head, solidified, import speed against the chain's 0.33 blocks/s, catch-up estimate or "falling behind" | `/wallet/getnowblock`, `/wallet/getnodeinfo` on 18090, `/walletsolidity/getnowblock` on 18091 |
| Live ETL | last block, lag behind the solidified head, per-block checks | `state/etl.json` (contract below) |
| Trends | history blocks/s, rows/s, node import against chain speed, disk stall, ClickHouse growth | one sample a minute, in memory |
| ClickHouse | every table grouped by purpose, with what it holds, rows, size, share, compression, parts; merges, disk, version | `system.parts`, `system.merges`, `system.disks` (every minute) |
| Investigation signals | Tether freezes and destroyed funds, freezes submitted to the multisig, activations, address poisoning in the last day, swaps into other stablecoins, non-owner signers, GasFree, account names, latest blacklist events | small `usdt` tables and the last day of `usdt_tx_costs` (every 5 minutes) |
| Host | time stalled on disk / CPU / memory (`/proc/pressure`), which filesystem holds the data (an NFS data root is flagged), disk, memory, load, traffic | `/proc`, `/srv/blockline-shared/bandwidth.json` |
| Snapshot, Services, Log | as before; the log has history, etl, node, clickhouse and snapshot tabs | `snapshot.json`, `systemctl show`, `journalctl` |

ClickHouse is read with `readonly=1` and a time limit on each query, in a background thread, so a slow or stopped
ClickHouse never delays the page. The investigation queries touch only small tables or `usdt_tx_costs` (sorted by
block); `usdt_legs` is sorted by address and is never scanned from here.

The rate charts come from one sample a minute kept in memory (a day); they start empty when the page server restarts.
"Blocks to go" for the node is estimated from the clock (one block every 3 s), not asked of the network. Chain dates
on the coverage map are estimated the same way from block 0 (2018-06-25).

## ETL contract: `state/etl.json`

The ETL (`etl/run.py live`, docs/ETL.md) reports by rewriting this file atomically (write a temp file, then rename) at least once a
minute. Every field is optional; the page shows what is present. The page marks the ETL "stalled?" when `updated` is
more than 5 minutes old.

```json
{
  "updated": "2026-11-20 12:00:00",          // UTC, "YYYY-MM-DD HH:MM:SS"
  "phase": "2",                              // current plan phase: "0", "1", "2" or "3"
  "phases": {"0": "done", "1": "run"},       // optional override per phase: done | run | wait | fail
  "state": "running",                        // short word for the badge
  "history": {"next_block": 30000000, "target_block": 77000000, "blocks_per_s": 52.3, "workers": 4},
  "live":    {"start_block": 87915000, "last_block": 87930000, "lag_blocks": 1, "solid_head": 87930001,
              "blocks_per_s": 0.33, "blocks_done": 15000},
  "epochs":  {"sealed": 30, "total": 77},
  "rows":    {"usdt_transfers": 123456789},
  "store":   "clickhouse",
  "storage": {"usdt_legs": {"rows": 246913578, "bytes": 9876543210}},   // per ClickHouse table, shown on the page
  "checks":  {"continuity": "pass", "no negative balance": "pending"},   // pass | fail | pending
  "error": null                              // a message here turns the badge red
}
```
