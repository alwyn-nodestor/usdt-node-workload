# blockline-usdt node (route A: full snapshot on this host)

Decided 2026-11-07: the TRON **full node** runs on this host from the official FullNode snapshot **with internal
transactions**. Management cleared exceeding the 1 TB monthly traffic allowance for the download only. PLAN.md revision 4
(extract once, then go lite) describes the whole route; this page covers the node.

## Facts measured on 2026-11-07

| | |
|---|---|
| Snapshot | `http://35.247.128.170/backup20261106/FullNode_output-directory.tgz`, 3,926,337,977,624 bytes, md5 `72a47d2c4e600c37e63d2f1acfc9256e` |
| Download speed | about 29.5 MB/s (20 s sample): about 37 hours for the stream |
| Free disk | 5.5 TB on `/` (shared with BTC and the forks) |
| Traffic guard | counts rx + tx; stops `bitcoind` at 950 GB unless the month is in `limits_off_months`. November 2026 is listed in the BTC and ZEC configs (owner, 2026-11-07), so neither guard stops a node this month |
| Port 8090 | taken by blockline-btc's hot service, so the node uses 18090/18091 (HTTP) and 50551/50561 (gRPC) |
| Firewall | the provider's external (physical) firewall NATs public 47.29.26.7 to this VM's only address, 10.120.130.105. Forwarded: SSH on 7722, and TRON peer port 18888 TCP and UDP (2026-11-26). The node's API ports (18090, 18091, gRPC) and the status page are not forwarded. Host ufw is disabled (`/etc/ufw/ufw.conf` ENABLED=no) and stays off |

## Pinned runtime

java-tron `GreatVoyage-v4.8.2.4` (FullNode.jar and Toolkit.jar by sha256, and TRON's release GPG key
`1254 F859 D2B1 BD9F 66E7 107D F859 BCB4 4A28 290B`), Eclipse Temurin `jdk8u512-b09` by sha256, and the release's own
`config.conf` by sha256 with the edits listed in `lib/usdt_node.py` (10 peers, internal transactions and featured
internal transactions saved, constant calls on for `balanceOf`, PBFT off, ports above, history queries kept open for
after go-lite). Heap 12 GB; no soft memory limit (the page cache of the database must fit), hard cap 96 GB; `vm.maxTimeRatio = 20`
(PLAN.md change 24).

## Running it

One command does the whole sequence (units → install → ClickHouse → snapshot → node → wait for sync → ETL → status
page) and is safe to re-run; each step checks before it acts, and stopping the script stops nothing under systemd:

```sh
bin/usdt-up                      # as usdt (or debian); log in state/logs/up.log
bin/usdt-status                  # one-screen check; exit 0 OK, 1 working, 2 attention
bin/usdt-status --watch          # live view in the terminal (the status page on 8288 is the graphical one)
```

The node was deleted on 2026-11-16 (`/srv/blockline-usdt/sample/README.md`), along with its units: run the root
bootstrap first. A new snapshot is a fresh ~3.9 TB download. The steps by hand:

```sh
sudo bash /home/debian/projects/blockline-usdt/bootstrap/usdt-bootstrap.sh     # once, root
sudo -u usdt /home/usdt/blockline-usdt/bin/blockline-usdt install               # JDK, jars, config
sudo systemctl start blockline-usdt-snapshot                                    # stream + verify, then node starts
sudo -u usdt /home/usdt/blockline-usdt/bin/blockline-usdt status                # progress / node head
journalctl -u blockline-usdt-snapshot -f
```

The stream resumes a dropped connection at the byte it stopped (HTTP Range, one connection at a time; the mirror warns
that parallel or segmented downloads get 404). It stops if free disk would fall below 200 GB. The node unit will not
start until `.snapshot-verified` exists (md5 matched and `output-directory/database` present).

## Catching up from a newer snapshot (automatic)

The node started from the 2026-11-06 snapshot on 2026-11-22 and could not catch up over peers: the public nodes it
found were full (`TOO_MANY_PEERS`) and it held 0-1 peers at 0.03-0.14 blocks/s, under the chain's 0.33. Since
2026-11-26 a watchdog handles that case with no one at the keyboard:

`blockline-usdt-catchup.timer` runs `blockline-usdt catchup` every 15 minutes as the `usdt` user. Each run:

1. Records the node's head and measures its import speed over the last 6 hours.
2. Node under 24 h behind (`BLOCKLINE_USDT_CATCHUP_BEHIND_H`): nothing to do. A download in flight is stopped, a
   downloaded snapshot deleted, and the previous database deleted 24 h after a swap.
3. Further behind, and at its speed the gap would take over 48 h to close (`BLOCKLINE_USDT_CATCHUP_MAX_ETA_H`), or
   never: it lists the mirror (`http://35.247.128.170/backupYYYYMMDD`), takes the newest snapshot with a published md5
   that is at least 2 days ahead of the node's head, and starts `blockline-usdt-snapshot-next`: the snapshot streams
   into `node/next/` (about 22 MB/s, ~2 days; 8 connections, the mirror refuses more) while the node keeps running.
4. Once the md5 has matched: stops the ETL and the node, swaps the databases (renames, seconds), starts the node and
   waits up to 30 min for its API, then starts the ETL, which pauses itself until the node has caught up. If the node
   does not come up, the old database is swapped back and that snapshot is never tried again (`bad` in the state).

Its state and last decision: `/srv/blockline-usdt/state/catchup.json`, the status page's snapshot panel, and
`journalctl -u blockline-usdt-catchup`. Root is not needed at run time: `/etc/polkit-1/rules.d/49-blockline-usdt.rules`
(`systemd/49-blockline-usdt.rules`) lets `usdt` start, stop and restart the node, ETL, history and snapshot-next units,
nothing else. Disk: the old database (~4 TB) is deleted before a new download starts; free space is checked first.

By hand, the same steps are `blockline-usdt snapshot-next` and, with the node stopped, `blockline-usdt swap-snapshot`.

## First checks once the node runs (Phase 0)

1. The earliest block whose `gettransactioninfobyblocknum` carries internal transactions (the mirror does not say).
2. `getblockbynum` and `gettransactioninfobyblocknum` answer for a 2018 and a 2019 block on 18090 and 18091.
3. Catch-up speed to the head (the snapshot is from 2026-11-06, so about a day of blocks).
4. Node traffic per day once synced (budget: 300 GB a month).
