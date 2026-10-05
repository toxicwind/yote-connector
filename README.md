# yote-connector

Bridge connector: the cell-side HTTP/WS bridge at `127.0.0.1:18301` that the
`yote-conn` CLI talks to. Proxies exec/health traffic to the yote box.

## Files

- `connector.py` — the connector itself (HTTP + WS lanes, /health, exec proxy)
- `supervise-connector.py` — supervisor: wraps connector.py, classifies deaths
  (signal vs exit code), restarts
- `start-detached.py` — detached launcher (PPID 1, own SID)
- `death-watch.py` — death watcher
- `yote-connector.service` — systemd unit

## Deploy

Canonical cell-side deploy: `~/workspace/bin/deploy-yote-connector`
(pulls from here, verifies SHA256, restarts under the supervisor).

Fix discipline: every fix is a commit on main, pushed, remote SHA verified.
Never edit the live files without committing.
