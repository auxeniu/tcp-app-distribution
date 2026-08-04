# TCP Application Distribution

Multi-client application distribution over TCP: custom framed binary protocol, push-based updates, SHA-256 integrity verification, and reconnect sync.

A multi-threaded server publishes application binaries; connected clients download them and later receive live `PUSH_UPDATE` notifications when a new version is published. Offline clients catch up automatically through `CHECK_UPDATES` on reconnect.

## Features

- **Length-prefixed framing** — 4-byte big-endian header length + JSON metadata + optional binary payload
- **Request/response correlation** — every message carries a `request_id`; pushes use a separate server-side counter
- **Download + ACK flow** — file transfer is confirmed only after SHA-256 verification and durable disk write
- **Server push updates** — publish once; each eligible connected client receives the new binary asynchronously
- **Deferred installs** — locked apps store updates under `pending_updates/`; a retry worker applies them atomically with `os.replace`
- **Reconnect reconciliation** — clients report installed versions; the server resyncs its download registry and returns missing updates
- **Multi-instance isolation** — each client process can use a dedicated workspace under `client_instances/`
- **Docker-ready server** — `docker compose up --build` exposes port `9000` with persisted manifests and binaries

## Architecture

```mermaid
flowchart LR
  subgraph clients [Clients]
    A[client_a]
    B[client_b]
  end

  subgraph server [Server]
    Acc[Accept loop]
    H[Per-socket handler]
    SM[StateManager]
    Pub[Publisher]
  end

  A -->|TCP :9000| Acc
  B -->|TCP :9000| Acc
  Acc --> H
  H --> SM
  Pub --> SM
  Pub -.->|pending_pushes| H
  H -->|FILE_TRANSFER / PUSH_UPDATE| A
  H -->|FILE_TRANSFER / PUSH_UPDATE| B
```

| Component | Role |
|-----------|------|
| `server/` | Accepts connections, serves apps, publishes versions, tracks downloads |
| `client/` | Interactive CLI client: list, download, check, lock/unlock, reconnect sync |
| `shared/` | Protocol framing, constants, SHA-256 helpers |
| `client_instances/` | Isolated per-client workspaces for demos and validation |

Concurrency model: one dedicated handler thread per socket. The publisher never writes to sockets directly — it enqueues push tasks; handlers drain them when idle and not waiting for an ACK.

## Tech stack

- Python 3.12 (3.10+ recommended)
- Standard library only (`socket`, `select`, `threading`, `json`, `struct`, `hashlib`)
- Docker / Docker Compose for the server

## Quick start

### Prerequisites

- Python 3.10+
- Docker Desktop (optional, for containerized server)

### 1. Generate demo binaries

```bash
python generate_demo_apps.py
```

Creates deterministic payloads for `calculator.exe`, `notes.exe`, and `game.exe`, and resets server JSON state.

### 2. Start the server

Local:

```bash
python -m server.src.server_main
```

Docker:

```bash
docker compose up --build
```

Server console commands: `help`, `publish <app_name>`, `apps`, `clients`, `exit`.

### 3. Start clients

```bash
python -m client.src.main_client --client-id client_a --client-instance client_a
python -m client.src.main_client --client-id client_b --client-instance client_b
```

Client commands: `list`, `download <app>`, `check`, `lock <app>`, `unlock <app>`, `state`, `pending`, `exit`.

### 4. Publish an update

1. Overwrite the binary under `server/apps/` (same filename).
2. In the server console: `publish calculator.exe`
3. Connected clients that previously downloaded the app receive `PUSH_UPDATE`.

## Protocol snapshot

Every wire message:

```text
[4 bytes: JSON length, big-endian uint32]
[N bytes: UTF-8 JSON header]
[optional: file_size raw bytes when file_size > 0]
```

| Direction | Actions |
|-----------|---------|
| Client → Server | `HELLO`, `LIST_APPS`, `DOWNLOAD`, `CHECK_UPDATES`, `ACK`, `DISCONNECT` |
| Server → Client | `LIST_RESPONSE`, `FILE_TRANSFER`, `PUSH_UPDATE`, `CHECK_UPDATES_RESPONSE`, `ERROR` |

Integrity: SHA-256 hex digests. Versioning: integer counters; newer version wins. Path traversal on `app_name` is rejected (`/`, `\`, `..`).

Full framing rules, error codes, ACK timeouts, and concurrency guarantees: [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Project layout

```text
project/
├── shared/src/          # config, protocol, hash utilities
├── server/
│   ├── apps/            # published binaries
│   ├── data/            # apps_manifest.json, downloads_registry.json
│   ├── src/             # server_main, client_handler, state_manager, publisher
│   └── Dockerfile
├── client/src/          # CLI client, update manager, retry worker
├── client_instances/    # isolated client workspaces
├── tests/               # local, multi-instance, and reconnect validation
├── scripts/             # demo checklists (PowerShell / shell)
├── docs/PROTOCOL.md
├── docker-compose.yml
└── generate_demo_apps.py
```

## Demo walkthrough

Printable step lists:

```powershell
.\scripts\run_demo.ps1
```

```bash
sh scripts/run_demo.sh
```

Suggested flow:

1. Start server and two clients (`client_a`, `client_b`).
2. Both run `list`, then download overlapping apps.
3. Overwrite an app binary and `publish` it — expect live push + ACK.
4. Lock an app on one client (`lock notes.exe`), publish again — update lands in `pending_updates/`; `unlock` lets the retry worker apply it.
5. Disconnect a client, publish again, reconnect — expect `CHECK_UPDATES` and sequential downloads.

## Tests

```bash
python tests/test_client_retry.py
python tests/validate_two_instances.py
python tests/validate_reconnect.py
```

| Script | Coverage |
|--------|----------|
| `test_client_retry.py` | Direct install, pending updates, retry worker, orphan cleanup, hash rejection, instance isolation |
| `validate_two_instances.py` | Concurrent clients with separate workspaces and state |
| `validate_reconnect.py` | Offline publish + reconnect sync via `CHECK_UPDATES` |

## Configuration

Defaults live in [`shared/src/config.py`](shared/src/config.py):

| Constant | Default | Meaning |
|----------|---------|---------|
| `HOST` / `PORT` | `0.0.0.0` / `9000` | Server bind address |
| `SERVER_HOST` | `127.0.0.1` | Client connect target |
| `SOCKET_TIMEOUT` | `5s` | `select()` poll interval |
| `FRAME_TIMEOUT` | `10s` | Max time to finish a frame after readable |
| `ACK_TIMEOUT` | `10s` | Max wait for ACK after transfer |
| `RETRY_INTERVAL` | `5s` | Pending-update retry period |

## Design notes

- No pipelining: one in-flight request/transfer per socket.
- `pending_transfer` is set only after a successful send, avoiding false ACK waits.
- Race-safe disconnect cleanup compares socket identity so a reconnecting client cannot be removed by a stale handler.
- Demo binaries are intentionally small; production transfers would stream in chunks instead of buffering whole files in memory.
