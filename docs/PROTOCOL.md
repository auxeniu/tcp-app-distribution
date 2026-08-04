# Protocol Reference

Wire protocol, message contracts, error handling, and concurrency rules for the TCP application distribution server and clients.

## Framing

Every message on the wire:

```text
[4 bytes: JSON header length, big-endian unsigned int]
[N bytes: JSON header, UTF-8]
[if file_size > 0: exactly file_size bytes of binary payload]
```

Rules:

- The 4-byte length covers **only** the JSON portion.
- Binary payloads are present for `FILE_TRANSFER` and `PUSH_UPDATE` when `file_size > 0`.
- Shared helpers in `shared/src/protocol.py` (`send_message`, `recv_message`) are the only framing implementation.

### Frame reading

`recv_message()` must only be called after `select.select()` reports readability. The caller then sets `sock.settimeout(FRAME_TIMEOUT)` inside `try/finally` and restores blocking mode afterward.

If a timeout or structural frame error occurs mid-read, the connection is closed immediately — partial frames are never resumed.

### Protocol-level vs message-level errors

**Close immediately (no ERROR response):**

- `socket.timeout` during frame reading
- `json.JSONDecodeError` / `UnicodeDecodeError`
- Decoded header is not a `dict`
- Invalid `file_size` (not a non-negative `int`)

**Send ERROR, keep connection open (unless noted):**

- Unknown `action`
- Missing / invalid fields
- Invalid `app_name`
- `APP_NOT_FOUND`
- Unexpected `ACK` when no transfer is pending

**Send ERROR, then close:**

- Pending-transfer violation (anything other than the matching ACK while waiting)

## Universal message rules

1. Every message includes `"action"`.
2. Every message includes integer `"request_id"`.
   - Client-initiated IDs start at 1 and increment.
   - Server responses echo the client `request_id`.
   - Server-initiated pushes use a separate counter starting at 1001.
3. `"client_id"` appears only in `HELLO`.
4. Every server→client message includes `"status"`: `"OK"` or `"ERROR"`.
5. `ACK` never receives a response.
6. `ACK` includes `"ack_for_request_id"`.
7. Missing `request_id` → `MISSING_FIELD`; non-integer → `INVALID_REQUEST`.
8. No pipelining. After `FILE_TRANSFER` / `PUSH_UPDATE`, the next client message must be the matching ACK.
9. `app_name` must not contain `/`, `\`, or `..`.
10. While `pending_transfer` is set, only a matching ACK is accepted; anything else closes the connection.

## Message catalog

### HELLO (mandatory first message)

```json
{ "action": "HELLO", "request_id": 1, "client_id": "client_a" }
```

```json
{ "status": "OK", "action": "HELLO", "request_id": 1, "message": "Welcome, client_a" }
```

Duplicate `client_id`: the new connection replaces the old socket. Cleanup uses identity comparison so a stale handler cannot remove the newer mapping.

### LIST_APPS → LIST_RESPONSE

Returns each app’s `name`, `version`, and SHA-256 `hash`.

### DOWNLOAD → FILE_TRANSFER → ACK

1. Client requests an app.
2. Server sends JSON header + binary payload.
3. Client verifies hash, writes to disk, then ACKs.
4. Server registers the download in `downloads_registry.json`.

`pending_transfer` is set only after `send_message()` succeeds. ACK is sent only after successful hash verification and durable write.

### CHECK_UPDATES → CHECK_UPDATES_RESPONSE

On reconnect, the client reports installed apps. The server:

1. Returns apps with newer versions.
2. Resynchronizes the download registry from the client’s reported installs (repairs lost ACKs).

The client then downloads each update using the normal DOWNLOAD flow.

### PUSH_UPDATE → ACK

Triggered by `publish <app_name>` for connected clients that previously downloaded the app.

- Publisher enqueues tasks in `pending_pushes` (latest version per app only).
- Handler sends a push only when there is no readable client input and no pending ACK.
- Registry is not modified for pushes (association already exists).

### DISCONNECT

Client notifies the server before closing. Download history is retained.

## Error codes

| Code | Meaning |
|------|---------|
| `INVALID_REQUEST` | Unknown action, invalid `app_name`, bad `request_id` type, protocol violation |
| `MISSING_FIELD` | Required field absent |
| `APP_NOT_FOUND` | Requested app does not exist |
| `CLIENT_NOT_REGISTERED` | Message before successful HELLO |
| `INTERNAL_ERROR` | Unexpected server failure |

## Integrity and identity

- Hash: lowercase hex SHA-256 (64 chars), via `shared/src/hash_utils.py`
- Version: integer starting at 1; incremented on each publish
- Client IDs: stable strings chosen at process start (`--client-id`), sent only in HELLO

## Server state

In-memory (`StateManager`):

- `apps` — manifest entries (`name`, `version`, `hash`, `file_path`)
- `downloads` — `client_id → set[app_name]` (persisted)
- `active_clients` — `client_id → socket` (live)
- `pending_pushes` — `client_id → {app_name → task}` (live)
- `server_request_id` — push ID counter

Persistence:

- `server/data/apps_manifest.json`
- `server/data/downloads_registry.json` (sorted lists on disk, sets in memory)

## Client update behavior

On receiving a file:

1. Verify SHA-256 against the header.
2. If unlocked: atomic write to `downloads/` via `.tmp` + `os.replace`, update `client_state.json`, ACK.
3. If locked (`downloads/<app>.lock`): write `.new` + `.meta` under `pending_updates/`, do **not** update installed state, still ACK.

A background retry worker (every `RETRY_INTERVAL`) applies pending updates when locks clear, cleans orphan `.new`/`.meta` pairs, and updates `client_state.json` only after a successful install.

## Handler loop (summary)

1. Enforce ACK timeout if a transfer is pending.
2. Poll the socket with `select`.
3. If readable: read one frame under `FRAME_TIMEOUT`, validate, route (ACK enforcement first).
4. If not readable and no pending transfer: send one queued push, if any.
5. On exit: race-safe cleanup (remove from `active_clients` only if this socket is still mapped).
