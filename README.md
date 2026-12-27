# Roomkey

Roomkey is a temporary group chat. Create a room and share its eight-character
code or link. Messages and room state are held in memory; rooms expire when
empty, and all state is lost when the server stops.

## Requirements

- Rust stable and Cargo (install with [rustup](https://rustup.rs/))

## Run locally

From the project directory:

```powershell
cargo run
```

Open [http://localhost:3000](http://localhost:3000). The server listens on port
`3000` by default; set `PORT` to use a different port:

```powershell
$env:PORT = "8080"
cargo run
```

Run the test suite with:

```powershell
cargo test
```

## How it works

- Rooms support up to 50 participants. Display names are unique within a room.
- Rooms that are never joined expire after five minutes. When the last member
  disconnects unexpectedly, the room remains available for a 30-second
  reconnect grace period. Explicitly leaving as the last member deletes it.
- The server keeps rooms and messages in memory; there is no persistence.

## HTTP API

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/api/rooms` | Create a room. Returns its code and initial expiry in seconds. |
| `GET` | `/api/rooms/{code}` | Get the room code and current/max participant counts. |
| `GET` | `/api/rooms/{code}/ws?name={name}` | Join the room over WebSocket. Reconnecting clients may pass `participant_id={uuid}`. |

The WebSocket client sends JSON events such as
`{"type":"SendMessage","body":"Hello"}` and `{"type":"Leave"}`. Server events
include `PresenceSync`, `UserJoined`, `UserLeft`, `ChatMessage`, and `Error`.
