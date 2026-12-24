# CrowdBuddy — Backend Server

Node.js, Express, Socket.IO, and SQLite backend for CrowdBuddy.

## Endpoints
- `GET /api/health` — Server health check (`{ ok: true, service: "crowdbuddy-node", timestamp }`)
- `GET /api/rooms/:code` — Validate room existence, metadata, status (`active` / `stopped`), and member count
- `POST /api/rooms/:code/stop` — Owner-authorized stop room endpoint
- `DELETE /api/rooms/:code` — Owner-authorized delete room endpoint

## Socket.IO Events
- Client -> Server: `create_room`, `join_room`, `request_room_state`, `position_update`, `sos_alert`, `sos_ack`, `stop_room`, `delete_room`
- Server -> Client: `room_state`, `room_meta`, `member_joined`, `member_moved`, `member_offline`, `sos_received`, `sos_acknowledged`, `room_stopped`, `room_deleted`, `room_error`

## Run Locally
```bash
npm install
npm start
```

## Deploy on Render
Configured via `render.yaml` (`npm install` / `npm start`).

## Frontend Repository
Flutter Android app: `https://github.com/tumurahul0866/crowdbudy.git`
