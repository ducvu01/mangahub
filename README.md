# MangaHub

Three independent Go programs: `cmd/catalog` (gRPC + `catalog.db`), `cmd/backend` (Gin REST + TCP + UDP + WebSocket + `mangahub.db`), `cmd/tui` (tview client).
Redis (F07) is intentionally not implemented.

## Prerequisites
Go 1.25+. No CGO, Docker or external services (SQLite is the pure-Go `modernc.org/sqlite`).

```bash
go mod tidy        # first time only: downloads dependencies and writes go.sum
```

## Run (three terminals, in this order)
```bash
go run ./cmd/catalog     # 1. gRPC catalog service   :9092  (seeds 30 manga on first start)
go run ./cmd/backend     # 2. Gin backend            HTTP+WS :8080, TCP :9090, UDP :9091
go run ./cmd/tui         # 3. TUI (start a second one for two-session demos)
```
Ports and secrets come from environment variables (defaults shown in `.env.example`).
The TUI reads `SERVER_HOST` (default `localhost`) plus the same port variables.

## TUI keys
`Esc` opens a screen menu (press `1` Browser, `2` Library, `3` Discussion, `4` Notifications, `5` Status/Help, or arrows + `Enter`; `Esc` again closes it). `F1`-`F5` do the same where the terminal passes them through. The **VS Code terminal does not** (it uses F1/F3/F5 itself), so use `Esc` there or run the TUI in a separate terminal. `Ctrl-C` quits.
Browser: `Enter` in the search box searches, `Tab` switches box/list, `Enter` or `a` adds to library, `r` releases a new chapter.
Library: `Enter` opens Update Chapter, `r` releases. Notifications: `s` subscribe/unsubscribe. Discussion: `Enter` on a room joins it.

## Demo accounts
Create them with the **Register** button. The release action is only allowed for the username in `ADMIN_USER` (default `admin`), so register `admin`, plus e.g. `alice` and `bob`.

## Trigger a new chapter release (admin/demo endpoint)
```bash
TOKEN=$(curl -s -X POST localhost:8080/api/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"secret123"}' | sed -E 's/.*"token":"([^"]+)".*/\1/')
curl -X POST localhost:8080/api/admin/manga/one-piece/release -H "Authorization: Bearer $TOKEN"
```
Flow: Gin -> gRPC `GetManga` + `UpdateChapters` (+1) -> UDP `new_chapter` datagram to every subscribed TUI.
(In the TUI, just press `r` on a manga while logged in as `admin`.)

## Demo walkthrough
1. Start catalog, backend, TUI. Register + log in; search ("naruto", then something with no results); select a manga (details come from `GET /api/manga/:id`).
2. Add a manga to the library, update its chapter. Try a chapter above the total: rejected (400). Restart the backend: library and login persist.
3. **TCP:** open a second TUI with the *same* account, press `F2` in both, change the chapter in one: the other updates without refresh. A TUI logged in as another user does not change.
4. **UDP:** `F4` in two TUIs (both subscribed automatically), press `s` in one to unsubscribe, then release a chapter as `admin`: only the subscribed one shows the notification.
5. **WebSocket:** `F3` in two TUIs: both in `general`, exchange messages; a third joins `naruto` and sees nothing. Close one TUI: chat keeps working.
6. **gRPC:** stop the catalog (Ctrl-C), search again: a bounded `catalog service unavailable` (503) appears within the 2 s deadline; `F5` shows the catalog as down. Restart it and search again.

## Ports
| Port | Use |
|------|-----|
| 8080 | HTTP REST + `GET /ws` (WebSocket) |
| 9090 | TCP progress sync (newline-delimited JSON; first line = `{"type":"auth","token":"...","session":"..."}`) |
| 9091 | UDP subscribe/unsubscribe + `new_chapter` datagrams (one JSON object per datagram) |
| 9092 | gRPC catalog service |

## Tests
```bash
go test ./...
go test -race ./...
```
Covers: seed (>= 30 manga, >= 4 genres), gRPC errors, auth + bcrypt + JWT, user isolation, chapter bounds, restart persistence,
TCP framing/same-user sync/cross-user isolation/disconnect cleanup, UDP subscribe/unsubscribe/broadcast/dead receiver,
WebSocket room isolation/spoofed room/disconnect cleanup, catalog stopped (503) and catalog timeout.

## Regenerate protobuf code (only if `proto/catalog.proto` changes)
```bash
protoc --go_out=. --go_opt=module=mangahub --go-grpc_out=. --go-grpc_opt=module=mangahub proto/catalog.proto
```

## Known limitations
- UDP is best-effort: alerts can be lost; the TUI retries only the subscribe request.
- Chapter counts in `seed/manga.json` are approximate demo data.
- `admin` is just a configured username (`ADMIN_USER`), not a role table.
- One WebSocket connection = one room; switching rooms reconnects. Chat history is not stored.
- If the catalog is down, the library list still loads but shows manga ids instead of titles.
