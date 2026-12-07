package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"mangahub/internal/catalog"
	pb "mangahub/proto/catalogpb"
)

// ---------- test environment: real catalog gRPC server + backend, all on 127.0.0.1 ----------

type env struct {
	srv     *Server
	http    *httptest.Server
	grpc    *grpc.Server
	tcpAddr string
	udpAddr *net.UDPAddr
}

func newEnv(t *testing.T) *env {
	t.Helper()
	gin.SetMode(gin.TestMode)

	cdb, err := catalog.Open(":memory:")
	must(t, err)
	must(t, catalog.Seed(cdb, "../../seed/manga.json"))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	gs := grpc.NewServer()
	pb.RegisterCatalogServer(gs, catalog.NewServer(cdb))
	go gs.Serve(lis)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, err)
	db, err := OpenDB(":memory:")
	must(t, err)
	srv := New(db, pb.NewCatalogClient(conn), Config{JWTSecret: "test-secret", AdminUser: "admin", CatalogTimeout: time.Second})

	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	go srv.ServeTCP(tcpLn)
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	must(t, err)
	go srv.ServeUDP(udpConn)
	ts := httptest.NewServer(srv.Router())

	t.Cleanup(func() {
		ts.Close()
		tcpLn.Close()
		udpConn.Close()
		gs.Stop()
		conn.Close()
		db.Close()
		cdb.Close()
	})
	return &env{srv: srv, http: ts, grpc: gs, tcpAddr: tcpLn.Addr().String(), udpAddr: udpConn.LocalAddr().(*net.UDPAddr)}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// do sends a JSON request and returns the status code and decoded JSON object.
func (e *env) do(t *testing.T, method, path, token, session string, body any) (int, map[string]any) {
	t.Helper()
	var rd bytes.Buffer
	if body != nil {
		must(t, json.NewEncoder(&rd).Encode(body))
	}
	req, err := http.NewRequest(method, e.http.URL+path, &rd)
	must(t, err)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if session != "" {
		req.Header.Set("X-Session-ID", session)
	}
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	out := map[string]any{}
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// user registers (if needed) and logs in, returning the JWT.
func (e *env) user(t *testing.T, name string) string {
	t.Helper()
	creds := map[string]string{"username": name, "password": "secret123"}
	e.do(t, "POST", "/api/auth/register", "", "", creds)
	code, out := e.do(t, "POST", "/api/auth/login", "", "", creds)
	if code != 200 {
		t.Fatalf("login %s: %d", name, code)
	}
	return out["token"].(string)
}

func (e *env) totalChapters(t *testing.T, token, id string) int {
	t.Helper()
	_, m := e.do(t, "GET", "/api/manga/"+id, token, "", nil)
	return int(m["total_chapters"].(float64))
}

// ---------- F01: accounts, JWT, isolation ----------

func TestAuth(t *testing.T) {
	e := newEnv(t)
	creds := map[string]string{"username": "alice", "password": "secret123"}

	if code, _ := e.do(t, "POST", "/api/auth/register", "", "", creds); code != 201 {
		t.Fatalf("register: want 201, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/auth/register", "", "", creds); code != 409 {
		t.Fatalf("duplicate register: want 409, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/auth/register", "", "", map[string]string{"username": "x", "password": "1"}); code != 400 {
		t.Fatalf("short credentials: want 400, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/auth/login", "", "", map[string]string{"username": "alice", "password": "wrong"}); code != 401 {
		t.Fatalf("wrong password: want 401, got %d", code)
	}
	token := e.user(t, "alice")

	if code, _ := e.do(t, "GET", "/api/library", "", "", nil); code != 401 {
		t.Fatalf("no token: want 401, got %d", code)
	}
	if code, _ := e.do(t, "GET", "/api/library", token+"x", "", nil); code != 401 {
		t.Fatalf("tampered token: want 401, got %d", code)
	}
	if code, _ := e.do(t, "GET", "/api/library", token, "", nil); code != 200 {
		t.Fatalf("valid token: want 200, got %d", code)
	}
	// the password must be stored hashed
	var hash string
	must(t, e.srv.db.QueryRow("SELECT password_hash FROM users WHERE username='alice'").Scan(&hash))
	if hash == "secret123" || !strings.HasPrefix(hash, "$2") {
		t.Fatalf("password is not bcrypt-hashed: %q", hash)
	}
}

func TestUsersDataSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mangahub.db")
	db, err := OpenDB(path)
	must(t, err)
	s := New(db, nil, Config{JWTSecret: "k"})
	ts := httptest.NewServer(s.Router())
	body := `{"username":"alice","password":"secret123"}`
	resp, err := http.Post(ts.URL+"/api/auth/register", "application/json", strings.NewReader(body))
	must(t, err)
	resp.Body.Close()
	ts.Close()
	db.Close() // "stop the backend"

	db2, err := OpenDB(path) // "restart the backend"
	must(t, err)
	defer db2.Close()
	ts2 := httptest.NewServer(New(db2, nil, Config{JWTSecret: "k"}).Router())
	defer ts2.Close()
	resp, err = http.Post(ts2.URL+"/api/auth/login", "application/json", strings.NewReader(body))
	must(t, err)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("login after restart: want 200, got %d", resp.StatusCode)
	}
}

// ---------- F02 / F03: catalog through gRPC, library validation, user isolation ----------

func TestMangaSearchAndDetails(t *testing.T) {
	e := newEnv(t)
	tok := e.user(t, "alice")

	_, out := e.do(t, "GET", "/api/manga?q=naruto", tok, "", nil)
	if list := out["manga"].([]any); len(list) != 1 {
		t.Fatalf("search naruto: want 1 result, got %d", len(list))
	}
	_, out = e.do(t, "GET", "/api/manga?q=zzzz-no-such-title", tok, "", nil)
	if list := out["manga"].([]any); len(list) != 0 {
		t.Fatalf("empty search: want 0 results, got %d", len(list))
	}
	if code, _ := e.do(t, "GET", "/api/manga/does-not-exist", tok, "", nil); code != 404 {
		t.Fatalf("unknown manga: want 404, got %d", code)
	}
	if code, _ := e.do(t, "GET", "/api/manga/one-piece", "", "", nil); code != 401 {
		t.Fatalf("details without token: want 401, got %d", code)
	}
}

func TestLibraryValidationAndIsolation(t *testing.T) {
	e := newEnv(t)
	alice, bob := e.user(t, "alice"), e.user(t, "bob")
	total := e.totalChapters(t, alice, "one-piece")

	add := map[string]string{"manga_id": "one-piece", "status": "reading"}
	if code, _ := e.do(t, "POST", "/api/library", alice, "", add); code != 201 {
		t.Fatalf("add: want 201, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/library", alice, "", add); code != 409 {
		t.Fatalf("duplicate add: want 409, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/library", alice, "", map[string]string{"manga_id": "nope"}); code != 404 {
		t.Fatalf("add unknown manga: want 404, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/library", alice, "", map[string]string{"manga_id": "naruto", "status": "bogus"}); code != 400 {
		t.Fatalf("bad status: want 400, got %d", code)
	}

	progress := func(token string, chapter int) (int, map[string]any) {
		return e.do(t, "PUT", "/api/library/one-piece/progress", token, "", map[string]int{"current_chapter": chapter})
	}
	if code, _ := progress(alice, -1); code != 400 {
		t.Fatalf("chapter -1: want 400, got %d", code)
	}
	if code, _ := progress(alice, total+1); code != 400 {
		t.Fatalf("chapter above total: want 400, got %d", code)
	}
	code, out := progress(alice, 10)
	if code != 200 || out["version"].(float64) != 2 {
		t.Fatalf("valid update: want 200 version 2, got %d %v", code, out)
	}
	code, out = progress(alice, total) // the upper bound itself is allowed
	if code != 200 || out["version"].(float64) != 3 {
		t.Fatalf("update to total: want 200 version 3, got %d %v", code, out)
	}

	// Bob sees nothing of Alice's library and cannot edit it.
	_, out = e.do(t, "GET", "/api/library", bob, "", nil)
	if len(out["library"].([]any)) != 0 {
		t.Fatal("bob can see alice's library")
	}
	if code, _ := progress(bob, 5); code != 404 {
		t.Fatalf("bob updating alice's entry: want 404, got %d", code)
	}
	_, out = e.do(t, "GET", "/api/library", alice, "", nil)
	if lib := out["library"].([]any); len(lib) != 1 || lib[0].(map[string]any)["current_chapter"].(float64) != float64(total) {
		t.Fatalf("alice's library wrong: %v", out)
	}
}

// ---------- F03: TCP ----------

type tcpSession struct {
	conn net.Conn
	r    *bufio.Reader
}

func (e *env) dialTCP(t *testing.T, token, session string) *tcpSession {
	t.Helper()
	conn, err := net.Dial("tcp", e.tcpAddr)
	must(t, err)
	t.Cleanup(func() { conn.Close() })
	auth, _ := json.Marshal(map[string]string{"type": "auth", "token": token, "session": session})
	conn.Write(append(auth, '\n'))
	s := &tcpSession{conn: conn, r: bufio.NewReader(conn)}
	if line, ok := s.read(time.Second); !ok || !strings.Contains(line, "auth_ok") {
		t.Fatalf("tcp auth: got %q", line)
	}
	return s
}

func (s *tcpSession) read(d time.Duration) (string, bool) {
	s.conn.SetReadDeadline(time.Now().Add(d))
	line, err := s.r.ReadString('\n')
	return strings.TrimSpace(line), err == nil
}

func TestTCPProgressSync(t *testing.T) {
	e := newEnv(t)
	alice, carol := e.user(t, "alice"), e.user(t, "carol")
	e.do(t, "POST", "/api/library", alice, "", map[string]string{"manga_id": "one-piece"})

	sessA := e.dialTCP(t, alice, "A") // the TUI that makes the change
	sessB := e.dialTCP(t, alice, "B") // the same user's second TUI
	sessC := e.dialTCP(t, carol, "C") // a different user
	if n := e.srv.tcp.count(1); n != 2 {
		t.Fatalf("alice should have 2 TCP sessions, has %d", n)
	}

	// Update from A over HTTP: B must get the event, A (the origin) and C must not.
	code, _ := e.do(t, "PUT", "/api/library/one-piece/progress", alice, "A", map[string]int{"current_chapter": 12})
	if code != 200 {
		t.Fatalf("update: %d", code)
	}
	line, ok := sessB.read(time.Second)
	if !ok {
		t.Fatal("session B did not receive the progress event")
	}
	var ev progressEvent
	must(t, json.Unmarshal([]byte(line), &ev))
	if ev.Type != "progress_updated" || ev.MangaID != "one-piece" || ev.Chapter != 12 || ev.Version != 2 {
		t.Fatalf("unexpected event: %+v", ev)
	}
	if line, ok := sessA.read(300 * time.Millisecond); ok {
		t.Fatalf("origin session A should not get its own event, got %q", line)
	}
	if line, ok := sessC.read(300 * time.Millisecond); ok {
		t.Fatalf("different user C received alice's private event: %q", line)
	}

	// A rejected update must not push anything.
	e.do(t, "PUT", "/api/library/one-piece/progress", alice, "A", map[string]int{"current_chapter": 999999})
	if line, ok := sessB.read(300 * time.Millisecond); ok {
		t.Fatalf("invalid update was pushed: %q", line)
	}

	// Disconnect cleanup: after B closes, the hub forgets it and updates keep working.
	sessB.conn.Close()
	waitFor(t, "session B removed", func() bool { return e.srv.tcp.count(1) == 1 })
	if code, _ := e.do(t, "PUT", "/api/library/one-piece/progress", alice, "A", map[string]int{"current_chapter": 13}); code != 200 {
		t.Fatalf("update after disconnect: %d", code)
	}
}

func TestTCPFramingAndAuth(t *testing.T) {
	e := newEnv(t)
	alice := e.user(t, "alice")

	// TCP is a stream: the auth line may arrive in pieces. The server must wait for '\n'.
	conn, err := net.Dial("tcp", e.tcpAddr)
	must(t, err)
	defer conn.Close()
	auth, _ := json.Marshal(map[string]string{"type": "auth", "token": alice, "session": "X"})
	conn.Write(auth[:10])
	time.Sleep(100 * time.Millisecond)
	conn.Write(auth[10:])
	time.Sleep(100 * time.Millisecond)
	if n := e.srv.tcp.count(1); n != 0 {
		t.Fatal("server accepted an auth message without the newline delimiter")
	}
	conn.Write([]byte("\n"))
	r := bufio.NewReader(conn)
	conn.SetReadDeadline(time.Now().Add(time.Second))
	if line, _ := r.ReadString('\n'); !strings.Contains(line, "auth_ok") {
		t.Fatalf("split auth message was not accepted: %q", line)
	}

	// A bad token is refused and the connection is closed.
	bad, err := net.Dial("tcp", e.tcpAddr)
	must(t, err)
	defer bad.Close()
	bad.Write([]byte(`{"type":"auth","token":"garbage","session":"Y"}` + "\n"))
	br := bufio.NewReader(bad)
	bad.SetReadDeadline(time.Now().Add(time.Second))
	if line, _ := br.ReadString('\n'); !strings.Contains(line, "unauthorized") {
		t.Fatalf("bad token: want unauthorized, got %q", line)
	}
	if _, err := br.ReadString('\n'); err == nil {
		t.Fatal("connection should be closed after failed auth")
	}
}

// ---------- F04: UDP + admin release ----------

func (e *env) udpSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.DialUDP("udp", nil, e.udpAddr)
	must(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

// udpSend sends one datagram and returns the type of the reply datagram ("" if none).
func udpSend(c *net.UDPConn, v map[string]string) string {
	b, _ := json.Marshal(v)
	c.Write(b)
	return udpRead(c, time.Second)["type"]
}

func udpRead(c *net.UDPConn, d time.Duration) map[string]string {
	buf := make([]byte, 2048)
	c.SetReadDeadline(time.Now().Add(d))
	n, err := c.Read(buf)
	out := map[string]string{}
	if err == nil {
		json.Unmarshal(buf[:n], &out)
	}
	return out
}

func TestUDPNewChapterBroadcast(t *testing.T) {
	e := newEnv(t)
	alice, bob, admin := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "admin")
	total := e.totalChapters(t, alice, "one-piece")

	s1, s2, unsub, gone := e.udpSocket(t), e.udpSocket(t), e.udpSocket(t), e.udpSocket(t)
	if got := udpSend(s1, map[string]string{"type": "subscribe", "token": alice}); got != "subscribed" {
		t.Fatalf("subscribe: got %q", got)
	}
	if got := udpSend(s2, map[string]string{"type": "subscribe", "token": bob}); got != "subscribed" {
		t.Fatalf("subscribe: got %q", got)
	}
	if got := udpSend(gone, map[string]string{"type": "subscribe", "token": bob}); got != "subscribed" {
		t.Fatalf("subscribe: got %q", got)
	}
	if got := udpSend(unsub, map[string]string{"type": "subscribe", "token": "bad-token"}); got != "error" {
		t.Fatalf("bad token: want error, got %q", got)
	}
	gone.Close() // an unavailable receiver: the server must survive this

	// Only the admin may trigger a release.
	if code, _ := e.do(t, "POST", "/api/admin/manga/one-piece/release", alice, "", nil); code != 403 {
		t.Fatalf("non-admin release: want 403, got %d", code)
	}
	if code, _ := e.do(t, "POST", "/api/admin/manga/nope/release", admin, "", nil); code != 404 {
		t.Fatalf("release unknown manga: want 404, got %d", code)
	}
	code, out := e.do(t, "POST", "/api/admin/manga/one-piece/release", admin, "", nil)
	if code != 200 || int(out["total_chapters"].(float64)) != total+1 {
		t.Fatalf("release: want 200 and %d chapters, got %d %v", total+1, code, out)
	}

	for i, s := range []*net.UDPConn{s1, s2} {
		m := udpRead(s, time.Second)
		if m["type"] != "new_chapter" || m["manga_id"] != "one-piece" || m["title"] != "One Piece" {
			t.Fatalf("subscriber %d: unexpected datagram %v", i+1, m)
		}
	}
	if m := udpRead(unsub, 300*time.Millisecond); len(m) != 0 {
		t.Fatalf("unsubscribed client received %v", m)
	}
	if e.totalChapters(t, alice, "one-piece") != total+1 {
		t.Fatal("catalog was not updated through gRPC")
	}

	// Unsubscribe: s2 stops receiving, s1 still does, and the dead receiver did not crash anything.
	if got := udpSend(s2, map[string]string{"type": "unsubscribe", "token": bob}); got != "unsubscribed" {
		t.Fatalf("unsubscribe: got %q", got)
	}
	if code, _ := e.do(t, "POST", "/api/admin/manga/one-piece/release", admin, "", nil); code != 200 {
		t.Fatalf("second release: %d", code)
	}
	if m := udpRead(s1, time.Second); m["type"] != "new_chapter" {
		t.Fatalf("s1 should still be subscribed, got %v", m)
	}
	if m := udpRead(s2, 300*time.Millisecond); len(m) != 0 {
		t.Fatalf("s2 unsubscribed but received %v", m)
	}
}

// ---------- F05: WebSocket rooms ----------

func (e *env) dialWS(t *testing.T, token, room string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(e.http.URL, "http") + "/ws?room=" + room
	conn, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Authorization": {"Bearer " + token}})
	must(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func wsRead(c *websocket.Conn, d time.Duration) (chatMsg, bool) {
	var m chatMsg
	c.SetReadDeadline(time.Now().Add(d))
	return m, c.ReadJSON(&m) == nil
}

func TestWebSocketRoomsAndCleanup(t *testing.T) {
	e := newEnv(t)
	alice, bob, charlie := e.user(t, "alice"), e.user(t, "bob"), e.user(t, "charlie")

	// Connecting without a token is refused.
	url := "ws" + strings.TrimPrefix(e.http.URL, "http") + "/ws"
	if _, resp, err := websocket.DefaultDialer.Dial(url, nil); err == nil || resp == nil || resp.StatusCode != 401 {
		t.Fatalf("ws without token: want 401, got err=%v resp=%v", err, resp)
	}

	a := e.dialWS(t, alice, "general")
	b := e.dialWS(t, bob, "general")
	c := e.dialWS(t, charlie, "one-piece")
	waitFor(t, "clients registered", func() bool { return e.srv.ws.count("general") == 2 && e.srv.ws.count("one-piece") == 1 })

	must(t, a.WriteJSON(chatMsg{Type: "chat", Room: "general", Text: "Chapter 26 is out!"}))
	for name, conn := range map[string]*websocket.Conn{"alice": a, "bob": b} {
		m, ok := wsRead(conn, time.Second)
		if !ok || m.Text != "Chapter 26 is out!" || m.From != "alice" || m.Room != "general" {
			t.Fatalf("%s did not get the message: %+v ok=%v", name, m, ok)
		}
	}
	if m, ok := wsRead(c, 300*time.Millisecond); ok {
		t.Fatalf("charlie (other room) received %+v", m)
	}

	// A client cannot post into a room it has not joined.
	must(t, b.WriteJSON(chatMsg{Type: "chat", Room: "one-piece", Text: "sneaky"}))
	if m, ok := wsRead(b, time.Second); !ok || m.Type != "error" {
		t.Fatalf("expected an error reply, got %+v ok=%v", m, ok)
	}
	if m, ok := wsRead(c, 300*time.Millisecond); ok {
		t.Fatalf("spoofed message reached room one-piece: %+v", m)
	}

	// Bob disconnects: he is removed from the hub and alice can keep chatting.
	b.Close()
	waitFor(t, "bob removed", func() bool { return e.srv.ws.count("general") == 1 })
	must(t, a.WriteJSON(chatMsg{Type: "chat", Room: "general", Text: "anyone there?"}))
	if m, ok := wsRead(a, time.Second); !ok || m.Text != "anyone there?" {
		t.Fatalf("service broke after a disconnect: %+v ok=%v", m, ok)
	}
}

// ---------- F06: catalog unavailable / slow ----------

func TestCatalogUnavailableGivesControlled503(t *testing.T) {
	e := newEnv(t)
	tok := e.user(t, "alice")
	e.do(t, "POST", "/api/library", tok, "", map[string]string{"manga_id": "naruto"})

	e.grpc.Stop() // "stop the catalog process"

	start := time.Now()
	if code, out := e.do(t, "GET", "/api/manga?q=naruto", tok, "", nil); code != 503 {
		t.Fatalf("search with catalog down: want 503, got %d %v", code, out)
	}
	if code, _ := e.do(t, "GET", "/api/manga/naruto", tok, "", nil); code != 503 {
		t.Fatalf("details with catalog down: want 503, got %d", code)
	}
	if code, _ := e.do(t, "PUT", "/api/library/naruto/progress", tok, "", map[string]int{"current_chapter": 1}); code != 503 {
		t.Fatalf("progress with catalog down: want 503, got %d", code)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("requests hung for %v", elapsed)
	}
	// The library list still works (titles fall back to ids), and health reports the catalog as down.
	if code, _ := e.do(t, "GET", "/api/library", tok, "", nil); code != 200 {
		t.Fatalf("library with catalog down: want 200, got %d", code)
	}
	if _, out := e.do(t, "GET", "/api/health", "", "", nil); out["catalog"] != "down" {
		t.Fatalf("health should report catalog down: %v", out)
	}
}

// hangingCatalog never answers until the caller's deadline expires.
type hangingCatalog struct{}

func (hangingCatalog) wait(ctx context.Context) error {
	<-ctx.Done()
	return status.Error(codes.DeadlineExceeded, ctx.Err().Error())
}
func (h hangingCatalog) SearchManga(ctx context.Context, _ *pb.SearchRequest, _ ...grpc.CallOption) (*pb.SearchResponse, error) {
	return nil, h.wait(ctx)
}
func (h hangingCatalog) GetManga(ctx context.Context, _ *pb.GetRequest, _ ...grpc.CallOption) (*pb.Manga, error) {
	return nil, h.wait(ctx)
}
func (h hangingCatalog) UpdateChapters(ctx context.Context, _ *pb.UpdateChaptersRequest, _ ...grpc.CallOption) (*pb.Manga, error) {
	return nil, h.wait(ctx)
}

func TestCatalogTimeoutIsBounded(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := OpenDB(":memory:")
	must(t, err)
	defer db.Close()
	srv := New(db, hangingCatalog{}, Config{JWTSecret: "k", AdminUser: "admin", CatalogTimeout: 200 * time.Millisecond})
	ts := httptest.NewServer(srv.Router())
	defer ts.Close()
	e := &env{srv: srv, http: ts}
	tok := e.user(t, "alice")

	start := time.Now()
	if code, _ := e.do(t, "GET", "/api/manga?q=x", tok, "", nil); code != 503 {
		t.Fatalf("hanging catalog: want 503, got %d", code)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond || elapsed > time.Second {
		t.Fatalf("deadline not applied correctly: request took %v", elapsed)
	}
}
