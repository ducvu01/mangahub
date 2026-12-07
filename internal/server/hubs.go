package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// =====================================================================
// TCP hub: pushes progress events to the OTHER sessions of the same user.
// Framing: TCP is a byte stream, so every message is ONE JSON object + '\n'.
// The first line a client sends must be {"type":"auth","token":"<jwt>","session":"<id>"}.
// =====================================================================

type tcpClient struct {
	conn    net.Conn
	session string
	mu      sync.Mutex // one writer at a time
}

func (c *tcpClient) send(line []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, err := c.conn.Write(append(line[:len(line):len(line)], '\n')) // full slice expr: append copies
	return err
}

type tcpHub struct {
	mu      sync.Mutex
	clients map[int64]map[*tcpClient]struct{} // user id -> that user's sessions
}

func newTCPHub() *tcpHub { return &tcpHub{clients: map[int64]map[*tcpClient]struct{}{}} }

func (h *tcpHub) add(uid int64, c *tcpClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.clients[uid] == nil {
		h.clients[uid] = map[*tcpClient]struct{}{}
	}
	h.clients[uid][c] = struct{}{}
}

func (h *tcpHub) remove(uid int64, c *tcpClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients[uid], c)
	if len(h.clients[uid]) == 0 {
		delete(h.clients, uid)
	}
}

func (h *tcpHub) count(uid int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients[uid])
}

// publish sends v to every session of user uid except the one named exceptSession.
func (h *tcpHub) publish(uid int64, exceptSession string, v any) {
	line, _ := json.Marshal(v)
	h.mu.Lock()
	var targets []*tcpClient
	for c := range h.clients[uid] { // only this user's sessions: other users are never touched
		if exceptSession == "" || c.session != exceptSession {
			targets = append(targets, c)
		}
	}
	h.mu.Unlock()
	for _, c := range targets {
		if err := c.send(line); err != nil {
			c.conn.Close() // handleTCP's read loop then ends and removes the client
		}
	}
}

// ServeTCP accepts connections until the listener is closed.
func (s *Server) ServeTCP(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.handleTCP(conn)
	}
}

func (s *Server) handleTCP(conn net.Conn) {
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(10 * time.Second)) // must authenticate quickly
	sc := bufio.NewScanner(conn)                           // splits the byte stream on '\n'
	if !sc.Scan() {
		return
	}
	var msg struct {
		Type    string `json:"type"`
		Token   string `json:"token"`
		Session string `json:"session"`
	}
	err := json.Unmarshal(sc.Bytes(), &msg)
	if err == nil && msg.Type != "auth" {
		err = errors.New("first message must be auth")
	}
	var cl *claims
	if err == nil {
		cl, err = s.parseToken(msg.Token)
	}
	client := &tcpClient{conn: conn, session: msg.Session}
	if err != nil {
		client.send([]byte(`{"type":"error","message":"unauthorized"}`))
		return
	}
	conn.SetReadDeadline(time.Time{}) // authenticated: no more read timeout

	s.tcp.add(cl.UserID, client)
	defer s.tcp.remove(cl.UserID, client)
	client.send([]byte(`{"type":"auth_ok"}`))

	for sc.Scan() { // we expect nothing more; this loop just notices when the client disconnects
	}
}

// =====================================================================
// UDP hub: best-effort new-chapter alerts. One JSON object per datagram.
// Clients send {"type":"subscribe","token":"<jwt>"} (or "unsubscribe") from the socket
// they also listen on; the server remembers that source address.
// =====================================================================

type udpHub struct {
	mu   sync.Mutex
	conn *net.UDPConn
	subs map[string]*net.UDPAddr
}

func newUDPHub() *udpHub { return &udpHub{subs: map[string]*net.UDPAddr{}} }

func (h *udpHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

func (h *udpHub) reply(addr *net.UDPAddr, v any) {
	line, _ := json.Marshal(v)
	h.conn.WriteToUDP(line, addr)
}

// broadcast sends v to every subscriber. Errors are ignored: UDP gives no delivery guarantee.
func (h *udpHub) broadcast(v any) {
	line, _ := json.Marshal(v)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.conn == nil {
		return
	}
	for key, addr := range h.subs {
		if _, err := h.conn.WriteToUDP(line, addr); err != nil {
			log.Println("udp: dropping subscriber", key, err)
			delete(h.subs, key)
		}
	}
}

// ServeUDP reads datagrams until the socket is closed.
func (s *Server) ServeUDP(conn *net.UDPConn) error {
	h := s.udp
	h.mu.Lock()
	h.conn = conn
	h.mu.Unlock()

	buf := make([]byte, 2048)
	for {
		n, addr, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			continue // e.g. Windows reports ICMP "port unreachable" here; keep serving
		}
		var msg struct {
			Type  string `json:"type"`
			Token string `json:"token"`
		}
		if json.Unmarshal(buf[:n], &msg) != nil {
			continue
		}
		if _, err := s.parseToken(msg.Token); err != nil {
			h.reply(addr, map[string]string{"type": "error", "message": "unauthorized"})
			continue
		}
		switch msg.Type {
		case "subscribe":
			h.mu.Lock()
			h.subs[addr.String()] = addr
			h.mu.Unlock()
			h.reply(addr, map[string]string{"type": "subscribed"})
		case "unsubscribe":
			h.mu.Lock()
			delete(h.subs, addr.String())
			h.mu.Unlock()
			h.reply(addr, map[string]string{"type": "unsubscribed"})
		}
	}
}

// =====================================================================
// WebSocket hub: chat rooms. A client belongs to exactly ONE room (chosen at connect time),
// and a broadcast only walks that room's clients, so rooms are isolated.
// =====================================================================

const (
	pongWait  = 60 * time.Second
	pingEvery = 30 * time.Second
)

type wsClient struct {
	conn *websocket.Conn
	room string
	user string
	send chan []byte // the writePump goroutine is the only writer to conn
}

type wsHub struct {
	mu    sync.Mutex
	rooms map[string]map[*wsClient]struct{}
}

func newWSHub() *wsHub { return &wsHub{rooms: map[string]map[*wsClient]struct{}{}} }

func (h *wsHub) register(c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rooms[c.room] == nil {
		h.rooms[c.room] = map[*wsClient]struct{}{}
	}
	h.rooms[c.room][c] = struct{}{}
}

// unregister is idempotent: the send channel is closed only by whoever removes the client.
func (h *wsHub) unregister(c *wsClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.rooms[c.room][c]; ok {
		delete(h.rooms[c.room], c)
		close(c.send)
		if len(h.rooms[c.room]) == 0 {
			delete(h.rooms, c.room)
		}
	}
}

func (h *wsHub) count(room string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.rooms[room])
}

func (h *wsHub) broadcast(room string, msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.rooms[room] {
		select {
		case c.send <- msg:
		default: // client too slow: drop it instead of blocking everyone else
			delete(h.rooms[room], c)
			close(c.send)
			c.conn.Close()
		}
	}
}

// sendTo answers one client (used for error replies). It checks membership under the lock
// so it can never write to a channel that unregister already closed.
func (h *wsHub) sendTo(c *wsClient, msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.rooms[c.room][c]; ok {
		select {
		case c.send <- msg:
		default:
		}
	}
}

type chatMsg struct {
	Type string `json:"type"`
	Room string `json:"room"`
	From string `json:"from,omitempty"`
	Text string `json:"text"`
	Time string `json:"time,omitempty"`
}

var upgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

// wsHandler: GET /ws?room=general (the auth middleware has already verified the JWT).
func (s *Server) wsHandler(c *gin.Context) {
	room := strings.TrimSpace(c.DefaultQuery("room", "general"))
	if room == "" || len(room) > 32 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "room must be 1-32 characters"})
		return
	}
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	cl := &wsClient{conn: conn, room: room, user: c.GetString("username"), send: make(chan []byte, 16)}
	s.ws.register(cl)
	go cl.writePump()
	cl.readPump(s.ws) // blocks until the client disconnects
}

func (c *wsClient) writePump() {
	ticker := time.NewTicker(pingEvery)
	defer ticker.Stop()
	defer c.conn.Close()
	for {
		select {
		case msg, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if !ok { // unregistered
				c.conn.WriteMessage(websocket.CloseMessage, nil)
				return
			}
			if c.conn.WriteMessage(websocket.TextMessage, msg) != nil {
				return
			}
		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if c.conn.WriteMessage(websocket.PingMessage, nil) != nil {
				return
			}
		}
	}
}

func (c *wsClient) readPump(h *wsHub) {
	defer func() {
		h.unregister(c) // remove the disconnected client from its room
		c.conn.Close()
	}()
	c.conn.SetReadLimit(4096)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		var in chatMsg
		text := ""
		if json.Unmarshal(data, &in) == nil {
			text = strings.TrimSpace(in.Text)
		}
		switch {
		case in.Type != "chat" || text == "" || len(text) > 500:
			c.replyError(h, "invalid message")
		case in.Room != c.room: // membership is enforced here, on the server
			c.replyError(h, "you are not a member of room "+in.Room)
		default:
			out, _ := json.Marshal(chatMsg{Type: "chat", Room: c.room, From: c.user, Text: text,
				Time: time.Now().Format("15:04:05")})
			h.broadcast(c.room, out)
		}
	}
}

func (c *wsClient) replyError(h *wsHub, text string) {
	out, _ := json.Marshal(chatMsg{Type: "error", Room: c.room, Text: text})
	h.sendTo(c, out)
}
