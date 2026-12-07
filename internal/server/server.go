// Package server is the MangaHub backend: REST (Gin) + SQLite, plus the TCP, UDP and
// WebSocket hubs (see hubs.go). Catalog data only ever comes from the gRPC catalog service.
package server

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	_ "modernc.org/sqlite" // pure-Go SQLite driver, registers as "sqlite"

	pb "mangahub/proto/catalogpb"
)

type Config struct {
	JWTSecret      string
	AdminUser      string        // the only username allowed to trigger chapter releases
	CatalogTimeout time.Duration // deadline for every gRPC call to the catalog
}

type Server struct {
	db      *sql.DB
	catalog pb.CatalogClient
	cfg     Config
	tcp     *tcpHub
	udp     *udpHub
	ws      *wsHub
}

func New(db *sql.DB, catalog pb.CatalogClient, cfg Config) *Server {
	return &Server{db: db, catalog: catalog, cfg: cfg, tcp: newTCPHub(), udp: newUDPHub(), ws: newWSHub()}
}

// OpenDB opens mangahub.db and creates the tables.
func OpenDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS users (
			id            INTEGER PRIMARY KEY AUTOINCREMENT,
			username      TEXT NOT NULL UNIQUE,
			password_hash TEXT NOT NULL,
			created_at    TEXT NOT NULL);
		CREATE TABLE IF NOT EXISTS user_library (
			user_id         INTEGER NOT NULL REFERENCES users(id),
			manga_id        TEXT NOT NULL,
			status          TEXT NOT NULL CHECK (status IN ('plan-to-read','reading','completed')),
			current_chapter INTEGER NOT NULL DEFAULT 0 CHECK (current_chapter >= 0),
			updated_at      TEXT NOT NULL,
			version         INTEGER NOT NULL DEFAULT 1,
			PRIMARY KEY (user_id, manga_id));`)
	return db, err
}

func (s *Server) Router() *gin.Engine {
	r := gin.Default()
	r.POST("/api/auth/register", s.register)
	r.POST("/api/auth/login", s.login)
	r.GET("/api/health", s.health)

	api := r.Group("/api", s.auth)
	api.GET("/manga", s.searchManga)
	api.GET("/manga/:id", s.getManga)
	api.GET("/library", s.getLibrary)
	api.POST("/library", s.addToLibrary)
	api.PUT("/library/:mangaId/progress", s.updateProgress)
	api.POST("/admin/manga/:id/release", s.release)

	r.GET("/ws", s.auth, s.wsHandler)
	return r
}

// ---------- JWT ----------

type claims struct {
	UserID   int64  `json:"uid"`
	Username string `json:"username"`
	jwt.RegisteredClaims
}

func (s *Server) newToken(id int64, username string) (string, error) {
	c := claims{UserID: id, Username: username,
		RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(24 * time.Hour))}}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(s.cfg.JWTSecret))
}

func (s *Server) parseToken(token string) (*claims, error) {
	c := &claims{}
	_, err := jwt.ParseWithClaims(token, c,
		func(*jwt.Token) (any, error) { return []byte(s.cfg.JWTSecret), nil },
		jwt.WithValidMethods([]string{"HS256"}))
	if err != nil {
		return nil, err
	}
	return c, nil
}

// auth is the Gin middleware for protected routes. The user id comes ONLY from the verified token.
func (s *Server) auth(c *gin.Context) {
	cl, err := s.parseToken(strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer "))
	if err != nil {
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "missing or invalid token"})
		return
	}
	c.Set("uid", cl.UserID)
	c.Set("username", cl.Username)
	c.Next()
}

// ---------- F01: accounts ----------

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (s *Server) register(c *gin.Context) {
	var req credentials
	if c.ShouldBindJSON(&req) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	req.Username = strings.TrimSpace(req.Username)
	if len(req.Username) < 3 || len(req.Username) > 32 || len(req.Password) < 6 || len(req.Password) > 72 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "username must be 3-32 characters and password 6-72 characters"})
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not hash password"})
		return
	}
	_, err = s.db.Exec("INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
		req.Username, string(hash), time.Now().UTC().Format(time.RFC3339))
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			c.JSON(http.StatusConflict, gin.H{"error": "username already taken"})
			return
		}
		log.Println("register:", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}
	c.JSON(http.StatusCreated, gin.H{"username": req.Username})
}

func (s *Server) login(c *gin.Context) {
	var req credentials
	if c.ShouldBindJSON(&req) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	var id int64
	var hash string
	err := s.db.QueryRow("SELECT id, password_hash FROM users WHERE username = ?", req.Username).Scan(&id, &hash)
	if err != nil || bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.Password)) != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid username or password"})
		return
	}
	token, err := s.newToken(id, req.Username)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "could not create token"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"token": token, "username": req.Username})
}

// ---------- F02 / F06: catalog through gRPC ----------

type mangaJSON struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int      `json:"total_chapters"`
	Description   string   `json:"description"`
}

func toJSON(m *pb.Manga) mangaJSON {
	genres := m.Genres
	if genres == nil {
		genres = []string{}
	}
	return mangaJSON{m.Id, m.Title, m.Author, genres, m.Status, int(m.TotalChapters), m.Description}
}

// catalogCtx gives every gRPC call a deadline, so a dead catalog can never hang a request.
func (s *Server) catalogCtx(c *gin.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.Request.Context(), s.cfg.CatalogTimeout)
}

// catalogError translates a gRPC status into an HTTP response.
func catalogError(c *gin.Context, err error) {
	switch status.Code(err) {
	case codes.NotFound:
		c.JSON(http.StatusNotFound, gin.H{"error": "manga not found"})
	case codes.InvalidArgument:
		c.JSON(http.StatusBadRequest, gin.H{"error": status.Convert(err).Message()})
	default: // Unavailable, DeadlineExceeded, ...
		log.Println("catalog error:", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "catalog service unavailable"})
	}
}

func (s *Server) searchManga(c *gin.Context) {
	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	resp, err := s.catalog.SearchManga(ctx, &pb.SearchRequest{Query: c.Query("q")})
	if err != nil {
		catalogError(c, err)
		return
	}
	list := make([]mangaJSON, 0, len(resp.Manga))
	for _, m := range resp.Manga {
		list = append(list, toJSON(m))
	}
	c.JSON(http.StatusOK, gin.H{"manga": list})
}

func (s *Server) getManga(c *gin.Context) {
	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	m, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: c.Param("id")})
	if err != nil {
		catalogError(c, err)
		return
	}
	c.JSON(http.StatusOK, toJSON(m))
}

// health always answers 200 if the backend is up, and reports whether the catalog answers too.
func (s *Server) health(c *gin.Context) {
	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	_, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: "health-probe"})
	catalogState := "up" // NotFound still means the service answered
	if code := status.Code(err); code != codes.OK && code != codes.NotFound {
		catalogState = "down"
	}
	c.JSON(http.StatusOK, gin.H{"status": "ok", "catalog": catalogState})
}

// ---------- F03: library and progress ----------

type libItem struct {
	MangaID        string `json:"manga_id"`
	Title          string `json:"title"`
	Status         string `json:"status"`
	CurrentChapter int    `json:"current_chapter"`
	TotalChapters  int    `json:"total_chapters"`
	UpdatedAt      string `json:"updated_at"`
	Version        int    `json:"version"`
}

type progressEvent struct {
	Type    string `json:"type"`
	MangaID string `json:"manga_id"`
	Chapter int    `json:"chapter"`
	Status  string `json:"status"`
	Version int    `json:"version"`
}

func validStatus(st string) bool { return st == "plan-to-read" || st == "reading" || st == "completed" }

func (s *Server) getLibrary(c *gin.Context) {
	rows, err := s.db.Query(`SELECT manga_id, status, current_chapter, updated_at, version
		FROM user_library WHERE user_id = ? ORDER BY updated_at DESC, manga_id`, c.GetInt64("uid"))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}
	items := []libItem{}
	for rows.Next() {
		var it libItem
		if err := rows.Scan(&it.MangaID, &it.Status, &it.CurrentChapter, &it.UpdatedAt, &it.Version); err != nil {
			rows.Close()
			c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
			return
		}
		it.Title = it.MangaID // fallback if the catalog is down: the library still works
		items = append(items, it)
	}
	rows.Close()

	// Add title and total_chapters from the catalog; stop at the first failure.
	for i := range items {
		ctx, cancel := s.catalogCtx(c)
		m, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: items[i].MangaID})
		cancel()
		if err != nil {
			break
		}
		items[i].Title, items[i].TotalChapters = m.Title, int(m.TotalChapters)
	}
	c.JSON(http.StatusOK, gin.H{"library": items})
}

func (s *Server) addToLibrary(c *gin.Context) {
	var req struct {
		MangaID string `json:"manga_id"`
		Status  string `json:"status"`
	}
	if c.ShouldBindJSON(&req) != nil || req.MangaID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "manga_id is required"})
		return
	}
	if req.Status == "" {
		req.Status = "plan-to-read"
	}
	if !validStatus(req.Status) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "status must be plan-to-read, reading or completed"})
		return
	}
	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	m, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: req.MangaID}) // does it exist?
	if err != nil {
		catalogError(c, err)
		return
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err = s.db.Exec(`INSERT INTO user_library (user_id, manga_id, status, current_chapter, updated_at, version)
		VALUES (?, ?, ?, 0, ?, 1)`, c.GetInt64("uid"), req.MangaID, req.Status, now)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") { // PRIMARY KEY (user_id, manga_id)
			c.JSON(http.StatusConflict, gin.H{"error": "already in your library"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}
	c.JSON(http.StatusCreated, libItem{MangaID: m.Id, Title: m.Title, Status: req.Status,
		TotalChapters: int(m.TotalChapters), UpdatedAt: now, Version: 1})
}

func (s *Server) updateProgress(c *gin.Context) {
	uid, mangaID := c.GetInt64("uid"), c.Param("mangaId")
	var req struct {
		Chapter *int   `json:"current_chapter"`
		Status  string `json:"status"` // optional
	}
	if c.ShouldBindJSON(&req) != nil || req.Chapter == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "current_chapter is required"})
		return
	}
	if req.Status != "" && !validStatus(req.Status) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "status must be plan-to-read, reading or completed"})
		return
	}

	var oldStatus string
	err := s.db.QueryRow("SELECT status FROM user_library WHERE user_id = ? AND manga_id = ?", uid, mangaID).Scan(&oldStatus)
	if err == sql.ErrNoRows {
		c.JSON(http.StatusNotFound, gin.H{"error": "manga is not in your library"})
		return
	} else if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}

	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	m, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: mangaID}) // total_chapters comes from the catalog
	if err != nil {
		catalogError(c, err)
		return
	}
	if *req.Chapter < 0 || *req.Chapter > int(m.TotalChapters) {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("current_chapter must be between 0 and %d", m.TotalChapters)})
		return
	}
	if req.Status == "" {
		req.Status = oldStatus
	}

	// Update and read the new version in one transaction.
	now := time.Now().UTC().Format(time.RFC3339)
	var version int
	tx, err := s.db.Begin()
	if err == nil {
		defer tx.Rollback()
		_, err = tx.Exec(`UPDATE user_library SET current_chapter = ?, status = ?, updated_at = ?, version = version + 1
			WHERE user_id = ? AND manga_id = ?`, *req.Chapter, req.Status, now, uid, mangaID)
		if err == nil {
			err = tx.QueryRow("SELECT version FROM user_library WHERE user_id = ? AND manga_id = ?", uid, mangaID).Scan(&version)
		}
		if err == nil {
			err = tx.Commit()
		}
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "database error"})
		return
	}

	// The database write succeeded: now push the event to this user's OTHER TCP sessions.
	s.tcp.publish(uid, c.GetHeader("X-Session-ID"), progressEvent{
		Type: "progress_updated", MangaID: mangaID, Chapter: *req.Chapter, Status: req.Status, Version: version})

	c.JSON(http.StatusOK, libItem{MangaID: mangaID, Title: m.Title, Status: req.Status,
		CurrentChapter: *req.Chapter, TotalChapters: int(m.TotalChapters), UpdatedAt: now, Version: version})
}

// ---------- F04: chapter release (admin/demo) ----------

type newChapterEvent struct {
	Type    string `json:"type"`
	MangaID string `json:"manga_id"`
	Title   string `json:"title"`
	Chapter int    `json:"chapter"`
}

func (s *Server) release(c *gin.Context) {
	if c.GetString("username") != s.cfg.AdminUser {
		c.JSON(http.StatusForbidden, gin.H{"error": "admin only"})
		return
	}
	ctx, cancel := s.catalogCtx(c)
	defer cancel()
	m, err := s.catalog.GetManga(ctx, &pb.GetRequest{Id: c.Param("id")})
	if err != nil {
		catalogError(c, err)
		return
	}
	updated, err := s.catalog.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: m.Id, TotalChapters: m.TotalChapters + 1})
	if err != nil {
		catalogError(c, err)
		return
	}
	s.udp.broadcast(newChapterEvent{Type: "new_chapter", MangaID: updated.Id, Title: updated.Title, Chapter: int(updated.TotalChapters)})
	c.JSON(http.StatusOK, toJSON(updated))
}
