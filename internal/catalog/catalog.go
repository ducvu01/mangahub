// Package catalog is the gRPC Catalog Service. It is the only code that touches catalog.db.
package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	_ "modernc.org/sqlite" // pure-Go SQLite driver, registers as "sqlite"

	pb "mangahub/proto/catalogpb"
)

// Open opens (and creates) the catalog database.
func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one connection: no "database is locked" surprises, and ":memory:" works
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS manga (
		id             TEXT PRIMARY KEY,
		title          TEXT NOT NULL,
		author         TEXT NOT NULL,
		genres         TEXT NOT NULL,          -- comma-separated
		status         TEXT NOT NULL,
		total_chapters INTEGER NOT NULL CHECK (total_chapters >= 0),
		description    TEXT NOT NULL)`)
	return db, err
}

// Seed imports the JSON file, but only when the manga table is empty.
func Seed(db *sql.DB, jsonPath string) error {
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM manga").Scan(&n); err != nil || n > 0 {
		return err
	}
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		return err
	}
	var items []struct {
		ID            string   `json:"id"`
		Title         string   `json:"title"`
		Author        string   `json:"author"`
		Genres        []string `json:"genres"`
		Status        string   `json:"status"`
		TotalChapters int      `json:"total_chapters"`
		Description   string   `json:"description"`
	}
	if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, m := range items {
		_, err := tx.Exec(`INSERT INTO manga (id, title, author, genres, status, total_chapters, description)
			VALUES (?, ?, ?, ?, ?, ?, ?)`,
			m.ID, m.Title, m.Author, strings.Join(m.Genres, ","), m.Status, m.TotalChapters, m.Description)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Server implements the generated pb.CatalogServer interface.
type Server struct {
	pb.UnimplementedCatalogServer
	db *sql.DB
}

func NewServer(db *sql.DB) *Server { return &Server{db: db} }

const columns = "id, title, author, genres, status, total_chapters, description"

type scanner interface{ Scan(dest ...any) error }

func scanManga(row scanner) (*pb.Manga, error) {
	m := &pb.Manga{}
	var genres string
	if err := row.Scan(&m.Id, &m.Title, &m.Author, &genres, &m.Status, &m.TotalChapters, &m.Description); err != nil {
		return nil, err
	}
	if genres != "" {
		m.Genres = strings.Split(genres, ",")
	}
	return m, nil
}

func (s *Server) SearchManga(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	like := "%" + strings.TrimSpace(req.Query) + "%"
	rows, err := s.db.QueryContext(ctx,
		"SELECT "+columns+" FROM manga WHERE title LIKE ? OR author LIKE ? OR genres LIKE ? ORDER BY title LIMIT 50",
		like, like, like)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	defer rows.Close()
	resp := &pb.SearchResponse{}
	for rows.Next() {
		m, err := scanManga(rows)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		resp.Manga = append(resp.Manga, m)
	}
	return resp, rows.Err()
}

func (s *Server) GetManga(ctx context.Context, req *pb.GetRequest) (*pb.Manga, error) {
	if req.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	m, err := scanManga(s.db.QueryRowContext(ctx, "SELECT "+columns+" FROM manga WHERE id = ?", req.Id))
	if err == sql.ErrNoRows {
		return nil, status.Error(codes.NotFound, "manga not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return m, nil
}

// UpdateChapters raises total_chapters. Lowering it is rejected.
func (s *Server) UpdateChapters(ctx context.Context, req *pb.UpdateChaptersRequest) (*pb.Manga, error) {
	if req.Id == "" || req.TotalChapters < 0 {
		return nil, status.Error(codes.InvalidArgument, "id and a non-negative total_chapters are required")
	}
	res, err := s.db.ExecContext(ctx,
		"UPDATE manga SET total_chapters = ? WHERE id = ? AND total_chapters <= ?",
		req.TotalChapters, req.Id, req.TotalChapters)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, err := s.GetManga(ctx, &pb.GetRequest{Id: req.Id}); err != nil {
			return nil, err // NotFound
		}
		return nil, status.Error(codes.InvalidArgument, "total_chapters cannot be lower than the current value")
	}
	return s.GetManga(ctx, &pb.GetRequest{Id: req.Id})
}
