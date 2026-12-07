package catalog

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "mangahub/proto/catalogpb"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := Seed(db, "../../seed/manga.json"); err != nil {
		t.Fatal(err)
	}
	return NewServer(db)
}

func TestSeedHasEnoughData(t *testing.T) {
	s := newTestServer(t)
	resp, err := s.SearchManga(context.Background(), &pb.SearchRequest{Query: ""})
	if err != nil || len(resp.Manga) < 30 {
		t.Fatalf("want >= 30 manga, got %d (err %v)", len(resp.Manga), err)
	}
	genres := map[string]bool{}
	for _, m := range resp.Manga {
		for _, g := range m.Genres {
			genres[g] = true
		}
	}
	if len(genres) < 4 {
		t.Fatalf("want >= 4 genres, got %d", len(genres))
	}
	// Seeding again must not duplicate (it only runs on an empty table).
	if err := Seed(s.db, "../../seed/manga.json"); err != nil {
		t.Fatal(err)
	}
	again, _ := s.SearchManga(context.Background(), &pb.SearchRequest{})
	if len(again.Manga) != len(resp.Manga) {
		t.Fatal("seed ran twice")
	}
}

func TestGetAndUpdateErrors(t *testing.T) {
	s := newTestServer(t)
	ctx := context.Background()

	_, err := s.GetManga(ctx, &pb.GetRequest{Id: "nope"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
	m, _ := s.GetManga(ctx, &pb.GetRequest{Id: "one-piece"})

	_, err = s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "one-piece", TotalChapters: m.TotalChapters - 1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("lowering chapters: want InvalidArgument, got %v", err)
	}
	_, err = s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "nope", TotalChapters: 5})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unknown id: want NotFound, got %v", err)
	}
	updated, err := s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "one-piece", TotalChapters: m.TotalChapters + 1})
	if err != nil || updated.TotalChapters != m.TotalChapters+1 {
		t.Fatalf("update failed: %v %v", updated, err)
	}
}
