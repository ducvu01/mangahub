// Command catalog runs the gRPC Catalog Service (owns catalog.db).
package main

import (
	"log"
	"net"
	"os"

	"google.golang.org/grpc"

	"mangahub/internal/catalog"
	pb "mangahub/proto/catalogpb"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	db, err := catalog.Open(getenv("CATALOG_DB", "catalog.db"))
	if err != nil {
		log.Fatal(err)
	}
	if err := catalog.Seed(db, getenv("SEED_FILE", "seed/manga.json")); err != nil {
		log.Fatal("seed: ", err)
	}

	ln, err := net.Listen("tcp", ":"+getenv("GRPC_PORT", "9092"))
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterCatalogServer(srv, catalog.NewServer(db))
	log.Println("catalog gRPC service listening on", ln.Addr())
	log.Fatal(srv.Serve(ln))
}
