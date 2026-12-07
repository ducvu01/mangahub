// Command backend runs the Gin REST API plus the TCP, UDP and WebSocket servers.
package main

import (
	"log"
	"net"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"mangahub/internal/server"
	pb "mangahub/proto/catalogpb"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	secret := getenv("JWT_SECRET", "dev-secret-change-me")
	if secret == "dev-secret-change-me" {
		log.Println("WARNING: using the default JWT_SECRET; set JWT_SECRET for anything but a demo")
	}

	db, err := server.OpenDB(getenv("DB_PATH", "mangahub.db"))
	if err != nil {
		log.Fatal(err)
	}

	// grpc.NewClient does not connect yet; every call has a deadline and fails fast if the catalog is down.
	conn, err := grpc.NewClient(getenv("CATALOG_ADDR", "localhost:9092"),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	srv := server.New(db, pb.NewCatalogClient(conn), server.Config{
		JWTSecret:      secret,
		AdminUser:      getenv("ADMIN_USER", "admin"),
		CatalogTimeout: 2 * time.Second,
	})

	tcpLn, err := net.Listen("tcp", ":"+getenv("TCP_PORT", "9090"))
	if err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(srv.ServeTCP(tcpLn)) }()

	udpAddr, err := net.ResolveUDPAddr("udp", ":"+getenv("UDP_PORT", "9091"))
	if err != nil {
		log.Fatal(err)
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(srv.ServeUDP(udpConn)) }()

	log.Printf("TCP on %s, UDP on %s", tcpLn.Addr(), udpConn.LocalAddr())
	log.Fatal(srv.Router().Run(":" + getenv("HTTP_PORT", "8080"))) // HTTP + WebSocket
}
