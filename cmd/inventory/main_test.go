package main

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "smartstock/inventory/gen/inventory/v1"
)

func TestRunRequiresDatabaseAndBrokers(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("KAFKA_BROKERS", "")
	if err := run(context.Background()); err == nil || !strings.Contains(err.Error(), "obligatorios") {
		t.Fatalf("se esperaba un error de configuración: %v", err)
	}
}

func TestRunServesInventoryAndStopsOnCancellation(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL no configurada")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	t.Setenv("GRPC_ADDR", address)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()

	dialCtx, stopDial := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopDial()
	conn, err := grpc.DialContext(dialCtx, address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("el servidor no inició: %v", err)
	}
	defer conn.Close()

	response, err := pb.NewInventoryServiceClient(conn).GetProduct(dialCtx, &pb.GetProductRequest{Sku: "SKU-001"})
	if err != nil || response.GetResult() != pb.GetProductResponse_FOUND {
		t.Fatalf("consulta de inventario: %v, %v", response, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("el servidor no terminó limpiamente: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("el servidor no terminó tras cancelar el contexto")
	}
}
