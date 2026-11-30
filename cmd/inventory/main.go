package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	pb "smartstock/inventory/gen/inventory/v1"
	"smartstock/inventory/internal/inventory"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	databaseURL := os.Getenv("DATABASE_URL")
	brokers := os.Getenv("KAFKA_BROKERS")
	if databaseURL == "" || brokers == "" {
		return errors.New("DATABASE_URL y KAFKA_BROKERS son obligatorios")
	}
	db, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := inventory.Migrate(ctx, db); err != nil {
		return err
	}
	address := os.Getenv("GRPC_ADDR")
	if address == "" {
		address = ":50051"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(brokers, ",")...),
		Topic:        "inventory.stock_low.v1",
		RequiredAcks: kafka.RequireAll,
	}
	defer writer.Close()
	go func() {
		for ctx.Err() == nil {
			published, err := inventory.PublishOne(ctx, db, writer)
			if err != nil && ctx.Err() == nil {
				log.Printf("error publicando outbox: %v", err)
			}
			if err != nil || !published {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Second):
				}
			}
		}
	}()
	server := grpc.NewServer()
	pb.RegisterInventoryServiceServer(server, &inventory.Service{DB: db})
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	log.Printf("gRPC escuchando en %s", address)
	return server.Serve(listener)
}
