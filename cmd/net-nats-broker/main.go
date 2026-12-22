package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jmjlabs/net-nats-broker/internal/broker"
	"github.com/jmjlabs/net-nats-broker/internal/demo"
)

func main() {
	runDemo := flag.Bool("demo", false, "run self-contained NATS Core wildcard & queue-group walkthrough and exit")
	addr := flag.String("addr", ":4222", "NATS TCP listen address")
	serverID := flag.String("server-id", "JMJLABS-NATS-01", "NATS INFO server_id identifier")
	maxPayload := flag.Int("max-payload", 1048576, "maximum PUB payload size in bytes")
	maxConns := flag.Int("max-conns", 1024, "maximum concurrent client connections")
	authToken := flag.String("auth-token", "", "optional CONNECT auth_token secret")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "graceful drain timeout")
	flag.Parse()

	if *runDemo {
		if err := demo.RunCLI(os.Stdout); err != nil {
			os.Exit(1)
		}
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	brk, err := broker.New(broker.Config{
		Addr:       *addr,
		ServerID:   *serverID,
		MaxPayload: *maxPayload,
		MaxConns:   *maxConns,
		AuthToken:  *authToken,
		Logger:     logger,
	})
	if err != nil {
		logger.Error("invalid broker configuration", "error", err)
		os.Exit(1)
	}

	if err := brk.Start(); err != nil {
		logger.Error("failed to start NATS broker", "error", err)
		os.Exit(1)
	}
	logger.Info("nats broker listening", "addr", brk.Addr(), "server_id", *serverID)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	if err := brk.Shutdown(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		logger.Error("shutdown error", "error", err)
		os.Exit(1)
	}
}
