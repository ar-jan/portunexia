// Portunexia is a loopback proxy for the Venice AI API. It holds an ordered list
// of inference keys and picks one per request: the first key with credit in the
// best available tier (DIEM, then bundled credits, then USD).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// shutdownGrace is how long active requests may take to finish on shutdown. It
// is less than the 7 seconds that runit's sv waits by default.
const shutdownGrace = 5 * time.Second

func main() {
	listen := flag.String("listen", defaultListen, "loopback `address` to listen on")
	upstream := flag.String("upstream", defaultUpstream, "Venice API base `URL`; plain HTTP only for loopback")
	flag.Parse()

	if err := run(*listen, *upstream); err != nil {
		fmt.Fprintln(os.Stderr, "portunexia:", err)
		os.Exit(1)
	}
}

func run(listen, upstream string) error {
	if flag.NArg() > 0 {
		return errors.New("unexpected command-line arguments")
	}
	cfg, err := newConfig(os.Getenv("PORTUNEXIA_TOKEN"), os.Getenv("PORTUNEXIA_KEYS"), listen, upstream)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal kills the process at once

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	server := &http.Server{
		Handler:           newHandler(cfg, logger, wallClock),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// No WriteTimeout: it would cut long streams.
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return err
	}
	logger.Info("listening", "address", listener.Addr().String(), "keys", len(cfg.keys))
	return serve(ctx, server, listener, shutdownGrace, logger)
}

// serve runs the server until ctx is done. It then stops accepting requests and
// gives active ones the grace period to finish before cutting them off.
func serve(ctx context.Context, server *http.Server, listener net.Listener, grace time.Duration, logger *slog.Logger) error {
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}

	logger.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		logger.Warn("cutting off active requests", "error", err)
		server.Close()
	}
	return nil
}
