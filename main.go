// Portunexia is a loopback proxy for the Venice AI API. It holds an ordered list
// of inference keys and picks one per request: the first key with credit in the
// best available tier (DIEM, then bundled credits, then USD).
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"
)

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
	return server.Serve(listener)
}
