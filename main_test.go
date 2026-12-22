package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestShutdown(t *testing.T) {
	for _, tt := range []struct {
		name     string
		finishes bool // within the grace period
		grace    time.Duration
	}{
		{"stream finishes", true, 10 * time.Second},
		{"stream is cut off", false, 50 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			finish := make(chan struct{})
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.WriteString(w, "first ")
				w.(http.Flusher).Flush()
				select {
				case <-finish:
					io.WriteString(w, "last")
				case <-r.Context().Done():
					panic(http.ErrAbortHandler)
				}
			})}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := listener.Addr().String()
			ctx, shutdown := context.WithCancel(t.Context())
			defer shutdown()
			logs := new(lockedBuffer)
			served := make(chan error, 1)
			go func() {
				served <- serve(ctx, server, listener, tt.grace, slog.New(slog.NewTextHandler(logs, nil)))
			}()

			resp, err := http.Get("http://" + address)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			shutdown()
			waitFor(t, "the listener to close", func() bool {
				conn, err := net.Dial("tcp", address)
				if err == nil {
					conn.Close()
				}
				return err != nil
			})
			if tt.finishes {
				select {
				case <-served:
					t.Error("did not wait for the active stream")
				default:
				}
				close(finish)
			}

			body, err := io.ReadAll(resp.Body)
			if complete := err == nil && string(body) == "first last"; complete != tt.finishes {
				t.Errorf("got body %q and error %v", body, err)
			}
			select {
			case err := <-served:
				if err != nil {
					t.Errorf("serve returned %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("serve did not return")
			}
			if cut := strings.Contains(logs.String(), "cutting off"); cut == tt.finishes {
				t.Errorf("logs:\n%s", logs)
			}
		})
	}
}

func TestServeError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener.Close()
	if err := serve(t.Context(), new(http.Server), listener, 0, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("got no error for a closed listener")
	}
}
