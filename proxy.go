package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// maxBody is Venice's limit for JSON requests.
	maxBody = 35 << 20

	// statusClientClosed is only seen in the log: the client is gone.
	statusClientClosed = 499

	apiPrefix = "/api/v1/"
)

// Paths below apiPrefix. Everything else is refused.
var (
	publicPaths = []string{"models", "models/traits", "models/compatibility_mapping"}
	billedPaths = []string{
		"chat/completions", "responses", "embeddings", "systemone", "decisions",
		"augment/search", "augment/scrape",
	}
)

// newTransport returns the transport shared by all upstream requests. It has
// no response-header timeout, because reasoning models can be slow to start;
// client cancellation ends a call.
func newTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.DisableCompression = true // pass bodies through as they are
	return t
}

// newHandler returns the proxy's complete HTTP handler.
func newHandler(cfg config, logger *slog.Logger, now func() time.Time) http.Handler {
	transport := newTransport()
	p := newPool(cfg.keys, cfg.upstream, transport, now)

	mux := http.NewServeMux()
	for _, path := range publicPaths {
		mux.Handle("GET "+apiPrefix+path, newProxy(cfg.upstream.JoinPath(path), transport, logger))
	}
	for _, path := range billedPaths {
		proxy := newProxy(cfg.upstream.JoinPath(path), p, logger)
		mux.HandleFunc("POST "+apiPrefix+path, func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, maxBody)
			proxy.ServeHTTP(w, r)
		})
	}
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, p.status())
	})
	return logRequests(logger, requireToken(cfg.token, mux))
}

// newProxy forwards requests to target, keeping only their query string, body
// and allowed headers.
func newProxy(target *url.URL, transport http.RoundTripper, logger *slog.Logger) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(r *httputil.ProxyRequest) {
			u := *target
			u.RawQuery = r.Out.URL.RawQuery
			r.Out.URL = &u
			r.Out.Host = ""
			for name := range r.Out.Header {
				if !forwardHeader(name) {
					delete(r.Out.Header, name)
				}
			}
		},
		ErrorHandler: handleProxyError,
		ErrorLog:     slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
}

// forwardHeader reports whether a request header is sent to Venice. The list
// must not include Idempotency-Key: Venice ignores it on inference, but it
// makes Go's transport resend POST requests.
func forwardHeader(name string) bool {
	switch name {
	case "Accept", "Accept-Encoding", "Content-Type", "User-Agent":
		return true
	}
	return strings.HasPrefix(name, "X-Venice-")
}

var errRequestBody = errors.New("could not read the request body")

// RoundTrip sends a billed request with the best key. If Venice answers 402, it
// moves on to the next key. It never repeats a request for any other reason.
func (p *pool) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		defer req.Body.Close()
		var err error
		if body, err = io.ReadAll(req.Body); err != nil {
			return nil, fmt.Errorf("%w: %w", errRequestBody, err)
		}
	}

	arrived := p.now()
	info := infoFrom(req.Context())
	tried := make([]bool, len(p.keys))
	var rejected *http.Response // the latest 402
	for {
		c, err := p.pick(req.Context(), arrived)
		if rejected != nil {
			// tried matters only if a 402 took so long that a block expired.
			if _, noKey := errors.AsType[*noKeyError](err); noKey || err == nil && tried[c.index] {
				return rejected, nil
			}
			rejected.Body.Close()
		}
		if err != nil {
			return nil, err
		}
		tried[c.index] = true
		info.key, info.tier = p.keys[c.index].name, c.tier.String()

		resp, err := p.send(req, body, c.index)
		if err != nil || resp.StatusCode != http.StatusPaymentRequired {
			return resp, err
		}
		p.block(c.index)
		rejected = resp
	}
}

// send makes one attempt with key i.
func (p *pool) send(req *http.Request, body []byte, i int) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.Header.Set("Authorization", "Bearer "+p.keys[i].secret)
	out.ContentLength = int64(len(body))
	out.TransferEncoding = nil
	// GetBody lets the transport use another connection if an idle one turns
	// out to be closed before anything was written to it.
	out.GetBody = func() (io.ReadCloser, error) {
		if len(body) == 0 {
			return http.NoBody, nil
		}
		return io.NopCloser(bytes.NewReader(body)), nil
	}
	out.Body, _ = out.GetBody()

	resp, err := p.transport.RoundTrip(out)
	if err != nil {
		p.markUsed(i) // it may have been billed
		return nil, err
	}
	resp.Body = &notifyBody{ReadCloser: resp.Body, closed: sync.OnceFunc(func() {
		p.markUsed(i)
		// Not tied to the request, which is over. The poll has its own timeout.
		go p.refresh(context.Background(), i, p.now())
	})}
	return resp, nil
}

// A notifyBody calls closed after it is closed.
type notifyBody struct {
	io.ReadCloser
	closed func()
}

func (b *notifyBody) Close() error {
	defer b.closed()
	return b.ReadCloser.Close()
}

// handleProxyError answers a request for which there is no upstream response.
func handleProxyError(w http.ResponseWriter, r *http.Request, err error) {
	infoFrom(r.Context()).err = err
	if noKey, ok := errors.AsType[*noKeyError](err); ok {
		if noKey.status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", strconv.Itoa(int(pollRetryDelay.Seconds())))
		}
		writeError(w, noKey.status, noKey.message)
		return
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeError(w, http.StatusRequestEntityTooLarge, "request body is larger than 35 MB")
		return
	}
	switch {
	case r.Context().Err() != nil:
		w.WriteHeader(statusClientClosed)
	case errors.Is(err, errRequestBody):
		writeError(w, http.StatusBadRequest, errRequestBody.Error())
	default:
		writeError(w, http.StatusBadGateway, "request to Venice failed: "+err.Error())
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // fails only if the client is gone
}

// requireToken rejects requests without the local bearer token.
func requireToken(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, got, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "missing or wrong local token (PORTUNEXIA_TOKEN)")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// A requestInfo collects what is logged about a request while it is handled.
type requestInfo struct {
	key, tier string
	err       error
}

type requestInfoKey struct{}

// infoFrom returns the request's info, or a throwaway one if there is none.
func infoFrom(ctx context.Context) *requestInfo {
	if info, ok := ctx.Value(requestInfoKey{}).(*requestInfo); ok {
		return info
	}
	return new(requestInfo)
}

// logRequests logs one line per request, once it is finished. It must not log
// tokens, headers, bodies or request paths that match no route.
func logRequests(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		info := new(requestInfo)
		r = r.WithContext(context.WithValue(r.Context(), requestInfoKey{}, info))
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		aborted := true
		// Deferred, because ReverseProxy panics to abort a truncated response.
		defer func() {
			attrs := []slog.Attr{
				slog.String("route", r.Pattern), // set by the mux
				slog.Int("status", rec.status),
				slog.Duration("duration", time.Since(start)),
			}
			if info.key != "" {
				attrs = append(attrs, slog.String("key", info.key), slog.String("tier", info.tier))
			}
			for _, name := range []string{"X-Request-Id", "X-Inference-Request-Id", "Cf-Ray"} {
				if id := w.Header().Get(name); id != "" {
					attrs = append(attrs, slog.String(strings.ToLower(name), id))
				}
			}
			if info.err != nil {
				attrs = append(attrs, slog.String("error", info.err.Error()))
			}
			if aborted {
				attrs = append(attrs, slog.Bool("aborted", true))
			}
			logger.LogAttrs(context.Background(), slog.LevelInfo, "request", attrs...)
		}()
		next.ServeHTTP(rec, r)
		aborted = false
	})
}

// A statusRecorder remembers the response status.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if status >= 200 { // not an informational response
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

// Unwrap lets http.ResponseController flush streams.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// A poolStatus is the reply to GET /status.
type poolStatus struct {
	Winner *winnerStatus `json:"winner"`          // null if no key can serve
	Error  string        `json:"error,omitempty"` // why there is no winner
	Keys   []keyStatus   `json:"keys"`
}

type winnerStatus struct {
	Name string `json:"name"`
	// NeedsPoll means the key is polled first, which can change the winner.
	NeedsPoll bool `json:"needs_poll"`
}

type keyStatus struct {
	Name         string             `json:"name"`
	Tier         *string            `json:"tier"`     // null if never polled
	Balances     map[string]float64 `json:"balances"` // null if not reported
	Reason       string             `json:"reason,omitempty"`
	Fresh        bool               `json:"fresh"`
	AsOf         time.Time          `json:"as_of,omitzero"`
	BlockedUntil time.Time          `json:"blocked_until,omitzero"`
	RetryPollAt  time.Time          `json:"retry_poll_at,omitzero"`
	PollError    string             `json:"poll_error,omitempty"`
}

// status describes the pool as a request arriving now would find it. It never
// polls.
func (p *pool) status() poolStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()

	var s poolStatus
	if c := choose(p.keys, now, now); c.index >= 0 {
		s.Winner = &winnerStatus{Name: p.keys[c.index].name, NeedsPoll: c.poll}
	} else {
		s.Error = newNoKeyError(p.keys, c.unknown, now, now).message
	}
	for i := range p.keys {
		k := &p.keys[i]
		ks := keyStatus{
			Name:      k.name,
			Reason:    k.last.reason,
			Fresh:     k.fresh(now, now),
			AsOf:      k.asOf,
			PollError: k.pollErr,
		}
		if !k.asOf.IsZero() {
			ks.Tier = new(k.last.tier.String())
		}
		if b := k.last.balances; b != nil {
			ks.Balances = map[string]float64{
				tierDIEM.String():    b.diem,
				tierBundled.String(): b.bundled,
				tierUSD.String():     b.usd,
			}
		}
		if now.Before(k.blockedUntil) {
			ks.BlockedUntil = k.blockedUntil
		}
		if now.Before(k.retryPollAt) {
			ks.RetryPollAt = k.retryPollAt
		}
		s.Keys = append(s.Keys, ks)
	}
	return s
}
