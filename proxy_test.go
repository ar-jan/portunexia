package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const chatPath = "/api/v1/chat/completions"

// A lockedBuffer collects log output from several goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// A call is a request that reached the fake Venice, other than a poll.
type call struct {
	key    string // "" if it had no Authorization
	method string
	uri    string
	header http.Header
	body   string
}

// proxyTest runs the whole proxy in front of a fake Venice.
type proxyTest struct {
	*poolTest
	t     *testing.T
	proxy *httptest.Server
	logs  *lockedBuffer

	mu      sync.Mutex
	calls   []call
	respond respondFunc
}

// A respondFunc answers a call made with the named key.
type respondFunc func(w http.ResponseWriter, r *http.Request, name string)

// onCall sets how calls are answered. By default they succeed.
func (pt *proxyTest) onCall(f respondFunc) {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	pt.respond = f
}

// now makes the clock tick on every reading, like a real one: otherwise calls
// and polls would all happen at the same instant.
func (pt *proxyTest) now() time.Time {
	pt.clock.advance(time.Microsecond)
	return pt.clock.now()
}

func newProxyTest(t *testing.T) *proxyTest {
	pt := &proxyTest{poolTest: newPoolTest(t), t: t, logs: new(lockedBuffer)}
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, name string) {
		io.WriteString(w, "served by "+name)
	})
	pt.venice.serve = func(w http.ResponseWriter, r *http.Request, name string) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("fake Venice could not read the body: %v", err)
		}
		pt.mu.Lock()
		pt.calls = append(pt.calls, call{name, r.Method, r.RequestURI, r.Header.Clone(), string(body)})
		respond := pt.respond
		pt.mu.Unlock()
		respond(w, r, name)
	}
	pt.restart()
	t.Cleanup(func() {
		pt.proxy.Close()
		if logs := pt.logs.String(); strings.Contains(logs, "secret") {
			t.Errorf("logs leak a secret:\n%s", logs)
		}
	})
	return pt
}

// restart replaces the proxy by one without state.
func (pt *proxyTest) restart() {
	if pt.proxy != nil {
		pt.proxy.Close()
	}
	cfg := config{token: testToken, keys: testPoolKeys("a", "b"), upstream: pt.url}
	logger := slog.New(slog.NewTextHandler(pt.logs, nil))
	pt.proxy = httptest.NewServer(newHandler(cfg, logger, pt.now))
}

func (pt *proxyTest) request(method, path, body string) *http.Request {
	pt.t.Helper()
	req, err := http.NewRequestWithContext(pt.t.Context(), method, pt.proxy.URL+path, strings.NewReader(body))
	if err != nil {
		pt.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	return req
}

// do sends a request and returns the response with its body.
func (pt *proxyTest) do(req *http.Request) (*http.Response, string) {
	pt.t.Helper()
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		pt.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		pt.t.Fatal(err)
	}
	return resp, string(body)
}

func (pt *proxyTest) check(req *http.Request, status int, body string) *http.Response {
	pt.t.Helper()
	resp, got := pt.do(req)
	if resp.StatusCode != status || !strings.Contains(got, body) {
		pt.t.Errorf("got status %d and body %q, want %d and %q", resp.StatusCode, got, status, body)
	}
	return resp
}

func (pt *proxyTest) chat(status int, body string) *http.Response {
	pt.t.Helper()
	return pt.check(pt.request("POST", chatPath, "{}"), status, body)
}

// takeCalls returns the calls since it was last called.
func (pt *proxyTest) takeCalls() []call {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	calls := pt.calls
	pt.calls = nil
	return calls
}

func (pt *proxyTest) checkCalls(names ...string) {
	pt.t.Helper()
	var got []string
	for _, c := range pt.takeCalls() {
		got = append(got, c.key)
	}
	if !slices.Equal(got, names) {
		pt.t.Errorf("Venice was called with keys %q, want %q", got, names)
	}
}

// waitFor waits for something that happens in the background.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (pt *proxyTest) waitForLog(text string) {
	pt.t.Helper()
	waitFor(pt.t, "log line with "+text, func() bool { return strings.Contains(pt.logs.String(), text) })
}

func TestProxyRoutingSequence(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			pt := newProxyTest(t)
			pt.venice.balance("a", 1, 10, 0)
			pt.venice.balance("b", 5, 0, 10)
			steps := []struct {
				want  string
				spend func() // changes balances during the call
			}{
				{"a", func() { pt.venice.balance("a", 0, 10, 0) }},
				{"b", func() { pt.venice.balance("b", -0.01, 0, 10) }},
				{"a", func() { pt.venice.balance("a", 0, -0.01, 0) }},
				{"b", func() {}},
			}
			for _, step := range steps {
				pt.onCall(func(w http.ResponseWriter, _ *http.Request, name string) {
					step.spend()
					io.WriteString(w, "served by "+name)
				})
				pt.chat(200, "served by "+step.want)
				if restart {
					pt.restart()
				}
			}
			pt.venice.balance("a", 1, 0, 0)
			pt.clock.set(midnight)
			pt.chat(200, "served by a")
			pt.checkCalls("a", "b", "a", "b", "a")
			for _, line := range []string{"key=a tier=DIEM", "key=b tier=DIEM", "key=a tier=BUNDLED_CREDITS", "key=b tier=USD"} {
				pt.waitForLog(line)
			}
		})
	}
}

func TestBackgroundRefresh(t *testing.T) {
	pt := newProxyTest(t)
	pt.chat(200, "served by a")
	waitFor(t, "a poll after the call", func() bool { return pt.venice.pollCount("a") == 2 })
	pt.venice.checkPolls(t, "b", 0)
}

func TestRetryAfter402(t *testing.T) {
	pt := newProxyTest(t)
	pt.onCall(func(w http.ResponseWriter, r *http.Request, name string) {
		if name == "a" {
			w.WriteHeader(402)
		}
		io.WriteString(w, "served by "+name)
	})
	body := strings.Repeat("0123456789", 100_000)
	pt.check(pt.request("POST", chatPath, body), 200, "served by b")
	calls := pt.takeCalls()
	if len(calls) != 2 || calls[0].key != "a" || calls[1].key != "b" {
		t.Fatalf("got %d calls, want a and b", len(calls))
	}
	for _, c := range calls {
		if c.body != body {
			t.Errorf("body for key %s differs", c.key)
		}
	}

	pt.chat(200, "served by b") // a is blocked
	pt.checkCalls("b")
	pt.clock.advance(blockFor)
	pt.chat(200, "served by b")
	pt.checkCalls("a", "b")
}

func TestAllKeysReject(t *testing.T) {
	pt := newProxyTest(t)
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, name string) {
		w.Header().Set("X-Request-Id", "id-"+name)
		w.WriteHeader(402)
		io.WriteString(w, "Venice's own 402")
	})
	resp := pt.chat(402, "Venice's own 402")
	pt.checkCalls("a", "b")
	if id := resp.Header.Get("X-Request-Id"); id != "id-b" {
		t.Errorf("X-Request-Id = %q", id)
	}
	pt.chat(402, `{"error":"no Venice key can serve this request (a: recently rejected`)
	pt.checkCalls()
}

func TestNoKeyIsTriedTwice(t *testing.T) {
	pt := newProxyTest(t)
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, name string) {
		if name == "b" {
			pt.clock.advance(blockFor) // unblocks a
		}
		w.WriteHeader(402)
		io.WriteString(w, "Venice's own 402")
	})
	pt.chat(402, "Venice's own 402")
	pt.checkCalls("a", "b")
}

// If the only other key is unknown, Venice's 402 says more than our 503.
func TestRejectedWithUnknownKey(t *testing.T) {
	pt := newProxyTest(t)
	pt.venice.reply("b", 500, "")
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
		w.WriteHeader(402)
		io.WriteString(w, "Venice's own 402")
	})
	pt.chat(402, "Venice's own 402")
	pt.checkCalls("a")
}

func TestNoKey(t *testing.T) {
	pt := newProxyTest(t)
	pt.venice.balance("a", 0, 0, 0)
	pt.venice.balance("b", 0, 0, 0)
	resp := pt.chat(402, `{"error":"no Venice key can serve this request (a: no positive balance; b: no positive balance)"}`)
	if got := resp.Header.Get("Retry-After"); got != "" {
		t.Errorf("Retry-After = %q with a 402", got)
	}
	pt.clock.advance(freshFor)
	pt.venice.reply("a", 500, "")
	pt.clock.set(midnight)
	resp = pt.chat(503, "a: balance unknown")
	if got := resp.Header.Get("Retry-After"); got != "15" {
		t.Errorf("Retry-After = %q, want 15", got)
	}
	pt.checkCalls()
}

func TestErrorsPassThroughOnce(t *testing.T) {
	for _, status := range []int{400, 401, 403, 422, 429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			pt := newProxyTest(t)
			pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
				w.Header().Set("Retry-After", "7")
				w.Header().Set("X-Venice-Balance-Diem", "1.5")
				w.WriteHeader(status)
				io.WriteString(w, "from Venice")
			})
			resp := pt.chat(status, "from Venice")
			for name, want := range map[string]string{"Retry-After": "7", "X-Venice-Balance-Diem": "1.5"} {
				if got := resp.Header.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
			pt.checkCalls("a")
		})
	}
}

func TestTransportErrorIsNotRetried(t *testing.T) {
	pt := newProxyTest(t)
	pt.chat(200, "served by a") // leaves a connection to reuse
	pt.takeCalls()
	waitFor(t, "a poll after the call", func() bool { return pt.venice.pollCount("a") == 2 })
	waitFor(t, "its result", func() bool {
		_, body := pt.do(pt.request("GET", "/status", ""))
		return strings.Contains(body, `"needs_poll":false`)
	})

	pt.onCall(func(http.ResponseWriter, *http.Request, string) {
		panic(http.ErrAbortHandler) // drops the connection
	})
	req := pt.request("POST", chatPath, "{}")
	req.Header.Set("Idempotency-Key", "1")
	req.Header.Set("X-Idempotency-Key", "1")
	pt.check(req, 502, `{"error":"request to Venice failed: `)
	pt.checkCalls("a")

	// The failed call may have been billed, so the next one polls first.
	pt.onCall(func(http.ResponseWriter, *http.Request, string) { pt.venice.checkPolls(t, "a", 3) })
	pt.chat(200, "")
	pt.checkCalls("a")
}

func TestStreaming(t *testing.T) {
	pt := newProxyTest(t)
	next := make(chan struct{})
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		<-next
		io.WriteString(w, "data: {\"error\":\"402 Insufficient balance\"}\n\n")
	})
	resp, err := http.DefaultTransport.RoundTrip(pt.request("POST", chatPath, `{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	r := bufio.NewReader(resp.Body)
	if line, err := r.ReadString('\n'); line != "data: first\n" || err != nil {
		t.Fatalf("first event = %q, %v", line, err)
	}
	pt.clock.set(midnight)
	close(next)
	rest, err := io.ReadAll(r)
	if err != nil || !strings.Contains(string(rest), "402 Insufficient balance") {
		t.Errorf("rest = %q, %v", rest, err)
	}
	pt.checkCalls("a")
}

func TestTruncatedStream(t *testing.T) {
	pt := newProxyTest(t)
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	resp, err := http.DefaultTransport.RoundTrip(pt.request("POST", chatPath, "{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err == nil {
		t.Errorf("truncated response looks complete: %q", body)
	}
	pt.checkCalls("a")
	pt.waitForLog("aborted=true")
}

func TestClientDisconnect(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(fmt.Sprintf("started=%t", started), func(t *testing.T) {
			pt := newProxyTest(t)
			called, cancelled := make(chan struct{}), make(chan struct{})
			pt.onCall(func(w http.ResponseWriter, r *http.Request, _ string) {
				if started {
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
				}
				close(called)
				<-r.Context().Done()
				close(cancelled)
			})
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				<-called
				cancel()
			}()
			resp, err := http.DefaultTransport.RoundTrip(pt.request("POST", chatPath, "{}").WithContext(ctx))
			if err == nil {
				io.ReadAll(resp.Body)
				resp.Body.Close()
			}
			select {
			case <-cancelled:
			case <-time.After(5 * time.Second):
				t.Error("the upstream call was not cancelled")
			}
			pt.checkCalls("a")
			if !started {
				pt.waitForLog("status=499")
			}
		})
	}
}

func TestLocalToken(t *testing.T) {
	pt := newProxyTest(t)
	for _, auth := range []string{"", "Bearer", "Bearer ", "Bearer wrong", "Bearer " + testToken + "x", "Basic " + testToken, testToken, "Bearer secret-a"} {
		for _, target := range []string{"POST " + chatPath, "GET /api/v1/models", "GET /status", "GET /nothing"} {
			method, path, _ := strings.Cut(target, " ")
			req := pt.request(method, path, "")
			req.Header.Set("Authorization", auth)
			pt.check(req, 401, `{"error":"missing or wrong local token`)
		}
	}
	pt.checkCalls()
	pt.venice.checkPolls(t, "a", 0)

	req := pt.request("POST", chatPath, "{}")
	req.Header.Set("Authorization", "bearer "+testToken)
	pt.check(req, 200, "served by a")
}

func TestRoutes(t *testing.T) {
	pt := newProxyTest(t)
	for _, path := range billedPaths {
		pt.check(pt.request("POST", "/api/v1/"+path+"?x=1&y=a%20b", `{"n":1}`), 200, "served by a")
		calls := pt.takeCalls()
		if len(calls) != 1 || calls[0].method != "POST" || calls[0].uri != "/api/v1/"+path+"?x=1&y=a%20b" || calls[0].body != `{"n":1}` {
			t.Errorf("%s: calls = %+v", path, calls)
		}
		pt.check(pt.request("GET", "/api/v1/"+path, ""), 405, "")
	}
	for _, path := range publicPaths {
		pt.check(pt.request("GET", "/api/v1/"+path+"?type=decision", ""), 200, "served by ")
		calls := pt.takeCalls()
		if len(calls) != 1 || calls[0].method != "GET" || calls[0].uri != "/api/v1/"+path+"?type=decision" {
			t.Errorf("%s: calls = %+v", path, calls)
		} else if auth, ok := calls[0].header["Authorization"]; ok {
			t.Errorf("%s: public route sent Authorization %q", path, auth)
		}
		pt.check(pt.request("POST", "/api/v1/"+path, ""), 405, "")
	}
	for _, target := range []string{
		"GET /", "GET /api/v1/api_keys", "GET /api/v1/api_keys/rate_limits", "GET /api/v1/billing/usage",
		"POST /api/v1/video/queue", "POST /api/v1/audio/queue", "POST /api/v1/image/upscale",
		"POST /api/v1/chat/completions/", "POST /chat/completions", "GET /api/v1/models/x",
		"GET /api/v1/models/..%2Fapi_keys",
	} {
		method, path, _ := strings.Cut(target, " ")
		pt.check(pt.request(method, path, ""), 404, "")
	}
	pt.checkCalls()
	pt.venice.checkPolls(t, "b", 0)
}

func TestImageEndpoints(t *testing.T) {
	// Binary bytes including NULs and non-UTF-8 sequences, shaped like WebP/PNG.
	webp := string([]byte{'R', 'I', 'F', 'F', 0x00, 0xff, 0xfe, 0x80, 'W', 'E', 'B', 'P', 0x00, 0x01})
	png := string([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0xff, 0x80})

	t.Run("generate binary and headers", func(t *testing.T) {
		pt := newProxyTest(t)
		wantHeaders := map[string]string{
			"Content-Type":                       "image/webp",
			"X-Venice-Is-Content-Violation":      "false",
			"X-Venice-Is-Blurred":                "true",
			"X-Venice-Model-Id":                  "fluently-xl",
			"X-Venice-Deprecated":                "true",
			"X-Venice-Deprecated-Replacement":    "z-image-turbo",
			"X-Venice-Model-Deprecation-Warning": "model deprecated",
			"Deprecation":                        "true",
			"Sunset":                             "Wed, 01 Jan 2027 00:00:00 GMT",
			"X-Inference-Request-Id":             "inf-1",
			"X-Request-Id":                       "req-1",
		}
		pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
			for k, v := range wantHeaders {
				w.Header().Set(k, v)
			}
			io.WriteString(w, webp)
		})
		req := pt.request("POST", "/api/v1/image/generate", `{"model":"fluently-xl","prompt":"fox","return_binary":true}`)
		req.Header.Set("Content-Type", "application/json")
		resp, got := pt.do(req)
		if resp.StatusCode != 200 || got != webp {
			t.Fatalf("got status %d and %d bytes, want 200 and exact WebP payload", resp.StatusCode, len(got))
		}
		for k, want := range wantHeaders {
			if got := resp.Header.Get(k); got != want {
				t.Errorf("%s = %q, want %q", k, got, want)
			}
		}
		pt.checkCalls("a")
	})

	t.Run("edit multipart failover", func(t *testing.T) {
		pt := newProxyTest(t)
		pt.onCall(func(w http.ResponseWriter, _ *http.Request, name string) {
			if name == "a" {
				w.WriteHeader(402)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			io.WriteString(w, png)
		})
		contentType := "multipart/form-data; boundary=----portunexia123"
		body := "------portunexia123\r\nContent-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\n\r\n" +
			png + "\r\n------portunexia123--\r\n"
		req := pt.request("POST", "/api/v1/image/edit", body)
		req.Header.Set("Content-Type", contentType)
		resp, got := pt.do(req)
		if resp.StatusCode != 200 || got != png || resp.Header.Get("Content-Type") != "image/png" {
			t.Fatalf("got status %d, type %q, %d bytes", resp.StatusCode, resp.Header.Get("Content-Type"), len(got))
		}
		calls := pt.takeCalls()
		if len(calls) != 2 || calls[0].key != "a" || calls[1].key != "b" {
			t.Fatalf("got %d calls, want a then b", len(calls))
		}
		for _, c := range calls {
			if c.header.Get("Content-Type") != contentType || c.body != body {
				t.Errorf("key %s: Content-Type = %q, body match = %t", c.key, c.header.Get("Content-Type"), c.body == body)
			}
		}
	})

	t.Run("multi-edit 422 not retried", func(t *testing.T) {
		pt := newProxyTest(t)
		errBody := `{"error":"content violation","credits_refunded":false,"retryable":true}`
		pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(422)
			io.WriteString(w, errBody)
		})
		req := pt.request("POST", "/api/v1/image/multi-edit", `{"modelId":"qwen-edit","prompt":"edit","images":["data:image/png;base64,AA=="]}`)
		req.Header.Set("Content-Type", "application/json")
		resp, got := pt.do(req)
		if resp.StatusCode != 422 || got != errBody {
			t.Fatalf("got status %d and body %q, want 422 and %q", resp.StatusCode, got, errBody)
		}
		pt.checkCalls("a")
	})
}

func TestRequestHeaders(t *testing.T) {
	pt := newProxyTest(t)
	for _, target := range []string{"POST " + chatPath, "GET /api/v1/models"} {
		method, path, _ := strings.Cut(target, " ")
		want := map[string]string{
			"Accept": "text/event-stream", "Accept-Encoding": "br", "Content-Type": "application/json",
			"User-Agent": "test", "X-Venice-Custom": "1",
		}
		req := pt.request(method, path, "{}")
		for name, value := range want {
			req.Header.Set(name, value)
		}
		for _, name := range []string{
			"Cookie", "Idempotency-Key", "X-Idempotency-Key", "X-Api-Key", "Sign-In-With-X", "X-Payment", "Payment-Signature",
			"Origin", "Referer", "X-Forwarded-For", "Forwarded", "X-Request-Id", "X-Venice", "Te", "Trailer",
		} {
			req.Header.Set(name, "dropped")
		}
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		pt.check(req, 200, "served by")

		got := pt.takeCalls()[0].header
		if method == "POST" {
			want["Authorization"] = "Bearer secret-a"
		}
		for name, value := range want {
			if got.Get(name) != value {
				t.Errorf("%s: %s = %q, want %q", target, name, got.Get(name), value)
			}
			got.Del(name)
		}
		got.Del("Content-Length")
		if len(got) > 0 {
			t.Errorf("%s: unexpected headers %v", target, got)
		}
	}
}

func TestCompressionIsLeftToTheClient(t *testing.T) {
	pt := newProxyTest(t)
	transport := &http.Transport{DisableCompression: true}
	defer transport.CloseIdleConnections()
	req := pt.request("POST", chatPath, "{}")
	req.Header.Set("User-Agent", "")
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	header := pt.takeCalls()[0].header
	for _, name := range []string{"Accept-Encoding", "User-Agent"} {
		if got, ok := header[name]; ok {
			t.Errorf("the proxy added %s %q", name, got)
		}
	}
}

func TestChunkedRequest(t *testing.T) {
	pt := newProxyTest(t)
	req := pt.request("POST", chatPath, `{"n":1}`)
	req.ContentLength = -1
	pt.check(req, 200, "served by a")
	c := pt.takeCalls()[0]
	if got := c.header.Get("Content-Length"); got != "7" || c.body != `{"n":1}` {
		t.Errorf("Content-Length = %q, body = %q", got, c.body)
	}
}

func TestBodyLimit(t *testing.T) {
	pt := newProxyTest(t)
	body := strings.Repeat("x", maxBody+1)
	pt.check(pt.request("POST", chatPath, body[:maxBody]), 200, "served by a")
	if calls := pt.takeCalls(); len(calls) != 1 || len(calls[0].body) != maxBody {
		t.Error("a body at the limit did not arrive whole")
	}

	// Call the handler directly: over a connection, the client can fail to
	// read the 413 while it is still sending.
	for _, length := range []int64{int64(len(body)), -1} {
		req := httptest.NewRequest("POST", chatPath, strings.NewReader(body))
		req.ContentLength = length
		req.Header.Set("Authorization", "Bearer "+testToken)
		rec := httptest.NewRecorder()
		pt.proxy.Config.Handler.ServeHTTP(rec, req)
		if rec.Code != 413 || !strings.Contains(rec.Body.String(), "35 MB") {
			t.Errorf("length %d: got status %d and body %q", length, rec.Code, rec.Body)
		}
	}
	pt.checkCalls()
}

func TestStatus(t *testing.T) {
	pt := newProxyTest(t)
	status := func() poolStatus {
		t.Helper()
		resp, body := pt.do(pt.request("GET", "/status", ""))
		if resp.StatusCode != 200 || strings.Contains(body, "secret") {
			t.Errorf("status %d, body %s", resp.StatusCode, body)
		}
		var s poolStatus
		if err := json.Unmarshal([]byte(body), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	// isAbout ignores the ticks of the clock.
	isAbout := func(got time.Time, fromNow time.Duration) bool {
		return got.Sub(pt.clock.now().Add(fromNow)).Abs() < time.Second
	}

	s := status()
	if s.Winner == nil || *s.Winner != (winnerStatus{"a", true}) || s.Keys[0].Tier != nil || s.Keys[0].Fresh {
		t.Errorf("before any poll: %+v", s)
	}
	pt.venice.checkPolls(t, "a", 0)

	pt.venice.balance("a", 0, 0, 0)
	pt.venice.balance("b", 0, 2.5, 7)
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) { w.WriteHeader(402) })
	pt.chat(402, "")
	s = status()
	if s.Winner != nil || !strings.Contains(s.Error, "a: no positive balance; b: recently rejected") {
		t.Errorf("when no key can serve: %+v", s)
	}
	a, b := s.Keys[0], s.Keys[1]
	if *a.Tier != "none" || a.Reason != "no positive balance" || !a.Fresh || !isAbout(a.AsOf, 0) {
		t.Errorf("a = %+v", a)
	}
	if *b.Tier != "BUNDLED_CREDITS" || b.Balances["BUNDLED_CREDITS"] != 2.5 || b.Balances["USD"] != 7 ||
		!isAbout(b.BlockedUntil, blockFor) {
		t.Errorf("b = %+v", b)
	}

	pt.venice.reply("a", 500, "")
	pt.clock.advance(freshFor)
	pt.onCall(func(http.ResponseWriter, *http.Request, string) {})
	pt.chat(200, "")
	if a := status().Keys[0]; a.Fresh || a.PollError != "balance check returned status 500" ||
		!isAbout(a.RetryPollAt, pollRetryDelay) || !a.BlockedUntil.IsZero() {
		t.Errorf("after a failed poll: a = %+v", a)
	}
}

func TestLog(t *testing.T) {
	pt := newProxyTest(t)
	pt.onCall(func(w http.ResponseWriter, _ *http.Request, _ string) {
		w.Header().Set("X-Request-Id", "id-1")
		w.Header().Set("X-Inference-Request-Id", "id-2")
		w.Header().Set("CF-RAY", "id-3")
		w.WriteHeader(429)
	})
	pt.check(pt.request("POST", chatPath+"?q=secret", "secret"), 429, "")
	pt.waitForLog("x-request-id=id-1 x-inference-request-id=id-2 cf-ray=id-3")
	pt.waitForLog(`route="POST /api/v1/chat/completions" status=429 duration=`)
	pt.waitForLog("key=a tier=DIEM")
	pt.check(pt.request("GET", "/secret", ""), 404, "")
	pt.waitForLog(`route="" status=404`)
	if n := strings.Count(pt.logs.String(), "\n"); n != 2 {
		t.Errorf("got %d log lines, want 2:\n%s", n, pt.logs)
	}
}
