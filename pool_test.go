package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// fakeClock is a manually advanced clock.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// midnight is the first one after the time at which tests start.
var midnight = time.Date(2030, 1, 2, 0, 0, 0, 0, time.UTC)

// fakeVenice serves /api_keys/rate_limits for made-up keys. It passes other
// requests to serve.
type fakeVenice struct {
	serve func(w http.ResponseWriter, r *http.Request, name string)

	mu      sync.Mutex
	replies map[string]fakeReply // by secret
	polls   map[string]int       // by secret
}

type fakeReply struct {
	status int
	body   string
}

func (f *fakeVenice) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	secret := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if f.serve != nil && r.URL.Path != "/api/v1/api_keys/rate_limits" {
		f.serve(w, r, strings.TrimPrefix(secret, "secret-"))
		return
	}
	f.mu.Lock()
	f.polls[secret]++
	reply, ok := f.replies[secret]
	f.mu.Unlock()
	if r.Method != "GET" || r.URL.Path != "/api/v1/api_keys/rate_limits" || !ok {
		http.Error(w, "unexpected request", http.StatusTeapot)
		return
	}
	if reply.status == http.StatusFound {
		w.Header().Set("Location", r.URL.Path)
	}
	w.WriteHeader(reply.status)
	io.WriteString(w, reply.body)
}

func balanceBody(permitted bool, diem, bundled, usd float64) string {
	return fmt.Sprintf(`{"data":{"accessPermitted":%t,"balances":{"DIEM":%g,"BUNDLED_CREDITS":%g,"USD":%g},"rateLimits":[]}}`,
		permitted, diem, bundled, usd)
}

func (f *fakeVenice) reply(name string, status int, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replies["secret-"+name] = fakeReply{status, body}
}

func (f *fakeVenice) balance(name string, diem, bundled, usd float64) {
	f.reply(name, 200, balanceBody(true, diem, bundled, usd))
}

func (f *fakeVenice) pollCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.polls["secret-"+name]
}

func (f *fakeVenice) checkPolls(t *testing.T, name string, want int) {
	t.Helper()
	if got := f.pollCount(name); got != want {
		t.Errorf("key %s was polled %d times, want %d", name, got, want)
	}
}

type poolTest struct {
	*pool
	venice *fakeVenice
	clock  *fakeClock
	url    *url.URL
}

// newPoolTest makes a pool of keys a and b at noon, with a fake Venice where
// both have DIEM.
func newPoolTest(t *testing.T) *poolTest {
	t.Helper()
	pt := &poolTest{
		venice: &fakeVenice{replies: map[string]fakeReply{}, polls: map[string]int{}},
		clock:  &fakeClock{t: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)},
	}
	pt.venice.balance("a", 1, 0, 0)
	pt.venice.balance("b", 1, 0, 0)
	server := httptest.NewServer(pt.venice)
	t.Cleanup(server.Close)
	var err error
	if pt.url, err = url.Parse(server.URL + "/api/v1"); err != nil {
		t.Fatal(err)
	}
	pt.restart()
	return pt
}

func (pt *poolTest) restart() {
	pt.pool = newPool(testPoolKeys("a", "b"), pt.url, http.DefaultTransport, pt.clock.now)
}

func testPoolKeys(names ...string) []keyConfig {
	var keys []keyConfig
	for _, name := range names {
		keys = append(keys, keyConfig{name: name, secret: "secret-" + name})
	}
	return keys
}

// checkPick makes a choice for a request arriving now.
func (pt *poolTest) checkPick(t *testing.T, want string) {
	t.Helper()
	c, err := pt.pick(t.Context(), nil, pt.clock.now())
	if err != nil {
		t.Errorf("got error %v, want key %s", err, want)
	} else if got := pt.keys[c.index].name; got != want {
		t.Errorf("got key %s, want %s", got, want)
	}
}

func (pt *poolTest) checkNoKey(t *testing.T, status int, reasons ...string) {
	t.Helper()
	c, err := pt.pick(t.Context(), nil, pt.clock.now())
	var noKey *noKeyError
	if !errors.As(err, &noKey) {
		t.Fatalf("got key %d and error %v, want a noKeyError", c.index, err)
	}
	if noKey.status != status {
		t.Errorf("status = %d, want %d", noKey.status, status)
	}
	for _, reason := range reasons {
		if !strings.Contains(noKey.message, reason) {
			t.Errorf("message %q does not contain %q", noKey.message, reason)
		}
	}
	if strings.Contains(noKey.message, "secret") {
		t.Errorf("message %q leaks a secret", noKey.message)
	}
}

// spend finishes an inference call with key i.
func (pt *poolTest) spend(i int) {
	pt.clock.advance(time.Second)
	pt.markUsed(i)
	pt.clock.advance(time.Second)
}

func TestRoutingSequence(t *testing.T) {
	pt := newPoolTest(t)
	check := func(want string) {
		t.Helper()
		pt.checkPick(t, want)
		pt.restart()
		pt.checkPick(t, want)
	}

	pt.venice.balance("a", 1, 10, 0)
	pt.venice.balance("b", 5, 0, 10)
	check("a")

	pt.spend(0)
	pt.venice.balance("a", -0.01, 10, 0)
	check("b")

	pt.spend(1)
	pt.venice.balance("b", 0, 0, 10)
	check("a")

	pt.spend(0)
	pt.venice.balance("a", 0, -0.01, 0)
	check("b")

	pt.clock.set(midnight)
	pt.venice.balance("a", 1, 0, 0)
	check("a")
}

func TestSmallDIEMRemainder(t *testing.T) {
	pt := newPoolTest(t)
	pt.venice.balance("a", 0, 100, 100)
	pt.venice.balance("b", 0.01, 0, 0)
	pt.checkPick(t, "b")
}

func TestPollsOnlyWhenNeeded(t *testing.T) {
	pt := newPoolTest(t)
	pt.checkPick(t, "a")
	pt.clock.advance(freshFor - 1)
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 1)

	pt.clock.advance(1) // too old
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 2)

	pt.spend(0)
	pt.checkPick(t, "a")
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 3)

	pt.venice.checkPolls(t, "b", 0)
}

func TestMidnightMakesPollStale(t *testing.T) {
	pt := newPoolTest(t)
	pt.clock.set(midnight.Add(-time.Second))
	pt.venice.balance("a", 0, 0, 0)
	pt.checkPick(t, "b")
	pt.clock.advance(time.Second)
	pt.venice.balance("a", 1, 0, 0)
	pt.checkPick(t, "a")
}

func TestClockSetBack(t *testing.T) {
	pt := newPoolTest(t)
	pt.checkPick(t, "a")
	pt.clock.advance(-time.Hour)
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 2)
}

func TestFailedPollAfterClockSetBack(t *testing.T) {
	pt := newPoolTest(t)
	pt.checkPick(t, "a")
	pt.clock.advance(-time.Hour)
	pt.venice.reply("a", 500, "")
	pt.venice.balance("b", 0, 0, 5)
	// Even on the same UTC date, a future poll cannot be a fallback.
	pt.checkNoKey(t, 503, "a: balance unknown", "b: has USD")
}

func TestOnePollPerRequest(t *testing.T) {
	pt := newPoolTest(t)
	arrived := pt.clock.now()
	pt.checkPick(t, "a")
	pt.spend(0)
	// The poll started after this request arrived, so it still counts.
	if c, err := pt.pick(t.Context(), nil, arrived); c.index != 0 || err != nil {
		t.Errorf("pick = %d, %v", c.index, err)
	}
	pt.venice.checkPolls(t, "a", 1)
}

func TestFailedPolls(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		reason string
	}{
		{"server error", 500, balanceBody(true, 1, 1, 1), "status 500"},
		{"rate limited", 429, "{}", "status 429"},
		{"redirect", 302, "", "status 302"},
		{"malformed", 200, `{"data":`, "malformed JSON"},
		{"not JSON", 200, "<html>", "malformed JSON"},
		{"wrong type", 200, `{"data":{"accessPermitted":"yes"}}`, "malformed JSON"},
		{"no accessPermitted", 200, `{"data":{"balances":{"DIEM":1,"BUNDLED_CREDITS":0,"USD":0}}}`, "omitted accessPermitted"},
		{"no DIEM", 200, `{"data":{"accessPermitted":true,"balances":{"BUNDLED_CREDITS":0,"USD":1}}}`, "omitted a balance"},
		{"null bundled", 200, `{"data":{"accessPermitted":true,"balances":{"DIEM":1,"BUNDLED_CREDITS":null,"USD":0}}}`, "omitted a balance"},
		{"no balances", 200, `{"data":{"accessPermitted":true}}`, "omitted a balance"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt := newPoolTest(t)
			pt.venice.reply("a", tt.status, tt.body)
			pt.checkPick(t, "b") // known DIEM still serves

			pt.venice.balance("b", 0, 5, 0)
			pt.spend(1)
			pt.checkNoKey(t, 503, "a: balance unknown: ", tt.reason, "b: has BUNDLED_CREDITS")
			pt.venice.checkPolls(t, "a", 1)

			pt.clock.advance(pollRetryDelay)
			pt.venice.balance("a", 0, 0, 0)
			pt.checkPick(t, "b")
			pt.venice.checkPolls(t, "a", 2)
		})
	}
}

func TestFailedPollKeepsSameDayTier(t *testing.T) {
	pt := newPoolTest(t)
	pt.venice.balance("b", 0, 0, 5)
	pt.checkPick(t, "a")
	pt.venice.reply("a", 500, "")
	pt.spend(0)
	pt.checkPick(t, "a")
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 2)
	pt.venice.checkPolls(t, "b", 0)

	// Yesterday's DIEM says nothing about today.
	pt.clock.set(midnight)
	pt.checkNoKey(t, 503, "a: balance unknown", "b: has USD")
	pt.venice.balance("b", 1, 0, 0)
	pt.spend(1)
	pt.checkPick(t, "b")
}

func TestNoKeyCanPay(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		reason string
	}{
		{"zero", 200, balanceBody(true, 0, 0, 0), "no positive balance"},
		{"negative", 200, balanceBody(true, -1, -1, -1), "no positive balance"},
		{"not permitted", 200, balanceBody(false, 1, 1, 1), "not permitted"},
		{"not permitted, no balances", 200, `{"data":{"accessPermitted":false}}`, "not permitted"},
		{"unauthorized", 401, "", "status 401"},
		{"forbidden", 403, "", "status 403"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pt := newPoolTest(t)
			pt.venice.reply("a", tt.status, tt.body)
			pt.venice.reply("b", 200, balanceBody(false, 0, 0, 0))
			pt.checkNoKey(t, 402, "a: ", tt.reason, "b: access not permitted")

			// A top-up is noticed within a minute.
			pt.venice.balance("a", 0, 0, 5)
			pt.clock.advance(freshFor)
			pt.checkPick(t, "a")
		})
	}
}

func TestBlock(t *testing.T) {
	pt := newPoolTest(t)
	pt.venice.balance("b", 0, 0, 5)
	pt.checkPick(t, "a")
	pt.block(0)
	pt.checkPick(t, "b")
	pt.block(1)
	pt.checkNoKey(t, 402, "a: recently rejected", "b: recently rejected")
	pt.clock.advance(blockFor)
	pt.checkPick(t, "a")
}

func TestBlockEndsAtMidnight(t *testing.T) {
	pt := newPoolTest(t)
	pt.venice.balance("b", 0, 0, 5)
	pt.clock.set(midnight.Add(-10 * time.Second))
	pt.checkPick(t, "a")
	pt.block(0)
	pt.clock.set(midnight.Add(-1))
	pt.checkPick(t, "b")
	pt.clock.set(midnight)
	pt.checkPick(t, "a")
	pt.venice.checkPolls(t, "a", 2) // yesterday's balance was not reused
}

func TestWallClock(t *testing.T) {
	now := wallClock()
	if now != now.Round(0) { // == also compares the monotonic reading
		t.Errorf("%v has a monotonic reading", now)
	}
	if now.Location() != time.UTC {
		t.Errorf("location = %v, want UTC", now.Location())
	}
}

// The tests below run in a synctest bubble, where time is simulated and
// synctest.Wait returns once every goroutine is blocked. That rules out real
// connections, so they use a fake transport.

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newBubblePool(rt roundTripFunc, names ...string) *pool {
	if len(names) == 0 {
		names = []string{"a", "b"}
	}
	return newPool(testPoolKeys(names...), &url.URL{Scheme: "https", Host: "venice.test"}, rt, wallClock)
}

func permitted(diem float64) (*http.Response, error) {
	return response(200, balanceBody(true, diem, 0, 0))
}

func response(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

// keyName returns the name of the key that a request was sent with.
func keyName(r *http.Request) string {
	return strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer secret-")
}

func hang(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestPollTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		polls := 0
		p := newBubblePool(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.Header.Get("Authorization"), "-a") {
				polls++
				return hang(r)
			}
			return permitted(1)
		})
		start := time.Now()
		for range 2 { // the second request doesn't wait for a again
			if c, err := p.pick(t.Context(), nil, wallClock()); c.index != 1 || err != nil {
				t.Errorf("pick = %d, %v, want 1", c.index, err)
			}
		}
		if d := time.Since(start); d != pollTimeout {
			t.Errorf("took %v, want %v", d, pollTimeout)
		}
		if polls != 1 {
			t.Errorf("a was polled %d times, want 1", polls)
		}
	})
}

func TestParallelRequestsSharePoll(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail=%t", fail), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				polls := map[string]int{}
				p := newBubblePool(func(r *http.Request) (*http.Response, error) {
					mu.Lock()
					polls[r.Header.Get("Authorization")]++
					mu.Unlock()
					time.Sleep(time.Second)
					if fail && strings.HasSuffix(r.Header.Get("Authorization"), "-a") {
						return nil, errors.New("unreachable")
					}
					return permitted(1)
				})
				want, wantPolls := 0, 1
				if fail {
					want, wantPolls = 1, 2
				}
				var wg sync.WaitGroup
				for range 20 {
					time.Sleep(time.Millisecond) // distinct arrival times
					wg.Go(func() {
						if c, err := p.pick(t.Context(), nil, wallClock()); c.index != want || err != nil {
							t.Errorf("pick = %d, %v, want %d", c.index, err, want)
						}
					})
				}
				wg.Wait()
				if len(polls) != wantPolls {
					t.Errorf("polled %d keys, want %d", len(polls), wantPolls)
				}
				for _, n := range polls {
					if n != 1 {
						t.Errorf("a key was polled %d times, want 1", n)
					}
				}
			})
		})
	}
}

func TestCallFinishingDuringPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		polls := 0
		p := newBubblePool(func(*http.Request) (*http.Response, error) {
			polls++
			time.Sleep(2 * time.Second)
			return permitted(1)
		})
		pick := func() {
			if c, err := p.pick(t.Context(), nil, wallClock()); c.index != 0 || err != nil {
				t.Errorf("pick = %d, %v, want 0", c.index, err)
			}
		}
		go func() {
			time.Sleep(time.Second)
			p.markUsed(0)
		}()
		pick()
		if polls != 1 {
			t.Errorf("polled %d times for the first request, want 1", polls)
		}
		pick()
		if polls != 2 {
			t.Errorf("polled %d times after the second request, want 2", polls)
		}
	})
}

func TestCancelledRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		polls := 0
		p := newBubblePool(func(r *http.Request) (*http.Response, error) {
			if polls++; polls == 1 {
				return hang(r)
			}
			return permitted(1)
		})
		pick := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() {
				_, err := p.pick(ctx, nil, wallClock())
				done <- err
			}()
			synctest.Wait()
			return done
		}
		pollerCtx, cancelPoller := context.WithCancel(t.Context())
		waiterCtx, cancelWaiter := context.WithCancel(t.Context())
		poller := pick(pollerCtx)
		waiter := pick(waiterCtx)
		other := pick(t.Context())
		if polls != 1 {
			t.Fatalf("polled %d times while requests wait, want 1", polls)
		}

		cancelWaiter()
		if err := <-waiter; err != context.Canceled {
			t.Errorf("cancelled waiter got %v", err)
		}
		// The remaining request polls at once: cancelling is not a failed poll.
		cancelPoller()
		if err := <-poller; err != context.Canceled {
			t.Errorf("cancelled poller got %v", err)
		}
		if err := <-other; err != nil {
			t.Errorf("other request got %v", err)
		}
		if polls != 2 {
			t.Errorf("polled %d times, want 2", polls)
		}
		if p.keys[0].asOf.IsZero() || !p.keys[1].asOf.IsZero() {
			t.Error("the remaining request did not poll key a again")
		}
	})
}

// Polling enough unresponsive keys takes longer than the wait after a failed
// poll. They must still not be polled again for the same request.
func TestManyUnresponsiveKeys(t *testing.T) {
	for _, tt := range []struct{ name, healthy string }{{"one healthy", "e"}, {"none healthy", ""}} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				polls := ""
				p := newBubblePool(func(r *http.Request) (*http.Response, error) {
					polls += keyName(r)
					if keyName(r) == tt.healthy {
						return permitted(1)
					}
					return hang(r)
				}, "a", "b", "c", "d", "e")
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				c, err := p.pick(ctx, nil, wallClock())
				if tt.healthy != "" {
					if err != nil || p.keys[c.index].name != tt.healthy {
						t.Errorf("pick = %d, %v, want key %s", c.index, err, tt.healthy)
					}
				} else if noKey, ok := errors.AsType[*noKeyError](err); !ok || noKey.status != 503 {
					t.Errorf("pick = %d, %v, want a 503", c.index, err)
				}
				if polls != "abcde" {
					t.Errorf("polled keys %q, want each once", polls)
				}

				// The limit is per request.
				time.Sleep(pollRetryDelay)
				polls = ""
				p.pick(ctx, nil, wallClock())
				if !strings.HasPrefix(polls, "a") {
					t.Errorf("the next request polled keys %q, want a first", polls)
				}
			})
		})
	}
}

// A request that is still choosing at midnight must not rely on yesterday's
// balances, even though it polled them itself.
func TestChoosingAcrossMidnight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(24*time.Hour - time.Second) // the bubble starts at midnight
		today := wallClock().Day()
		polls := ""
		p := newBubblePool(func(r *http.Request) (*http.Response, error) {
			polls += keyName(r)
			if keyName(r) == "b" {
				time.Sleep(2 * time.Second)
				return response(200, balanceBody(true, 0, 0, 5))
			}
			if wallClock().Day() == today {
				return permitted(0)
			}
			return permitted(1)
		})
		if c, err := p.pick(t.Context(), nil, wallClock()); c.index != 0 || err != nil {
			t.Errorf("pick = %d, %v, want 0", c.index, err)
		}
		if polls != "aba" {
			t.Errorf("polled keys %q, want aba", polls)
		}
	})
}

// A 402 can take so long that the block on an earlier key expires. That key
// must not be tried again, nor keep others from being tried.
func TestBlockExpiresDuringFailover(t *testing.T) {
	for _, lastStatus := range []int{200, 402} {
		t.Run(fmt.Sprint(lastStatus), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := ""
				p := newBubblePool(func(r *http.Request) (*http.Response, error) {
					if r.Method == "GET" {
						return permitted(1)
					}
					name := keyName(r)
					calls += name
					switch name {
					case "b":
						time.Sleep(blockFor + time.Second)
					case "c":
						return response(lastStatus, name)
					}
					return response(402, name)
				}, "a", "b", "c")
				req, err := http.NewRequestWithContext(t.Context(), "POST", "https://venice.test", nil)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := p.RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != lastStatus || string(body) != "c" {
					t.Errorf("got status %d from key %s, want %d from c", resp.StatusCode, body, lastStatus)
				}
				if calls != "abc" {
					t.Errorf("called keys %q, want each once", calls)
				}
			})
		})
	}
}
