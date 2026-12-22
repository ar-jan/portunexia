package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	freshFor       = 60 * time.Second // how long a poll result stays fresh
	blockFor       = 60 * time.Second // how long a key is skipped after a 402, at most
	pollRetryDelay = 15 * time.Second // how long to wait after a failed poll
	pollTimeout    = 5 * time.Second
	maxPollBody    = 4 << 20
)

// A tier is the kind of credit Venice would charge. Lower tiers are used first.
type tier int

const (
	tierDIEM tier = iota
	tierBundled
	tierUSD
	tierNone // cannot pay
)

func (t tier) String() string {
	switch t {
	case tierDIEM:
		return "DIEM"
	case tierBundled:
		return "BUNDLED_CREDITS"
	case tierUSD:
		return "USD"
	}
	return "none"
}

type balances struct {
	diem, bundled, usd float64
}

// tier returns the first tier with a positive balance, however small.
func (b balances) tier() tier {
	switch {
	case b.diem > 0:
		return tierDIEM
	case b.bundled > 0:
		return tierBundled
	case b.usd > 0:
		return tierUSD
	}
	return tierNone
}

// A pollResult is what a successful poll says about a key.
type pollResult struct {
	tier     tier
	balances *balances // nil if not reported
	reason   string    // why tier is tierNone
}

// A key is one upstream key and its state. Except for name, secret and slot,
// its fields are protected by pool.mu.
type key struct {
	name   string
	secret string
	slot   chan struct{} // held while polling

	last         pollResult // from the last successful poll
	asOf         time.Time  // when that poll started; zero if there was none
	usedAt       time.Time  // when the last inference call finished
	blockedUntil time.Time

	// Set by a failed poll, cleared by a successful one.
	failedAt    time.Time // when the failed poll started
	retryPollAt time.Time
	pollErr     string
}

// A standing says how a key takes part in ranking.
type standing int

const (
	standingKnown   standing = iota // ranked by its last poll
	standingStale                   // ranked as DIEM, but must be polled before use
	standingUnknown                 // not usable, and might hold DIEM
	standingBlocked                 // not usable, recently rejected with a 402
)

// currentEpoch excludes both expired polls and polls dated in the future
// after the clock was set back.
func (k *key) currentEpoch(now time.Time) bool {
	return !k.asOf.After(now) && now.Before(nextEpoch(k.asOf))
}

// fresh reports whether the last poll can be relied on at time now, for a
// request that arrived at the given time.
func (k *key) fresh(arrived, now time.Time) bool {
	if !k.currentEpoch(now) {
		return false
	}
	if !k.asOf.Before(arrived) {
		return true
	}
	return k.asOf.After(k.usedAt) && now.Sub(k.asOf) < freshFor
}

func (k *key) needsPoll(arrived, now time.Time) bool {
	if k.fresh(arrived, now) || now.Before(k.retryPollAt) {
		return false
	}
	// Don't repeat a poll that failed since the request arrived. Otherwise
	// several unresponsive keys could take turns and never let it finish.
	failedForRequest := !k.failedAt.Before(arrived) && !k.failedAt.After(now)
	return !failedForRequest
}

func (k *key) standing(arrived, now time.Time) standing {
	switch {
	case now.Before(k.blockedUntil):
		return standingBlocked
	case k.needsPoll(arrived, now):
		return standingStale
	case k.currentEpoch(now):
		return standingKnown
	}
	return standingUnknown
}

// A choice is the outcome of ranking the keys.
type choice struct {
	index   int  // of the winning key, or -1 if no key can serve
	tier    tier // that the winner is ranked at
	poll    bool // the winner must be polled and the keys ranked again
	unknown bool // at least one key is in standingUnknown
}

// choose ranks keys by tier, then position, leaving out those the request has
// already tried. It depends only on its arguments.
func choose(keys []key, tried map[int]bool, arrived, now time.Time) choice {
	c := choice{index: -1}
	best := tierNone
	for i := range keys {
		if tried[i] {
			continue
		}
		t := keys[i].last.tier
		s := keys[i].standing(arrived, now)
		switch s {
		case standingBlocked:
			continue
		case standingUnknown:
			c.unknown = true
			continue
		case standingStale:
			t = tierDIEM
		}
		if t < best {
			best = t
			c.index, c.tier, c.poll = i, t, s == standingStale
		}
	}
	// An unknown key might hold DIEM, so don't spend a lower tier.
	if c.unknown && best != tierDIEM {
		c.index = -1
	}
	return c
}

// A noKeyError means that no key can serve a request.
type noKeyError struct {
	status  int // 402 if every key is known to be unable to pay, otherwise 503
	message string
}

func (e *noKeyError) Error() string { return e.message }

func newNoKeyError(keys []key, unknown bool, arrived, now time.Time) *noKeyError {
	e := &noKeyError{status: http.StatusPaymentRequired}
	if unknown {
		e.status = http.StatusServiceUnavailable
	}
	reasons := make([]string, len(keys))
	for i := range keys {
		k := &keys[i]
		var reason string
		switch k.standing(arrived, now) {
		case standingBlocked:
			reason = "recently rejected with status 402"
		case standingUnknown:
			reason = "balance unknown: " + k.pollErr
		default:
			reason = k.last.reason
			if k.last.tier != tierNone {
				reason = fmt.Sprintf("has %v, not used while another key may have DIEM", k.last.tier)
			}
		}
		reasons[i] = k.name + ": " + reason
	}
	e.message = "no Venice key can serve this request (" + strings.Join(reasons, "; ") + ")"
	return e
}

// A pool chooses which key serves each request.
type pool struct {
	pollURL   string
	transport http.RoundTripper
	now       func() time.Time

	mu   sync.Mutex // never held across I/O
	keys []key      // in order of preference
}

func newPool(keys []keyConfig, upstream *url.URL, transport http.RoundTripper, now func() time.Time) *pool {
	p := &pool{
		pollURL:   upstream.JoinPath("api_keys/rate_limits").String(),
		transport: transport,
		now:       now,
	}
	for _, k := range keys {
		p.keys = append(p.keys, key{
			name:   k.name,
			secret: k.secret,
			slot:   make(chan struct{}, 1),
			last:   pollResult{tier: tierNone},
		})
	}
	return p
}

// pick returns the key to use for a request that arrived at the given time,
// polling keys only if they could change the answer. It leaves out keys that
// the request has already tried. The error is a *noKeyError or, if ctx is done,
// ctx.Err().
func (p *pool) pick(ctx context.Context, tried map[int]bool, arrived time.Time) (choice, error) {
	for {
		c, err := p.rank(tried, arrived)
		if err != nil {
			return choice{}, err
		}
		if !c.poll {
			return c, nil
		}
		if err := p.refresh(ctx, c.index, arrived); err != nil {
			return choice{}, err
		}
	}
}

func (p *pool) rank(tried map[int]bool, arrived time.Time) (choice, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	c := choose(p.keys, tried, arrived, now)
	if c.index < 0 {
		return c, newNoKeyError(p.keys, c.unknown, arrived, now)
	}
	return c, nil
}

// markUsed records that an inference call with key i has finished, so earlier
// polls no longer reflect its balance.
func (p *pool) markUsed(i int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys[i].usedAt = p.now()
}

// block excludes key i for a while after Venice rejected it with a 402. The
// block ends at midnight UTC at the latest, when DIEM replenishes.
func (p *pool) block(i int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	until := now.Add(blockFor)
	if reset := nextEpoch(now); reset.Before(until) {
		until = reset
	}
	p.keys[i].blockedUntil = until
}

// refresh polls key i unless it is fresh or its last poll just failed. Callers
// that wait for another caller's poll share its result. A failed poll is
// recorded, not returned; the only possible error is ctx.Err().
func (p *pool) refresh(ctx context.Context, i int, arrived time.Time) error {
	k := &p.keys[i]
	select {
	case k.slot <- struct{}{}:
		defer func() { <-k.slot }()
	case <-ctx.Done():
		return ctx.Err()
	}

	p.mu.Lock()
	started := p.now()
	needed := k.needsPoll(arrived, started)
	p.mu.Unlock()
	if !needed {
		return nil
	}

	result, err := p.poll(ctx, k.secret)
	if err != nil && ctx.Err() != nil {
		return ctx.Err() // says nothing about the key
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		k.failedAt = started
		k.retryPollAt = p.now().Add(pollRetryDelay)
		k.pollErr = err.Error()
		return nil
	}
	k.last, k.asOf = result, started
	k.failedAt, k.retryPollAt, k.pollErr = time.Time{}, time.Time{}, ""
	return nil
}

// poll asks Venice what a key can pay with. It returns an error if the answer
// is missing or incomplete.
func (p *pool) poll(ctx context.Context, secret string) (pollResult, error) {
	ctx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.pollURL, nil)
	if err != nil {
		return pollResult{}, err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Accept", "application/json")
	resp, err := p.transport.RoundTrip(req)
	if err != nil {
		return pollResult{}, err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return pollResult{
			tier:   tierNone,
			reason: fmt.Sprintf("balance check rejected with status %d", resp.StatusCode),
		}, nil
	default:
		return pollResult{}, fmt.Errorf("balance check returned status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPollBody))
	if err != nil {
		return pollResult{}, err
	}
	return parsePoll(body)
}

func parsePoll(body []byte) (pollResult, error) {
	// Pointers tell a missing or null value from zero.
	var r struct {
		Data struct {
			AccessPermitted *bool `json:"accessPermitted"`
			Balances        struct {
				DIEM    *float64 `json:"DIEM"`
				Bundled *float64 `json:"BUNDLED_CREDITS"`
				USD     *float64 `json:"USD"`
			} `json:"balances"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return pollResult{}, fmt.Errorf("balance check returned malformed JSON: %w", err)
	}
	if r.Data.AccessPermitted == nil {
		return pollResult{}, errors.New("balance check omitted accessPermitted")
	}
	var reported *balances
	if b := r.Data.Balances; b.DIEM != nil && b.Bundled != nil && b.USD != nil {
		reported = &balances{diem: *b.DIEM, bundled: *b.Bundled, usd: *b.USD}
	}
	// A refusal is conclusive even without balances.
	if !*r.Data.AccessPermitted {
		return pollResult{tier: tierNone, balances: reported, reason: "access not permitted by Venice"}, nil
	}
	if reported == nil {
		return pollResult{}, errors.New("balance check omitted a balance")
	}
	result := pollResult{tier: reported.tier(), balances: reported}
	if result.tier == tierNone {
		result.reason = "no positive balance"
	}
	return result, nil
}

// wallClock returns the current UTC time without a monotonic reading. Go's
// monotonic clock can stop during suspend, which would make an old balance
// look fresh after resume.
func wallClock() time.Time {
	return time.Now().Round(0).UTC()
}

// nextEpoch returns the next DIEM reset, at midnight UTC.
func nextEpoch(t time.Time) time.Time {
	return t.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
}
