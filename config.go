package main

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
)

const (
	defaultListen   = "127.0.0.1:8787"
	defaultUpstream = "https://api.venice.ai/api/v1"

	// maxNameLen is shorter than a Venice key, so an entry written as
	// <key>:<name> is rejected instead of exposing the key as an alias.
	maxNameLen = 32
)

type config struct {
	token    string
	keys     []keyConfig // in order of preference
	listen   string
	upstream *url.URL // no trailing slash
}

type keyConfig struct {
	name   string
	secret string
}

// newConfig validates the raw settings. Its errors identify settings and key
// positions but never contain a value, since any value might be a secret.
func newConfig(token, keys, listen, upstream string) (config, error) {
	if token == "" {
		return config{}, errors.New("PORTUNEXIA_TOKEN is not set")
	}
	if !isPrintable(token) {
		return config{}, errors.New("PORTUNEXIA_TOKEN must be printable ASCII without spaces")
	}
	parsedKeys, err := parseKeys(keys)
	if err != nil {
		return config{}, fmt.Errorf("PORTUNEXIA_KEYS: %w", err)
	}
	for i, k := range parsedKeys {
		if k.secret == token {
			return config{}, fmt.Errorf("PORTUNEXIA_TOKEN is the same as key %d in PORTUNEXIA_KEYS", i+1)
		}
	}
	addr, err := netip.ParseAddrPort(listen)
	if err != nil || !addr.Addr().IsLoopback() {
		return config{}, errors.New("-listen must be a loopback IP address and port, such as " + defaultListen)
	}
	upstreamURL, err := parseUpstream(upstream)
	if err != nil {
		return config{}, fmt.Errorf("-upstream: %w", err)
	}
	return config{token: token, keys: parsedKeys, listen: listen, upstream: upstreamURL}, nil
}

func parseKeys(s string) ([]keyConfig, error) {
	var keys []keyConfig
	for i, entry := range strings.Fields(s) {
		name, secret, _ := strings.Cut(entry, ":")
		// A second colon usually means a missing space between two entries.
		if name == "" || secret == "" || strings.Contains(secret, ":") || !isPrintable(entry) {
			return nil, fmt.Errorf("entry %d is malformed, want <name>:<key>", i+1)
		}
		if len(name) > maxNameLen {
			return nil, fmt.Errorf("entry %d has a name longer than %d characters, want <name>:<key>", i+1, maxNameLen)
		}
		for j, k := range keys {
			if k.name == name {
				return nil, fmt.Errorf("entries %d and %d have the same name", j+1, i+1)
			}
			if k.secret == secret {
				return nil, fmt.Errorf("entries %d and %d have the same key", j+1, i+1)
			}
		}
		keys = append(keys, keyConfig{name: name, secret: secret})
	}
	if len(keys) == 0 {
		return nil, errors.New("no keys configured")
	}
	return keys, nil
}

func parseUpstream(s string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimRight(s, "/"))
	if err != nil || u.Hostname() == "" {
		return nil, errors.New("not a valid absolute URL") // err would quote the URL
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("must not contain credentials, a query or a fragment")
	}
	switch u.Scheme {
	case "https":
		return u, nil
	case "http":
		if addr, err := netip.ParseAddr(u.Hostname()); err == nil && addr.IsLoopback() {
			return u, nil
		}
	}
	return nil, errors.New("must use https, or http with a loopback IP address")
}

// isPrintable reports whether s is printable ASCII without spaces, which is
// what can safely be sent in an Authorization header.
func isPrintable(s string) bool {
	for i := range len(s) {
		if s[i] <= ' ' || s[i] > '~' {
			return false
		}
	}
	return true
}
