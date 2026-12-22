package main

import (
	"slices"
	"strings"
	"testing"
)

const (
	testToken = "local-token-secret"
	testKeys  = "personal:key-a-secret second:key-b-secret"
)

func TestNewConfig(t *testing.T) {
	cfg, err := newConfig(testToken, "  personal:key-a-secret \t second:key-b-secret\n", defaultListen, defaultUpstream+"/")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.token != testToken {
		t.Errorf("token = %q", cfg.token)
	}
	want := []keyConfig{{"personal", "key-a-secret"}, {"second", "key-b-secret"}}
	if !slices.Equal(cfg.keys, want) {
		t.Errorf("keys = %v, want %v", cfg.keys, want)
	}
	if cfg.listen != "127.0.0.1:8787" {
		t.Errorf("listen = %q", cfg.listen)
	}
	if got := cfg.upstream.String(); got != "https://api.venice.ai/api/v1" {
		t.Errorf("upstream = %q", got)
	}
}

func TestNewConfigSecrets(t *testing.T) {
	tests := []struct {
		name, token, keys string
		wantErr           string
	}{
		{"missing token", "", testKeys, "PORTUNEXIA_TOKEN is not set"},
		{"token with space", "local token-secret", testKeys, "printable"},
		{"token with newline", testToken + "\n", testKeys, "printable"},
		{"missing keys", testToken, "", "no keys"},
		{"blank keys", testToken, " \t\n", "no keys"},
		{"no colon", testToken, "personal:key-a-secret key-b-secret", "entry 2 is malformed"},
		{"empty name", testToken, ":key-a-secret", "entry 1 is malformed"},
		{"empty key", testToken, "personal-secret:", "entry 1 is malformed"},
		{"missing space", testToken, "personal:key-a-secretsecond:key-b-secret", "entry 1 is malformed"},
		{"control character", testToken, "personal:key-a-secret\x01", "entry 1 is malformed"},
		{"non-ASCII", testToken, "personal:key-a-secreté", "entry 1 is malformed"},
		{"name and key swapped", testToken, strings.Repeat("secret", 8) + ":personal", "entry 1 has a name longer"},
		{"duplicate name", testToken, "a:key-a-secret b:key-b-secret a:key-c-secret", "entries 1 and 3 have the same name"},
		{"duplicate key", testToken, "a:key-a-secret b:key-b-secret c:key-b-secret", "entries 2 and 3 have the same key"},
		{"token is a key", "key-b-secret", testKeys, "same as key 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newConfig(tt.token, tt.keys, defaultListen, defaultUpstream)
			checkError(t, err, tt.wantErr)
		})
	}
}

func TestNewConfigListen(t *testing.T) {
	for _, listen := range []string{"127.0.0.1:0", "127.1.2.3:8787", "[::1]:8787"} {
		if _, err := newConfig(testToken, testKeys, listen, defaultUpstream); err != nil {
			t.Errorf("%q: %v", listen, err)
		}
	}
	for _, listen := range []string{
		"", ":8787", "127.0.0.1", "0.0.0.0:8787", "[::]:8787", "192.168.1.2:8787",
		"localhost:8787", "127.0.0.1:99999", "127.0.0.1:http",
	} {
		t.Run(listen, func(t *testing.T) {
			_, err := newConfig(testToken, testKeys, listen, defaultUpstream)
			checkError(t, err, "-listen")
		})
	}
}

func TestNewConfigUpstream(t *testing.T) {
	for _, upstream := range []string{"https://example.com", "http://127.0.0.1:9000/api/v1", "http://[::1]:9000"} {
		if _, err := newConfig(testToken, testKeys, defaultListen, upstream); err != nil {
			t.Errorf("%q: %v", upstream, err)
		}
	}
	for _, upstream := range []string{
		"", "api.venice.ai/api/v1", "https://", "https://:443", "ftp://127.0.0.1",
		"http://api.venice.ai/api/v1", "http://192.168.1.2", "http://127.0.0.1.example.com",
		"https://user:url-secret@example.com", "https://example.com?key=url-secret",
		"https://example.com?", "https://example.com#url-secret", "https://url-secret\x7f",
	} {
		t.Run(upstream, func(t *testing.T) {
			_, err := newConfig(testToken, testKeys, defaultListen, upstream)
			checkError(t, err, "-upstream")
		})
	}
}

// checkError also checks for leaks: every test secret contains "secret".
func checkError(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want one containing %q", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not contain %q", err, want)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("error %q leaks a secret", err)
	}
}
