package auth

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

func logtoCfg(endpoint, id, secret string) config.LogtoConfig {
	return config.LogtoConfig{
		TokenEndpoint: endpoint,
		ClientId:      id,
		ClientSecret:  secret,
		Resource:      "https://zinc.example.test/api",
		Scopes:        "tin",
	}
}

// Empty id or secret (Logto not provisioned) disables M2M auth instead of failing startup.
func TestNewCredentialsProviderDisabledWhenCredentialsEmpty(t *testing.T) {
	cases := map[string]config.LogtoConfig{
		"both empty":   logtoCfg("https://logto.example.test/oidc/token", "", ""),
		"id empty":     logtoCfg("https://logto.example.test/oidc/token", "", "secret"),
		"secret empty": logtoCfg("https://logto.example.test/oidc/token", "id", ""),
		"nothing set":  {},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			p, err := NewCredentialsProvider(cfg)
			if err != nil {
				t.Fatalf("disabled auth must not be a startup error: %v", err)
			}
			if !IsDisabled(p) {
				t.Fatalf("provider = %T, want disabled", p)
			}
		})
	}
}

func TestNewCredentialsProviderEnabledWhenBothPresent(t *testing.T) {
	p, err := NewCredentialsProvider(logtoCfg("https://logto.example.test/oidc/token", "id", "secret"))
	if err != nil {
		t.Fatal(err)
	}
	if IsDisabled(p) {
		t.Fatal("provider with id and secret must be enabled")
	}
}

// With credentials present a bad config is still a startup error (not silently disabled).
func TestNewCredentialsProviderStillValidatesWhenConfigured(t *testing.T) {
	if _, err := NewCredentialsProvider(logtoCfg("", "id", "secret")); err == nil {
		t.Fatal("missing tokenEndpoint with credentials must still fail")
	}
}

// The disabled provider never calls Logto and never lets a request through unauthenticated.
func TestDisabledProviderNeverCallsLogto(t *testing.T) {
	var hits atomic.Int32
	srv := newStubServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()

	p, err := NewCredentialsProvider(logtoCfg(srv.URL, "", ""))
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, "http://zinc.example.test/x", nil)
	for i := 0; i < 3; i++ {
		if err := p.RequestEditor()(context.Background(), req); !errors.Is(err, ErrAuthDisabled) {
			t.Fatalf("editor error = %v, want ErrAuthDisabled", err)
		}
	}
	if got := req.Header.Get("Authorization"); got != "" {
		t.Fatalf("disabled provider set an Authorization header: %q", got)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("Logto was contacted %d times", n)
	}
}

// Empty NITRITE_AUTH__* values from the env (the cluster-before-Logto case) leave auth disabled.
func TestEmptyAuthEnvDisablesAuth(t *testing.T) {
	cfg := logtoCfg("https://logto.example.test/oidc/token", "", "")
	env := map[string]string{"NITRITE_AUTH__CLIENT_ID": "", "NITRITE_AUTH__CLIENT_SECRET": ""}
	config.ApplyAuthEnv(&cfg, func(k string) string { return env[k] })
	p, err := NewCredentialsProvider(cfg)
	if err != nil || !IsDisabled(p) {
		t.Fatalf("provider=%T err=%v, want disabled", p, err)
	}
}
