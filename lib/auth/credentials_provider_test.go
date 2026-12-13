package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AtomiCloud/snatcherseal-tin/system/config"
)

const secret = "s3cr3t-value"

func cfgFor(u string) config.LogtoConfig {
	return config.LogtoConfig{
		TokenEndpoint: u, ClientId: "cid", ClientSecret: secret,
		Resource: "https://api.snatcherseal.local", Scopes: "tin", TimeoutSeconds: 2,
	}
}

func editor(t *testing.T, p *LogtoM2MCredentialProvider) (string, error) {
	t.Helper()
	req, _ := http.NewRequest("GET", "http://zinc/x", nil)
	err := p.RequestEditor()(context.Background(), req)
	return req.Header.Get("Authorization"), err
}

func TestRequestShapeAndBearer(t *testing.T) {
	var gotAuth, gotCT, gotMethod string
	var form url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotCT, gotMethod = r.Header.Get("Authorization"), r.Header.Get("Content-Type"), r.Method
		_ = r.ParseForm()
		form = r.PostForm
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok1","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, err := newLogtoProvider(cfgFor(srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}
	h, err := editor(t, p)
	if err != nil || h != "Bearer tok1" {
		t.Fatalf("got %q %v", h, err)
	}
	if gotMethod != "POST" || !strings.HasPrefix(gotCT, "application/x-www-form-urlencoded") {
		t.Fatalf("method/ct: %s %s", gotMethod, gotCT)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("cid:"+secret))
	if gotAuth != want {
		t.Fatalf("basic auth: %q", gotAuth)
	}
	if form.Get("grant_type") != "client_credentials" || form.Get("resource") != "https://api.snatcherseal.local" {
		t.Fatalf("form: %v", form)
	}
	if form.Get("client_secret") != "" {
		t.Fatal("secret must not be in body")
	}
}

func TestCacheAndRefresh(t *testing.T) {
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := atomic.AddInt32(&n, 1)
		_, _ = w.Write([]byte(`{"access_token":"tok` + string(rune('0'+i)) + `","token_type":"Bearer","expires_in":100}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	now := time.Now()
	p.now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		if h, _ := editor(t, p); h != "Bearer tok1" {
			t.Fatalf("expected cached tok1, got %s", h)
		}
	}
	if n != 1 {
		t.Fatalf("calls=%d", n)
	}
	// within skew (30s) of expiry => refresh
	now = now.Add(75 * time.Second)
	if h, _ := editor(t, p); h != "Bearer tok2" || n != 2 {
		t.Fatalf("refresh failed %s n=%d", h, n)
	}
}

func TestConcurrentSingleFlight(t *testing.T) {
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&n, 1)
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	var wg sync.WaitGroup
	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h, err := editor(t, p); err != nil || h != "Bearer tok" {
				t.Errorf("%q %v", h, err)
			}
		}()
	}
	wg.Wait()
	if n != 1 {
		t.Fatalf("expected 1 token call, got %d", n)
	}
}

func TestErrorsDoNotLeakSecret(t *testing.T) {
	cases := map[string]struct {
		status int
		body   string
	}{
		"401":       {401, `{"error":"invalid_client","error_description":"bad"}`},
		"500html":   {500, `<html>` + secret + `</html>`},
		"badjson":   {200, `nope`},
		"notoken":   {200, `{"token_type":"Bearer","expires_in":10}`},
		"noexpiry":  {200, `{"access_token":"t","token_type":"Bearer"}`},
		"basictype": {200, `{"access_token":"t","token_type":"mac","expires_in":10}`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			}))
			defer srv.Close()
			p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
			_, err := editor(t, p)
			if err == nil {
				t.Fatal("expected error")
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("secret leaked: %v", err)
			}
		})
	}
}

func TestErrorNotCachedThenRecovers(t *testing.T) {
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&n, 1) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"ok","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	if _, err := editor(t, p); err == nil {
		t.Fatal("want error")
	}
	if h, err := editor(t, p); err != nil || h != "Bearer ok" {
		t.Fatalf("%q %v", h, err)
	}
}

func TestTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), &http.Client{Timeout: 50 * time.Millisecond})
	start := time.Now()
	_, err := editor(t, p)
	if err == nil || time.Since(start) > 400*time.Millisecond {
		t.Fatalf("expected fast timeout, err=%v", err)
	}
	if strings.Contains(err.Error(), srv.URL) || strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaks: %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	for name, c := range map[string]config.LogtoConfig{
		"no endpoint":  {ClientId: "a", ClientSecret: "b"},
		"bad endpoint": {TokenEndpoint: "::", ClientId: "a", ClientSecret: "b"},
		"no id":        {TokenEndpoint: "http://x/t", ClientSecret: "b"},
		"no secret":    {TokenEndpoint: "http://x/t", ClientId: "a"},
	} {
		if _, err := NewLogtoM2MCredentialProvider(c); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestOmitsEmptyResourceAndDefaultsScopeTin(t *testing.T) {
	var form url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		form = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	c := cfgFor(srv.URL)
	c.Resource, c.Scopes = "", ""
	p, _ := newLogtoProvider(c, nil)
	_, _ = editor(t, p)
	if _, ok := form["resource"]; ok {
		t.Fatalf("form %v", form)
	}
}

func TestSendsScopeWhenConfigured(t *testing.T) {
	var form url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		form = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	c := cfgFor(srv.URL)
	c.Scopes = " read:x write:y "
	p, _ := newLogtoProvider(c, nil)
	_, _ = editor(t, p)
	if form.Get("scope") != "read:x write:y" {
		t.Fatalf("form %v", form)
	}
}

func TestResponseReflectingSecretNeverSurfaced(t *testing.T) {
	bodies := map[string]struct {
		status int
		body   string
	}{
		"error":       {400, `{"error":"` + secret + `","error_description":"` + secret + `"}`},
		"description": {401, `{"error":"invalid_client","error_description":"` + secret + `"}`},
		"token_type":  {200, `{"access_token":"t","token_type":"` + secret + `","expires_in":60}`},
	}
	for name, c := range bodies {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			}))
			defer srv.Close()
			p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
			_, err := editor(t, p)
			if err == nil || strings.Contains(err.Error(), secret) {
				t.Fatalf("err=%v", err)
			}
		})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	if _, err := editor(t, p); err == nil || !strings.Contains(err.Error(), "401 (invalid_client)") {
		t.Fatalf("allowlisted code should be kept: %v", err)
	}
}

func TestSharedFailureAndCancelledWaiter(t *testing.T) {
	var n int32
	release := make(chan struct{})
	var once sync.Once
	release_ := func() { once.Do(func() { close(release) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&n, 1)
		<-release
		w.WriteHeader(503)
	}))
	defer srv.Close()
	defer release_()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)

	// cancelled waiter returns promptly while the fetch is still running
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequest("GET", "http://zinc/x", nil)
	start := time.Now()
	if err := p.RequestEditor()(ctx, req); err == nil || time.Since(start) > time.Second {
		t.Fatalf("waiter should honour ctx: %v", err)
	}

	// concurrent waiters all share the single failing attempt
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := editor(t, p)
			errs <- err
		}()
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		p.mu.Lock()
		w := 0
		if p.inflight != nil {
			w = p.inflight.waiters
		}
		p.mu.Unlock()
		if w >= 11 || time.Now().After(deadline) { // 10 workers + the earlier cancelled caller
			break
		}
		time.Sleep(time.Millisecond)
	}
	release_()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err == nil {
			t.Fatal("expected shared failure")
		}
	}
	if n != 1 {
		t.Fatalf("expected 1 upstream attempt, got %d", n)
	}
}

func TestExpiryMeasuredFromRequestStart(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	base := time.Now()
	calls := 0
	p.now = func() time.Time {
		calls++
		if calls == 1 { // start of refresh
			return base
		}
		return base.Add(45 * time.Second) // later reads see slow-response time
	}
	_, _ = editor(t, p)
	if !p.expires.Equal(base.Add(30 * time.Second)) {
		t.Fatalf("expires=%v want start+30s", p.expires.Sub(base))
	}
}

type evilTransport struct{}

func (evilTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("malformed HTTP status " + secret + " via http://user:" + secret + "@proxy")
}

func TestMaliciousTransportErrorNotRelayed(t *testing.T) {
	p, _ := newLogtoProvider(cfgFor("http://localhost:1/t"), &http.Client{Transport: evilTransport{}})
	_, err := editor(t, p)
	if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "proxy") {
		t.Fatalf("leak: %v", err)
	}
}

func TestMalformedRedirectLocationNotRelayed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://%zz"+secret)
		w.WriteHeader(302)
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), nil)
	_, err := editor(t, p)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("leak: %v", err)
	}
}
