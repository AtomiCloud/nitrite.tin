package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

const secret = "s3cr3t-value"

// stubServer serves a handler over an in-memory RoundTripper: no sockets, no
// ports, no wall-clock; a request context cancellation ends a blocked handler call.
type stubServer struct {
	URL     string
	handler http.Handler
}

func newStubServer(h http.Handler) *stubServer {
	return &stubServer{URL: "http://logto.test/oidc/token", handler: h}
}

func (s *stubServer) Close() {}

func (s *stubServer) Client() *http.Client { return &http.Client{Transport: s} }

func (s *stubServer) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.handler.ServeHTTP(rec, req)
	}()
	select {
	case <-done:
		resp := rec.Result()
		resp.Request = req
		return resp, nil
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
}

func cfgFor(u string) config.LogtoConfig {
	return config.LogtoConfig{
		TokenEndpoint: u, ClientId: "cid", ClientSecret: secret,
		Resource: "https://api.nitrite.local", Scopes: "tin", TimeoutSeconds: 2,
	}
}

func editor(t *testing.T, p *LogtoM2MCredentialProvider) (string, error) {
	t.Helper()
	req, _ := http.NewRequest("GET", "http://zinc/x", nil)
	err := p.RequestEditor()(context.Background(), req)
	return req.Header.Get("Authorization"), err
}

// waitWaiters yields (no sleeping) until n callers joined the in-flight refresh.
func waitWaiters(t *testing.T, p *LogtoM2MCredentialProvider, n int) {
	t.Helper()
	for i := 0; i < 5_000_000; i++ {
		p.cache.mu.Lock()
		w := 0
		if p.cache.inflight != nil {
			w = p.cache.inflight.waiters
		}
		p.cache.mu.Unlock()
		if w >= n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("timed out waiting for %d waiters", n)
}

func TestRequestShapeAndBearer(t *testing.T) {
	// Arrange
	var gotAuth, gotCT, gotMethod string
	var form url.Values
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotCT, gotMethod = r.Header.Get("Authorization"), r.Header.Get("Content-Type"), r.Method
		_ = r.ParseForm()
		form = r.PostForm
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok1","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, err := newLogtoProvider(cfgFor(srv.URL), srv.Client())
	if err != nil {
		t.Fatal(err)
	}

	// Act
	h, err := editor(t, p)

	// Assert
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
	if form.Get("grant_type") != "client_credentials" || form.Get("resource") != "https://api.nitrite.local" {
		t.Fatalf("form: %v", form)
	}
	if form.Get("client_secret") != "" {
		t.Fatal("secret must not be in body")
	}
}

func TestCacheAndRefresh(t *testing.T) {
	// Arrange
	var n int32
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := atomic.AddInt32(&n, 1)
		_, _ = w.Write([]byte(`{"access_token":"tok` + string(rune('0'+i)) + `","token_type":"Bearer","expires_in":100}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())
	now := time.Now()
	p.cache.now = func() time.Time { return now }

	// Act
	var cached []string
	for i := 0; i < 3; i++ {
		h, _ := editor(t, p)
		cached = append(cached, h)
	}
	callsBeforeExpiry := atomic.LoadInt32(&n)
	now = now.Add(75 * time.Second) // within skew (30s) of expiry => refresh
	refreshed, _ := editor(t, p)

	// Assert
	for _, h := range cached {
		if h != "Bearer tok1" {
			t.Fatalf("expected cached tok1, got %s", h)
		}
	}
	if callsBeforeExpiry != 1 {
		t.Fatalf("calls=%d", callsBeforeExpiry)
	}
	if refreshed != "Bearer tok2" || atomic.LoadInt32(&n) != 2 {
		t.Fatalf("refresh failed %s n=%d", refreshed, n)
	}
}

func TestConcurrentSingleFlight(t *testing.T) {
	// Arrange
	var n int32
	release := make(chan struct{})
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&n, 1)
		<-release
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())
	const callers = 25
	var wg sync.WaitGroup
	results := make(chan string, callers)

	// Act
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := editor(t, p)
			if err != nil {
				h = "err:" + err.Error()
			}
			results <- h
		}()
	}
	waitWaiters(t, p, callers)
	close(release)
	wg.Wait()
	close(results)

	// Assert
	for h := range results {
		if h != "Bearer tok" {
			t.Errorf("%q", h)
		}
	}
	if atomic.LoadInt32(&n) != 1 {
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
			// Arrange
			srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			}))
			defer srv.Close()
			p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())

			// Act
			_, err := editor(t, p)

			// Assert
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
	// Arrange
	var n int32
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&n, 1) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"ok","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())

	// Act
	_, firstErr := editor(t, p)
	h, secondErr := editor(t, p)

	// Assert
	if firstErr == nil {
		t.Fatal("want error")
	}
	if secondErr != nil || h != "Bearer ok" {
		t.Fatalf("%q %v", h, secondErr)
	}
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return false }

type failingTransport struct{ err error }

func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

func TestTransportTimeoutsAreReportedWithoutLeaking(t *testing.T) {
	cases := map[string]error{
		"net timeout":       timeoutError{},
		"deadline exceeded": context.DeadlineExceeded,
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			endpoint := "http://logto.test/oidc/token"
			p, _ := newLogtoProvider(cfgFor(endpoint), &http.Client{Transport: failingTransport{cause}})

			// Act
			_, err := editor(t, p)

			// Assert
			if err == nil || !strings.Contains(err.Error(), "timed out") {
				t.Fatalf("expected timeout, err=%v", err)
			}
			if strings.Contains(err.Error(), endpoint) || strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaks: %v", err)
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	for name, c := range map[string]config.LogtoConfig{
		"no endpoint":  {ClientId: "a", ClientSecret: "b", Resource: "https://api.nitrite.local"},
		"bad endpoint": {TokenEndpoint: "::", ClientId: "a", ClientSecret: "b", Resource: "https://api.nitrite.local"},
		"no id":        {TokenEndpoint: "http://x/t", ClientSecret: "b", Resource: "https://api.nitrite.local"},
		"no secret":    {TokenEndpoint: "http://x/t", ClientId: "a", Resource: "https://api.nitrite.local"},
	} {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := c

			// Act
			_, err := NewLogtoM2MCredentialProvider(cfg)

			// Assert
			if err == nil {
				t.Errorf("%s: expected error", name)
			}
		})
	}
}

func TestResourceIsRequiredAndValidated(t *testing.T) {
	for name, resource := range map[string]string{
		"empty":       "",
		"blank":       "   ",
		"relative":    "api/zinc",
		"no host":     "https:///x",
		"bad scheme":  "ftp://api.nitrite.local",
		"fragment":    "https://api.nitrite.local#x",
		"credentials": "https://u:p@api.nitrite.local",
	} {
		t.Run(name, func(t *testing.T) {
			// Arrange
			c := cfgFor("http://x/t")
			c.Resource = resource

			// Act
			_, err := NewLogtoM2MCredentialProvider(c)

			// Assert
			if err == nil || !strings.Contains(err.Error(), "auth.logto.resource") {
				t.Fatalf("resource %q should be rejected, err=%v", resource, err)
			}
		})
	}
}

func TestDefaultsScopeTinAndAlwaysSendsResource(t *testing.T) {
	// Arrange
	var form url.Values
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		form = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	c := cfgFor(srv.URL)
	c.Scopes = ""
	p, _ := newLogtoProvider(c, srv.Client())

	// Act
	_, _ = editor(t, p)

	// Assert
	if form.Get("resource") != "https://api.nitrite.local" || form.Get("scope") != "tin" {
		t.Fatalf("form %v", form)
	}
}

func TestSendsScopeWhenConfigured(t *testing.T) {
	// Arrange
	var form url.Values
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		form = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	c := cfgFor(srv.URL)
	c.Scopes = " read:x write:y "
	p, _ := newLogtoProvider(c, srv.Client())

	// Act
	_, _ = editor(t, p)

	// Assert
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
			// Arrange
			srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			}))
			defer srv.Close()
			p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())

			// Act
			_, err := editor(t, p)

			// Assert
			if err == nil || strings.Contains(err.Error(), secret) {
				t.Fatalf("err=%v", err)
			}
		})
	}
	t.Run("allowlisted code kept", func(t *testing.T) {
		// Arrange
		srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
		}))
		defer srv.Close()
		p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())

		// Act
		_, err := editor(t, p)

		// Assert
		if err == nil || !strings.Contains(err.Error(), "401 (invalid_client)") {
			t.Fatalf("allowlisted code should be kept: %v", err)
		}
	})
}

func TestSharedFailureAndCancelledWaiter(t *testing.T) {
	// Arrange
	var n int32
	release := make(chan struct{})
	var once sync.Once
	releaseOnce := func() { once.Do(func() { close(release) }) }
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&n, 1)
		<-release
		w.WriteHeader(503)
	}))
	defer srv.Close()
	defer releaseOnce()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelled := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest("GET", "http://zinc/x", nil)
		cancelled <- p.RequestEditor()(ctx, req)
	}()
	waitWaiters(t, p, 1)

	// Act
	cancel() // the waiter leaves while the fetch is still running
	cancelledErr := <-cancelled
	const workers = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := editor(t, p)
			errs <- err
		}()
	}
	waitWaiters(t, p, workers+1) // workers + the cancelled caller
	releaseOnce()
	wg.Wait()
	close(errs)

	// Assert
	if !errors.Is(cancelledErr, context.Canceled) {
		t.Fatalf("waiter should honour ctx: %v", cancelledErr)
	}
	for err := range errs {
		if err == nil {
			t.Fatal("expected shared failure")
		}
	}
	if atomic.LoadInt32(&n) != 1 {
		t.Fatalf("expected 1 upstream attempt, got %d", n)
	}
}

func TestExpiryMeasuredFromRequestStart(t *testing.T) {
	// Arrange
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"t","token_type":"Bearer","expires_in":60}`))
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())
	base := time.Now()
	calls := 0
	p.cache.now = func() time.Time {
		calls++
		if calls == 1 { // start of refresh
			return base
		}
		return base.Add(45 * time.Second) // later reads see slow-response time
	}

	// Act
	_, _ = editor(t, p)

	// Assert
	if !p.cache.expires.Equal(base.Add(30 * time.Second)) {
		t.Fatalf("expires=%v want start+30s", p.cache.expires.Sub(base))
	}
}

type evilTransport struct{}

func (evilTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("malformed HTTP status " + secret + " via http://user:" + secret + "@proxy")
}

func TestMaliciousTransportErrorNotRelayed(t *testing.T) {
	// Arrange
	p, _ := newLogtoProvider(cfgFor("http://localhost:1/t"), &http.Client{Transport: evilTransport{}})

	// Act
	_, err := editor(t, p)

	// Assert
	if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "proxy") {
		t.Fatalf("leak: %v", err)
	}
}

func TestMalformedRedirectLocationNotRelayed(t *testing.T) {
	// Arrange
	srv := newStubServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://%zz"+secret)
		w.WriteHeader(302)
	}))
	defer srv.Close()
	p, _ := newLogtoProvider(cfgFor(srv.URL), srv.Client())

	// Act
	_, err := editor(t, p)

	// Assert
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("leak: %v", err)
	}
}
