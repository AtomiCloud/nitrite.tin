//go:build integration

package auth

import (
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// Scoped real-transport checks against a loopback server; the unit suite uses
// in-memory transports only.

func TestLoopbackRequestShapeOverRealHTTP(t *testing.T) {
	// Arrange
	var gotAuth, gotCT string
	var form url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotCT = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		_ = r.ParseForm()
		form = r.PostForm
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	p, err := newLogtoProvider(cfgFor(srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Act
	h, err := editor(t, p)

	// Assert
	if err != nil || h != "Bearer tok" {
		t.Fatalf("got %q %v", h, err)
	}
	if !strings.HasPrefix(gotCT, "application/x-www-form-urlencoded") ||
		gotAuth != "Basic "+base64.StdEncoding.EncodeToString([]byte("cid:"+secret)) ||
		form.Get("resource") != "https://api.nitrite.local" {
		t.Fatalf("ct=%q auth=%q form=%v", gotCT, gotAuth, form)
	}
}

func TestLoopbackClientTimeoutIsReportedWithoutLeaking(t *testing.T) {
	// Arrange
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	p, _ := newLogtoProvider(cfgFor(srv.URL), &http.Client{Timeout: 50 * time.Millisecond})

	// Act
	_, err := editor(t, p)

	// Assert
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout, err=%v", err)
	}
	if strings.Contains(err.Error(), srv.URL) || strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaks: %v", err)
	}
}
