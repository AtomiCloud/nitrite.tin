package cmds

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/ready"
	"github.com/alicebob/miniredis/v2"
	"github.com/rs/zerolog"
)

func TestEmptyPoolLoginsParseToNoAccountsInsteadOfAnError(t *testing.T) {
	for name, in := range map[string]string{"unset": "", "blank": "  \n", "empty array": "[]", "null": "null"} {
		t.Run(name, func(t *testing.T) {
			// Act
			creds, err := parsePoolLogins(in)

			// Assert
			if err != nil || len(creds) != 0 {
				t.Fatalf("creds=%d err=%v, want none and nil", len(creds), err)
			}
		})
	}
}

func TestPoolLoginsStillParseAndStillRejectGarbage(t *testing.T) {
	creds, err := parsePoolLogins(`[{"email":"a@example.test","password":"pw"}]`)
	if err != nil || len(creds) != 1 || creds[0].Email != "a@example.test" {
		t.Fatalf("creds=%v err=%v", creds, err)
	}
	if _, err := parsePoolLogins(`{not json`); err == nil {
		t.Fatal("malformed pool.logins must still be an error")
	}
}

// The loginer signs in with the pool's own accounts, never the enricher's, so an
// empty enricher email/password must not stop it at startup.
func TestLoginerDoesNotRequireTheEnricherLogin(t *testing.T) {
	if EnricherLoginCommands["loginer"] {
		t.Fatal("loginer must not be gated on enricher.email")
	}
	if !EnricherLoginCommands["enricher"] {
		t.Fatal("the enricher keeps its own enricher.email check")
	}
}

// End to end: an empty pool config drains the pool, marks ready, idles, and on
// termination returns nil (it never exits or errors on its own).
func TestLoginerWithAnEmptyPoolDrainsThenIdlesUntilTermination(t *testing.T) {
	// Arrange
	var logouts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/account/Logout") {
			logouts.Add(1)
		}
		_, _ = w.Write([]byte(`{"status":true,"messages":[]}`))
	}))
	defer srv.Close()
	mini := miniredis.RunT(t)
	const key = "pool:test"
	secret := strings.Repeat("ab", 16) // throwaway AES key, built at runtime
	logger := zerolog.New(io.Discard)
	enc := encryptor.NewSymEncryptor[string](secret, &logger)
	ct, err := enc.Encrypt("live-session-token")
	if err != nil {
		t.Fatal(err)
	}
	mini.HSet(key, "gone@example.test", ct)

	readyFile := filepath.Join(t.TempDir(), "ready")
	state := &State{Logger: &logger, Ready: ready.NewGate(readyFile)}
	state.Config.Ktmb = config.KtmbConfig{ApiUrl: srv.URL, AppUrl: srv.URL, RequestSignature: "sig"}
	state.Config.Encryptor.Key = secret
	state.Config.Pool = config.PoolConfig{Logins: "[]", Key: key}
	state.Config.Cache = map[string]config.CacheConfig{"main": {Endpoints: map[int]string{0: mini.Addr()}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	// Act
	go func() { done <- state.Loginer(ctxCli(ctx)) }()

	// Assert: drained and ready, but still running
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(readyFile); err != nil {
		t.Fatal("loginer never became ready")
	}
	if keys, _ := mini.HKeys(key); len(keys) != 0 {
		t.Fatalf("pool not drained: %d accounts left", len(keys))
	}
	if logouts.Load() != 1 {
		t.Fatalf("logouts = %d, want 1", logouts.Load())
	}
	select {
	case err := <-done:
		t.Fatalf("loginer exited on its own: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("loginer must return nil on termination: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("loginer did not stop on termination")
	}
}
