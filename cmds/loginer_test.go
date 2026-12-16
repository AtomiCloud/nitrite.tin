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

// Draining is an explicit decision: only "[]" or "null" yields no accounts.
func TestOnlyAnExplicitEmptyListMeansDrain(t *testing.T) {
	for name, in := range map[string]string{"empty array": "[]", "padded empty array": "  [ ]\n", "null": "null"} {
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

// The chart default is an empty string: an unconfigured deployment stays loud.
func TestUnsetOrBlankPoolLoginsStayAnError(t *testing.T) {
	for name, in := range map[string]string{"unset": "", "blank": "  \n\t"} {
		t.Run(name, func(t *testing.T) {
			// Act
			_, err := parsePoolLogins(in)

			// Assert
			if err == nil || !strings.Contains(err.Error(), "no pool logins configured") {
				t.Fatalf("err=%v, want the 'no pool logins configured' error", err)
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

type loginerEnv struct {
	state     *State
	mini      *miniredis.Miniredis
	readyFile string
	logouts   *atomic.Int32
	tokens    chan string
}

const (
	loginerPoolKey    = "pool:test"
	loginerSessionKey = "login-session"
)

func newLoginerEnv(t *testing.T, logins string, logoutReply func() (int, string)) *loginerEnv {
	t.Helper()
	logouts := &atomic.Int32{}
	tokens := make(chan string, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/account/Logout") {
			logouts.Add(1)
			tokens <- r.Header.Get("userData")
			code, body := logoutReply()
			w.WriteHeader(code)
			_, _ = w.Write([]byte(body))
			return
		}
		_, _ = w.Write([]byte(`{"status":true,"messages":[]}`))
	}))
	t.Cleanup(srv.Close)
	mini := miniredis.RunT(t)
	secret := strings.Repeat("ab", 16) // throwaway AES key, built at runtime
	logger := zerolog.New(io.Discard)
	enc := encryptor.NewSymEncryptor[string](secret, &logger)
	seal := func(v string) string {
		ct, err := enc.Encrypt(v)
		if err != nil {
			t.Fatal(err)
		}
		return ct
	}
	mini.HSet(loginerPoolKey, "gone@example.test", seal("pooled-token"))
	if err := mini.Set(loginerSessionKey, seal("cached-session-token")); err != nil {
		t.Fatal(err)
	}

	readyFile := filepath.Join(t.TempDir(), "ready")
	state := &State{Logger: &logger, Ready: ready.NewGate(readyFile)}
	state.Config.Ktmb = config.KtmbConfig{ApiUrl: srv.URL, AppUrl: srv.URL, RequestSignature: "sig", LoginKey: loginerSessionKey}
	state.Config.Encryptor.Key = secret
	state.Config.Pool = config.PoolConfig{Logins: logins, Key: loginerPoolKey}
	state.Config.Cache = map[string]config.CacheConfig{"main": {Endpoints: map[int]string{0: mini.Addr()}}}
	return &loginerEnv{state: state, mini: mini, readyFile: readyFile, logouts: logouts, tokens: tokens}
}

func (e *loginerEnv) isReady() bool { _, err := os.Stat(e.readyFile); return err == nil }

// End to end: an explicit empty pool config drains the pool AND the cached
// enricher session, marks ready, idles, and on termination returns nil.
func TestLoginerWithAnEmptyPoolDrainsPoolAndSessionThenIdlesUntilTermination(t *testing.T) {
	// Arrange
	e := newLoginerEnv(t, "[]", func() (int, string) { return 200, `{"status":true,"messages":[]}` })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	// Act
	go func() { done <- e.state.Loginer(ctxCli(ctx)) }()

	// Assert: drained and ready, but still running
	deadline := time.Now().Add(2 * time.Second)
	for !e.isReady() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !e.isReady() {
		t.Fatal("loginer never became ready")
	}
	if keys, _ := e.mini.HKeys(loginerPoolKey); len(keys) != 0 {
		t.Fatalf("pool not drained: %d accounts left", len(keys))
	}
	if e.mini.Exists(loginerSessionKey) {
		t.Fatal("cached enricher session was not released")
	}
	if e.logouts.Load() != 2 {
		t.Fatalf("logouts = %d, want 2 (one pooled account, one cached session)", e.logouts.Load())
	}
	got := map[string]bool{<-e.tokens: true, <-e.tokens: true}
	if !got["pooled-token"] || !got["cached-session-token"] {
		t.Fatalf("logged out tokens = %v, want the pooled and the cached one", got)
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

// A session KTMB would not release keeps its entries, fails the command (so it is
// never ready) and lets a restart retry.
func TestLoginerDrainFailsAndStaysNotReadyWhenKtmbIsDown(t *testing.T) {
	// Arrange
	e := newLoginerEnv(t, "[]", func() (int, string) { return 503, "" })

	// Act
	err := e.state.Loginer(ctxCli(context.Background()))

	// Assert
	if err == nil {
		t.Fatal("loginer must fail when a session could not be released")
	}
	if e.isReady() {
		t.Error("loginer must not be ready")
	}
	if keys, _ := e.mini.HKeys(loginerPoolKey); len(keys) != 1 {
		t.Errorf("pooled account must be kept, have %d", len(keys))
	}
	if !e.mini.Exists(loginerSessionKey) {
		t.Error("cached session must be kept")
	}
}

// Unset config must never drain: it fails before touching any account.
func TestLoginerWithUnsetPoolLoginsFailsWithoutLoggingAnyoneOut(t *testing.T) {
	// Arrange
	e := newLoginerEnv(t, "", func() (int, string) { return 200, `{"status":true,"messages":[]}` })

	// Act
	err := e.state.Loginer(ctxCli(context.Background()))

	// Assert
	if err == nil {
		t.Fatal("unset pool.logins must be an error")
	}
	if e.logouts.Load() != 0 || e.isReady() {
		t.Errorf("logouts=%d ready=%v, want none", e.logouts.Load(), e.isReady())
	}
	if keys, _ := e.mini.HKeys(loginerPoolKey); len(keys) != 1 || !e.mini.Exists(loginerSessionKey) {
		t.Error("nothing may be removed")
	}
}
