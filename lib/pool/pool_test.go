package pool

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const testKey = "pool:test"

// a throwaway 32-byte AES key built at runtime, never a literal
var testSecret = strings.Repeat("ab", 16)

// fakeKtmb is an in-process KTMB: it records every logout's userData and answers
// login and logout from configurable bodies.
type fakeKtmb struct {
	mu          sync.Mutex
	logouts     []string
	logins      int
	loginBody   string
	logoutBody  string
	logoutError bool
}

func (f *fakeKtmb) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, _ = io.Copy(io.Discard, r.Body)
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/account/Logout"):
		// KTMB's logout carries the session in the userData header
		f.logouts = append(f.logouts, r.Header.Get("userData"))
		if f.logoutError {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(f.logoutBody))
	case strings.HasSuffix(r.URL.Path, "/account/EmailLogin"):
		f.logins++
		_, _ = w.Write([]byte(f.loginBody))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

type env struct {
	fake *fakeKtmb
	mini *miniredis.Miniredis
	enc  encryptor.Encryptor[string]
	pool func(creds []config.Credential, logs io.Writer) Pool
}

func newEnv(t *testing.T) *env {
	t.Helper()
	fake := &fakeKtmb{
		loginBody:  `{"status":true,"messages":[],"data":{"userData":"fresh-token"}}`,
		logoutBody: `{"status":true,"messages":[]}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(fake.handler))
	t.Cleanup(srv.Close)
	mini := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mini.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	nop := zerolog.Nop()
	enc := encryptor.NewSymEncryptor[string](testSecret, &nop)
	e := &env{fake: fake, mini: mini, enc: enc}
	e.pool = func(creds []config.Credential, logs io.Writer) Pool {
		logger := zerolog.New(logs)
		k := ktmb.New(context.Background(), srv.URL, srv.URL, "sig", &logger, nil, ktmb.WarmConfig{})
		main := otelredis.OtelRedis{Client: rdb}
		return New(&k, &main, &logger, testKey, enc, creds)
	}
	return e
}

func (e *env) seed(t *testing.T, email, userData string) {
	t.Helper()
	enc, err := e.enc.Encrypt(userData)
	if err != nil {
		t.Fatal(err)
	}
	e.mini.HSet(testKey, email, enc)
}

func TestRemovingAPooledAccountLogsOutOnceWithTheDecryptedUserData(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seed(t, "gone@example.test", "live-session-token")
	e.seed(t, "kept@example.test", "kept-session-token")
	p := e.pool([]config.Credential{{Email: "kept@example.test", Password: "pw"}}, io.Discard)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if len(e.fake.logouts) != 1 || e.fake.logouts[0] != "live-session-token" {
		t.Fatalf("logouts = %v, want exactly one with the removed account's decrypted userData", e.fake.logouts)
	}
	if e.mini.HGet(testKey, "gone@example.test") != "" {
		t.Error("removed account must be gone from the pool")
	}
	if e.mini.HGet(testKey, "kept@example.test") == "" {
		t.Error("kept account must stay in the pool")
	}
}

func TestALogoutFailureStillRemovesTheAccount(t *testing.T) {
	cases := map[string]func(e *env){
		"transport error":  func(e *env) { e.fake.logoutError = true },
		"KTMB refusal":     func(e *env) { e.fake.logoutBody = `{"status":false,"messages":["nope"]}` },
		"undecryptable":    func(e *env) { e.mini.HSet(testKey, "gone@example.test", "not-ciphertext") },
		"garbage response": func(e *env) { e.fake.logoutBody = `not json` },
	}
	for name, arrange := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			e := newEnv(t)
			e.seed(t, "gone@example.test", "live-session-token")
			arrange(e)
			var logs bytes.Buffer
			p := e.pool(nil, &logs)

			// Act
			err := p.Sync(context.Background())

			// Assert
			if err != nil {
				t.Fatalf("Sync must tolerate a failed logout: %v", err)
			}
			if e.mini.HGet(testKey, "gone@example.test") != "" {
				t.Error("account must still be removed")
			}
			if strings.Contains(logs.String(), "live-session-token") {
				t.Error("userData must never be logged")
			}
		})
	}
}

func TestAnEmptyConfigDrainsEveryAccountAndReturnsNil(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seed(t, "a@example.test", "token-a")
	e.seed(t, "b@example.test", "token-b")
	e.seed(t, "c@example.test", "token-c")
	var logs bytes.Buffer
	p := e.pool(nil, &logs)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err != nil {
		t.Fatalf("an empty pool config is a drain, not an error: %v", err)
	}
	if got, _ := e.mini.HKeys(testKey); len(got) != 0 {
		t.Fatalf("pool still holds %d accounts", len(got))
	}
	if len(e.fake.logouts) != 3 {
		t.Fatalf("logouts = %d, want one per pooled account", len(e.fake.logouts))
	}
	if e.fake.logins != 0 {
		t.Errorf("a drain must not log in, got %d logins", e.fake.logins)
	}
	if !strings.Contains(logs.String(), `"message":"pool drained"`) || !strings.Contains(logs.String(), `"removed":3`) {
		t.Errorf("expected a 'pool drained' line with the count, logs: %s", logs.String())
	}
}

func TestDrainingAnAlreadyEmptyPoolIsANoOp(t *testing.T) {
	// Arrange
	e := newEnv(t)
	p := e.pool([]config.Credential{}, io.Discard)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err != nil || len(e.fake.logouts) != 0 {
		t.Fatalf("err=%v logouts=%v, want nil and none", err, e.fake.logouts)
	}
}

func TestARejectedLoginRecordsWhyWithoutLeakingTheMessage(t *testing.T) {
	cases := map[string]struct{ message, reason string }{
		"multiple login":  {`Not allow multiple login. Please use \"Forget Password\" if you are unable to login.`, "session_in_use"},
		"mixed case":      {`NOT ALLOW MULTIPLE LOGIN`, "session_in_use"},
		"other rejection": {`Invalid credentials`, "rejected"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			e := newEnv(t)
			e.fake.loginBody = `{"status":false,"messages":["` + c.message + `"],"data":{"userData":""}}`
			var logs bytes.Buffer
			p := e.pool([]config.Credential{{Email: "new@example.test", Password: "pw"}}, &logs)

			// Act
			err := p.Sync(context.Background())

			// Assert
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(logs.String(), `"reason":"`+c.reason+`"`) {
				t.Errorf("want reason=%s, logs: %s", c.reason, logs.String())
			}
			if !strings.Contains(logs.String(), `"errors":["len=`) {
				t.Errorf("the hashed errors field must be kept, logs: %s", logs.String())
			}
			if strings.Contains(strings.ToLower(logs.String()), "multiple login") || strings.Contains(logs.String(), "Invalid credentials") {
				t.Error("raw KTMB message must not be logged")
			}
			if e.mini.Exists(testKey) {
				t.Error("a rejected login must not add an account")
			}
		})
	}
}

func TestRejectionReason(t *testing.T) {
	if got := RejectionReason([]string{"x", "Not allow Multiple Login"}); got != ReasonSessionInUse {
		t.Errorf("got %q", got)
	}
	if got := RejectionReason(nil); got != ReasonRejected {
		t.Errorf("got %q", got)
	}
}
