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

const (
	testKey     = "pool:test"
	sessionKey  = "login-session"
	testSig     = "test-signature"
	logoutOK    = `{"status":true,"messages":[]}`
	logoutNo    = `{"status":false,"messages":["session already ended"]}`
	logoutJunk  = `not json`
	userDataGet = "live-session-token"
)

// a throwaway 32-byte AES key built at runtime, never a literal
var testSecret = strings.Repeat("ab", 16)

// fakeKtmb is an in-process KTMB with separate API and app hosts. Logout and login
// belong on the API host: anything hitting the app host, or a request with the
// wrong method, path or signature, fails the test.
type fakeKtmb struct {
	t  *testing.T
	mu sync.Mutex
	// userData of every logout, in order
	logouts []string
	logins  int

	loginBody string
	// logoutFor picks the reaction for one logout: a JSON body, or "500" for a 5xx
	logoutFor func(userData string) string
}

func (f *fakeKtmb) api(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, _ = io.Copy(io.Discard, r.Body)
	if r.Method != http.MethodPost {
		f.t.Errorf("method = %s, want POST", r.Method)
	}
	if got := r.Header.Get("requestSignature"); got != testSig {
		f.t.Errorf("requestSignature header = %q, want the configured signature", got)
	}
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/v1/account/Logout":
		// KTMB's logout carries the session in the userData header
		ud := r.Header.Get("userData")
		f.logouts = append(f.logouts, ud)
		reply := f.logoutFor(ud)
		if reply == "500" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(reply))
	case "/v1/account/EmailLogin":
		f.logins++
		_, _ = w.Write([]byte(f.loginBody))
	default:
		f.t.Errorf("unexpected API path %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeKtmb) app(_ http.ResponseWriter, r *http.Request) {
	f.t.Errorf("account call %s reached the app host, it belongs on the API host", r.URL.Path)
}

func (f *fakeKtmb) logoutsSeen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.logouts...)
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
		t:         t,
		loginBody: `{"status":true,"messages":[],"data":{"userData":"fresh-token"}}`,
		logoutFor: func(string) string { return logoutOK },
	}
	apiSrv := httptest.NewServer(http.HandlerFunc(fake.api))
	appSrv := httptest.NewServer(http.HandlerFunc(fake.app))
	t.Cleanup(apiSrv.Close)
	t.Cleanup(appSrv.Close)
	mini := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mini.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	nop := zerolog.Nop()
	enc := encryptor.NewSymEncryptor[string](testSecret, &nop)
	e := &env{fake: fake, mini: mini, enc: enc}
	e.pool = func(creds []config.Credential, logs io.Writer) Pool {
		logger := zerolog.New(logs)
		k := ktmb.New(context.Background(), apiSrv.URL, appSrv.URL, testSig, &logger, nil, ktmb.WarmConfig{})
		main := otelredis.OtelRedis{Client: rdb}
		return New(&k, &main, &logger, testKey, enc, creds)
	}
	return e
}

func (e *env) encrypt(t *testing.T, userData string) string {
	t.Helper()
	enc, err := e.enc.Encrypt(userData)
	if err != nil {
		t.Fatal(err)
	}
	return enc
}

func (e *env) seed(t *testing.T, email, userData string) {
	t.Helper()
	e.mini.HSet(testKey, email, e.encrypt(t, userData))
}

func (e *env) seedSession(t *testing.T, userData string) {
	t.Helper()
	if err := e.mini.Set(sessionKey, e.encrypt(t, userData)); err != nil {
		t.Fatal(err)
	}
}

func TestRemovingAPooledAccountLogsOutOnceWithTheDecryptedUserData(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seed(t, "gone@example.test", userDataGet)
	e.seed(t, "kept@example.test", "kept-session-token")
	p := e.pool([]config.Credential{{Email: "kept@example.test", Password: "pw"}}, io.Discard)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if got := e.fake.logoutsSeen(); len(got) != 1 || got[0] != userDataGet {
		t.Fatalf("logouts = %v, want exactly one with the removed account's decrypted userData", got)
	}
	if e.mini.HGet(testKey, "gone@example.test") != "" {
		t.Error("removed account must be gone from the pool")
	}
	if e.mini.HGet(testKey, "kept@example.test") == "" {
		t.Error("kept account must stay in the pool")
	}
}

// KTMB answering status:false means the session is already dead or refused: the
// entry is safe to drop. An undecryptable value is a useless token: drop it too.
func TestAnAccountWhoseSessionIsProvablyGoneIsRemoved(t *testing.T) {
	cases := map[string]func(e *env){
		"KTMB status false": func(e *env) { e.fake.logoutFor = func(string) string { return logoutNo } },
		"undecryptable":     func(e *env) { e.mini.HSet(testKey, "gone@example.test", "not-ciphertext") },
	}
	for name, arrange := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			e := newEnv(t)
			e.seed(t, "gone@example.test", userDataGet)
			arrange(e)
			var logs bytes.Buffer
			p := e.pool(nil, &logs)

			// Act
			err := p.Sync(context.Background())

			// Assert
			if err != nil {
				t.Fatalf("a dead session is not a failure: %v", err)
			}
			if e.mini.HGet(testKey, "gone@example.test") != "" {
				t.Error("account must be removed")
			}
			if strings.Contains(logs.String(), userDataGet) {
				t.Error("userData must never be logged")
			}
		})
	}
}

// A transient failure must NOT drop the entry: the session may still be live and
// the stored token is the only handle to release it. Sync reports an error so the
// loginer never becomes ready and a restart retries.
func TestATransientLogoutFailureKeepsTheAccountAndReturnsAnError(t *testing.T) {
	cases := map[string]string{
		"5xx":              "500",
		"garbage response": logoutJunk,
	}
	for name, reply := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			e := newEnv(t)
			e.seed(t, "gone@example.test", userDataGet)
			e.fake.logoutFor = func(string) string { return reply }
			var logs bytes.Buffer
			p := e.pool(nil, &logs)

			// Act
			err := p.Sync(context.Background())

			// Assert
			if err == nil {
				t.Fatal("Sync must report a session it could not release")
			}
			if e.mini.HGet(testKey, "gone@example.test") == "" {
				t.Error("account must stay so a restart can retry the logout")
			}
			if strings.Contains(logs.String(), userDataGet) {
				t.Error("userData must never be logged")
			}
			if strings.Contains(logs.String(), `"message":"pool drained"`) {
				t.Error("must not claim the pool drained")
			}
		})
	}
}

func TestATransportFailureKeepsTheAccountAndReturnsAnError(t *testing.T) {
	// Arrange: KTMB is unreachable
	e := newEnv(t)
	e.seed(t, "gone@example.test", userDataGet)
	nop := zerolog.Nop()
	k := ktmb.New(context.Background(), "http://127.0.0.1:1", "http://127.0.0.1:1", testSig, &nop, nil, ktmb.WarmConfig{})
	main := otelredis.OtelRedis{Client: redis.NewClient(&redis.Options{Addr: e.mini.Addr()})}
	p := New(&k, &main, &nop, testKey, e.enc, nil)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err == nil {
		t.Fatal("Sync must report a session it could not release")
	}
	if e.mini.HGet(testKey, "gone@example.test") == "" {
		t.Error("account must stay so a restart can retry the logout")
	}
}

func TestOneStuckAccountDoesNotBlockTheOthersFromBeingReleased(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seed(t, "stuck@example.test", "stuck-token")
	e.seed(t, "fine@example.test", "fine-token")
	e.fake.logoutFor = func(ud string) string {
		if ud == "stuck-token" {
			return "500"
		}
		return logoutOK
	}
	p := e.pool(nil, io.Discard)

	// Act
	err := p.Sync(context.Background())

	// Assert
	if err == nil {
		t.Fatal("want an error for the stuck account")
	}
	if e.mini.HGet(testKey, "fine@example.test") != "" {
		t.Error("the releasable account must still be removed")
	}
	if e.mini.HGet(testKey, "stuck@example.test") == "" {
		t.Error("the stuck account must be kept")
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
	if got := e.fake.logoutsSeen(); len(got) != 3 {
		t.Fatalf("logouts = %d, want one per pooled account", len(got))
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
	if got := e.fake.logoutsSeen(); err != nil || len(got) != 0 {
		t.Fatalf("err=%v logouts=%v, want nil and none", err, got)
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

func TestDrainSessionLogsOutTheCachedEnricherSessionThenDeletesTheKey(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seedSession(t, "enricher-session-token")
	var logs bytes.Buffer
	p := e.pool(nil, &logs)

	// Act
	err := p.DrainSession(context.Background(), sessionKey)

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	if got := e.fake.logoutsSeen(); len(got) != 1 || got[0] != "enricher-session-token" {
		t.Fatalf("logouts = %v, want exactly one with the cached token", got)
	}
	if e.mini.Exists(sessionKey) {
		t.Error("session key must be deleted")
	}
	if !strings.Contains(logs.String(), `"message":"session cache drained"`) {
		t.Errorf("want a 'session cache drained' line, logs: %s", logs.String())
	}
	if strings.Contains(logs.String(), "enricher-session-token") {
		t.Error("token must never be logged")
	}
}

func TestDrainSessionKeepsTheKeyOnATransientFailure(t *testing.T) {
	for name, reply := range map[string]string{"5xx": "500", "garbage response": logoutJunk} {
		t.Run(name, func(t *testing.T) {
			// Arrange
			e := newEnv(t)
			e.seedSession(t, "enricher-session-token")
			e.fake.logoutFor = func(string) string { return reply }
			var logs bytes.Buffer
			p := e.pool(nil, &logs)

			// Act
			err := p.DrainSession(context.Background(), sessionKey)

			// Assert
			if err == nil {
				t.Fatal("a session that could not be released must be an error")
			}
			if !e.mini.Exists(sessionKey) {
				t.Error("key must stay so a restart can retry")
			}
			if strings.Contains(logs.String(), `"message":"session cache drained"`) || strings.Contains(logs.String(), "enricher-session-token") {
				t.Errorf("must neither claim success nor log the token: %s", logs.String())
			}
		})
	}
}

func TestDrainSessionDropsASessionKTMBAlreadyEnded(t *testing.T) {
	// Arrange
	e := newEnv(t)
	e.seedSession(t, "enricher-session-token")
	e.fake.logoutFor = func(string) string { return logoutNo }
	p := e.pool(nil, io.Discard)

	// Act
	err := p.DrainSession(context.Background(), sessionKey)

	// Assert
	if err != nil || e.mini.Exists(sessionKey) {
		t.Fatalf("err=%v exists=%v, want nil and deleted", err, e.mini.Exists(sessionKey))
	}
}

func TestDrainSessionWithNothingCachedIsANoOp(t *testing.T) {
	// Arrange
	e := newEnv(t)
	p := e.pool(nil, io.Discard)

	// Act
	err := p.DrainSession(context.Background(), sessionKey)

	// Assert
	if got := e.fake.logoutsSeen(); err != nil || len(got) != 0 {
		t.Fatalf("err=%v logouts=%v, want nil and none", err, got)
	}
}
