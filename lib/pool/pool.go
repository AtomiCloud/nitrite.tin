package pool

import (
	"context"
	"errors"
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// Reasons attached (as the safe "reason" log field) to a rejected KTMB login.
const (
	// ReasonSessionInUse: KTMB allows one active session per account and refused
	// a second login ("Not allow multiple login").
	ReasonSessionInUse = "session_in_use"
	// ReasonRejected: any other rejection.
	ReasonRejected = "rejected"
)

// RejectionReason classifies a rejected login from its (raw) messages. The raw
// text is only inspected, never returned or logged.
func RejectionReason(msgs []string) string {
	for _, m := range msgs {
		if strings.Contains(strings.ToLower(m), "multiple login") {
			return ReasonSessionInUse
		}
	}
	return ReasonRejected
}

// Pool maintains a multi-account KTMB userData pool in Redis, keyed by account
// email. It is deliberately separate from lib/session (the reserver/enricher
// single-session loginer) and never touches the ktmb:userData key.
//
// Storage is a Redis HASH (p.key): field = email, value = encrypted userData.
type Pool struct {
	ktmb      *ktmb.Ktmb
	main      *otelredis.OtelRedis
	logger    *zerolog.Logger
	key       string
	encryptor encryptor.Encryptor[string]
	creds     []config.Credential
}

func New(k *ktmb.Ktmb, main *otelredis.OtelRedis, logger *zerolog.Logger, key string,
	enc encryptor.Encryptor[string], creds []config.Credential) Pool {
	return Pool{
		ktmb:      k,
		main:      main,
		logger:    logger,
		key:       key,
		encryptor: enc,
		creds:     creds,
	}
}

// Sync reconciles the pool hash to match the configured accounts. It is
// idempotent: re-running with the same config performs no logins and no writes.
//
//   - add    (configured, not in pool) -> Login + HSET email -> encrypted userData
//   - remove (in pool, not configured) -> KTMB Logout, then HDEL email
//   - keep   (in both)                 -> left untouched (no re-login)
//
// Partial-failure tolerant: a failed login on an add is logged and skipped; the
// remove set is config-driven and independent of login outcomes. KTMB allows one
// session per account, so a removed account is logged out before it is dropped
// (otherwise its session stays locked and no other login is accepted).
//
// The entry is deleted only once the session is known to be released: logout
// succeeded, KTMB answered status:false (session already dead or refused), or the
// stored value cannot be decrypted (the token is useless to us). A transient
// failure (transport error, 5xx, undecodable response, Redis read error) KEEPS
// the entry and makes Sync return an error, so the caller is not ready and a
// restart retries. Other accounts are still processed. An empty desired set
// drains the whole pool.
func (p *Pool) Sync(ctx context.Context) error {
	l := p.logger.With().Ctx(ctx).Str("poolKey", p.key).Logger()

	// desired set of emails from config
	desired := make(map[string]config.Credential, len(p.creds))
	for _, c := range p.creds {
		email := strings.TrimSpace(c.Email)
		if email == "" {
			l.Warn().Msg("Skipping credential with empty email")
			continue
		}
		desired[email] = c
	}

	// current set of emails already in the pool
	currentKeys, err := p.main.HKeys(ctx, p.key).Result()
	if err != nil {
		l.Error().Err(err).Msg("Failed to read current pool members")
		return err
	}
	current := make(map[string]struct{}, len(currentKeys))
	for _, e := range currentKeys {
		current[e] = struct{}{}
	}

	l.Info().
		Int("desired", len(desired)).
		Int("current", len(current)).
		Msg("Reconciling userData pool")

	// net-remove: in pool but no longer configured
	removed := 0
	var kept []error
	for email := range current {
		if _, ok := desired[email]; ok {
			continue
		}
		enc, er := p.main.HGet(ctx, p.key, email).Result()
		switch {
		case errors.Is(er, redis.Nil):
			l.Debug().Str("email", email).Msg("Account vanished before logout, nothing to release")
			continue
		case er != nil:
			l.Error().Err(er).Str("email", email).Msg("Failed to read stored session, keeping account in pool")
			kept = append(kept, er)
			continue
		}
		if safe, le := p.release(ctx, &l, email, enc); !safe {
			kept = append(kept, le)
			continue
		}
		if er := p.main.HDel(ctx, p.key, email).Err(); er != nil {
			l.Error().Err(er).Str("email", email).Msg("Failed to remove account from pool")
			return er
		}
		removed++
		l.Info().Str("email", email).Msg("Removed account from pool")
	}
	if len(desired) == 0 && len(kept) == 0 {
		l.Info().Int("removed", removed).Msg("pool drained")
	}

	// net-add: configured but not in pool. Keep (already present) is skipped.
	added := 0
	for email, cred := range desired {
		if _, ok := current[email]; ok {
			l.Debug().Str("email", email).Msg("Account already in pool, leaving untouched")
			continue
		}

		l.Info().Str("email", email).Msg("Logging in new account")
		login, er := p.ktmb.LoginContext(ctx, cred.Email, cred.Password)
		if er != nil {
			l.Error().Err(er).Str("email", email).Msg("Failed to login, skipping account")
			continue
		}
		if !login.Status {
			l.Error().Strs("errors", safelog.Messages(login.Messages)).Str("reason", RejectionReason(login.Messages)).Str("email", email).Msg("Login rejected, skipping account")
			continue
		}

		enc, ee := p.encryptor.Encrypt(login.Data.UserData)
		if ee != nil {
			l.Error().Err(ee).Str("email", email).Msg("Failed to encrypt userData, skipping account")
			continue
		}

		if se := p.main.HSet(ctx, p.key, email, enc).Err(); se != nil {
			l.Error().Err(se).Str("email", email).Msg("Failed to store userData in pool")
			return se
		}
		added++
		l.Info().Str("email", email).Msg("Added account to pool")
	}

	if len(kept) > 0 {
		l.Error().Int("kept", len(kept)).Int("added", added).Msg("Pool reconcile incomplete: some sessions could not be released")
		return fmt.Errorf("pool reconcile incomplete: %d account session(s) could not be logged out: %w", len(kept), errors.Join(kept...))
	}

	l.Info().Int("added", added).Msg("Pool reconcile complete")
	return nil
}

// DrainSession releases the single KTMB session the enricher caches under key
// (ktmb.loginKey, written by lib/session) and deletes the cache entry, with the
// same rule as Sync: delete only when the session is released or provably dead;
// keep the entry and return an error on a transient failure. An absent key is
// success. Neither the token nor the account is ever logged.
func (p *Pool) DrainSession(ctx context.Context, key string) error {
	l := p.logger.With().Ctx(ctx).Str("sessionKey", key).Logger()
	enc, err := p.main.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		l.Info().Msg("session cache drained: nothing cached")
		return nil
	}
	if err != nil {
		l.Error().Err(err).Msg("Failed to read cached session, keeping it")
		return err
	}
	if safe, le := p.release(ctx, &l, "session-cache", enc); !safe {
		return le
	}
	// compare-and-delete: never drop a fresh token another consumer just wrote
	const compareAndDelete = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0`
	if err := p.main.Eval(ctx, compareAndDelete, []string{key}, enc).Err(); err != nil {
		l.Error().Err(err).Msg("Failed to delete cached session")
		return err
	}
	l.Info().Msg("session cache drained")
	return nil
}

// release logs the KTMB session held in the encrypted value enc out. It reports
// whether the stored entry is now safe to delete:
//   - logout succeeded: true
//   - KTMB answered status:false (session already dead or refused): true
//   - enc cannot be decrypted: true, since the token is useless to this service
//     and keeping it would block the drain forever
//   - transport error, 5xx or undecodable response: false plus the error, so the
//     caller keeps the entry and a later run retries
//
// The decrypted userData is a live session token and is never logged. what names
// the entry in logs: the pool email (existing log style) or "session-cache".
func (p *Pool) release(ctx context.Context, l *zerolog.Logger, what, enc string) (bool, error) {
	userData, err := p.encryptor.Decrypt(enc)
	if err != nil {
		l.Warn().Err(err).Str("entry", what).Msg("Stored session cannot be decrypted; dropping it without logout")
		return true, nil
	}
	res, err := p.ktmb.LogoutContext(ctx, userData)
	if err != nil {
		l.Error().Err(err).Str("entry", what).Msg("KTMB logout failed; keeping the entry so a restart retries")
		return false, err
	}
	if !res.Status {
		l.Warn().Strs("errors", safelog.Messages(res.Messages)).Str("entry", what).Msg("KTMB refused logout (session already ended); dropping the entry")
		return true, nil
	}
	l.Info().Str("entry", what).Msg("Logged out of KTMB session")
	return true, nil
}

// Pick returns one decrypted userData chosen at random from the pool (via
// HRANDFIELD). Errors if the pool is empty. Intended for consumers (e.g. the
// poller) that need a single random session token per job.
func (p *Pool) Pick(ctx context.Context) (string, error) {
	vals, err := p.main.HRandFieldWithValues(ctx, p.key, 1).Result()
	if err != nil {
		p.logger.Error().Ctx(ctx).Err(err).Msg("Failed to pick from userData pool")
		return "", err
	}
	if len(vals) == 0 {
		return "", errors.New("userData pool is empty")
	}
	return p.encryptor.Decrypt(vals[0].Value)
}

// Get reads and decrypts the entire pool, returning a map of email -> userData.
// Intended for the future helium consumer / tests.
func (p *Pool) Get(ctx context.Context) (map[string]string, error) {
	raw, err := p.main.HGetAll(ctx, p.key).Result()
	if err != nil {
		p.logger.Error().Ctx(ctx).Err(err).Msg("Failed to read userData pool")
		return nil, err
	}

	out := make(map[string]string, len(raw))
	var errs []string
	for email, enc := range raw {
		ud, de := p.encryptor.Decrypt(enc)
		if de != nil {
			p.logger.Error().Ctx(ctx).Err(de).Str("email", email).Msg("Failed to decrypt userData")
			errs = append(errs, email)
			continue
		}
		out[email] = ud
	}
	if len(errs) > 0 {
		return out, errors.New("failed to decrypt userData for: " + strings.Join(errs, ", "))
	}
	return out, nil
}
