package cmds

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/pool"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/urfave/cli/v2"
)

// errNoPoolLogins is returned for an unset or blank pool.logins. Draining must be
// an explicit decision ("[]" or "null"): the chart default is an empty string, and
// an unconfigured deployment must keep failing loudly rather than log every
// account out.
var errNoPoolLogins = errors.New("no pool logins configured (set ATOMI_POOL__LOGINS to a JSON array, or [] to drain the pool)")

// parsePoolLogins decodes pool.logins (JSON array of {email,password}). Only an
// explicit "[]" or "null" yields no accounts (a drain); unset or blank is an error.
func parsePoolLogins(logins string) ([]config.Credential, error) {
	if strings.TrimSpace(logins) == "" {
		return nil, errNoPoolLogins
	}
	var creds []config.Credential
	if err := json.Unmarshal([]byte(logins), &creds); err != nil {
		return nil, err
	}
	return creds, nil
}

// Loginer reconciles the multi-account KTMB userData pool (for helium pollee
// jobs) against the configured accounts once on startup, then idles. It is
// separate from the reserver/enricher single-session loginer. An explicit empty
// config ("[]") is a drain, not an error: it logs out and removes every pooled
// account and also releases the enricher's cached session (ktmb.loginKey), so
// KTMB's single session is freed. Unset or blank config is still an error.
func (state *State) Loginer(c *cli.Context) error {
	state.Logger.Info().Msg("Starting Loginer (userData pool reconcile)")

	ctx := c.Context
	ktmbConfig := state.Config.Ktmb

	creds, err := parsePoolLogins(state.Config.Pool.Logins)
	if err != nil {
		state.Logger.Error().Err(err).Msg("Failed to parse pool.logins as JSON array of {email,password}")
		return err
	}
	if len(creds) == 0 {
		// Intentional: an explicit empty pool config drains (logs out + removes) every
		// pooled account and the cached enricher session, then idles like a normal run.
		state.Logger.Info().Msg("Pool logins are empty; draining the pool and the cached session")
	}

	k := ktmb.New(ctx, ktmbConfig.ApiUrl, ktmbConfig.AppUrl, ktmbConfig.RequestSignature, state.Logger, nil, ktmb.WarmConfig{PoolSize: ktmbConfig.WarmPoolSize, IntervalMs: ktmbConfig.WarmIntervalMs, DnsRefreshMs: ktmbConfig.DnsRefreshMs})
	mainRedis := state.Redis("main")
	enc := encryptor.NewSymEncryptor[string](state.Config.Encryptor.Key, state.Logger)

	p := pool.New(&k, &mainRedis, state.Logger, state.Config.Pool.Key, enc, creds)

	syncErr := p.Sync(ctx)
	var drainErr error
	if len(creds) == 0 && ktmbConfig.LoginKey != "" {
		// the enricher logs in through lib/session and caches its token under
		// ktmb.loginKey without ever logging out; release it too
		drainErr = p.DrainSession(ctx, ktmbConfig.LoginKey)
	}
	if err := errors.Join(syncErr, drainErr); err != nil {
		// not ready: a restart retries the sessions that could not be released
		state.Logger.Error().Err(err).Msg("Loginer failed")
		return err
	}

	// The pool is reconciled once on startup. The golang-chart only renders a
	// Deployment (a process that exits would restart-loop), so idle here until
	// the pod is signalled. Restart the deployment to re-sync after a config change.
	state.MarkReady()
	state.Logger.Info().Msg("Loginer complete; pool synced. Idling until shutdown (restart to re-sync)")
	<-ctx.Done()
	state.Logger.Info().Msg("Loginer shutting down")
	return nil
}
