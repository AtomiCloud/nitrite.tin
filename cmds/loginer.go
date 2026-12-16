package cmds

import (
	"encoding/json"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/pool"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/urfave/cli/v2"
)

// parsePoolLogins decodes pool.logins (JSON array of {email,password}). An empty,
// blank or "[]" value is valid and yields no accounts (a drain).
func parsePoolLogins(logins string) ([]config.Credential, error) {
	if strings.TrimSpace(logins) == "" {
		return nil, nil
	}
	var creds []config.Credential
	if err := json.Unmarshal([]byte(logins), &creds); err != nil {
		return nil, err
	}
	return creds, nil
}

// Loginer reconciles the multi-account KTMB userData pool (for helium pollee
// jobs) against the configured accounts once on startup, then idles. It is
// separate from the reserver/enricher single-session loginer. An empty config is
// not an error: it logs out and removes every pooled account.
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
		// Intentional: an empty pool config drains (logs out + removes) every pooled
		// account, releasing KTMB's single session, then idles like a normal run.
		state.Logger.Info().Msg("No pool logins configured; draining the pool")
	}

	k := ktmb.New(ctx, ktmbConfig.ApiUrl, ktmbConfig.AppUrl, ktmbConfig.RequestSignature, state.Logger, nil, ktmb.WarmConfig{PoolSize: ktmbConfig.WarmPoolSize, IntervalMs: ktmbConfig.WarmIntervalMs, DnsRefreshMs: ktmbConfig.DnsRefreshMs})
	mainRedis := state.Redis("main")
	enc := encryptor.NewSymEncryptor[string](state.Config.Encryptor.Key, state.Logger)

	p := pool.New(&k, &mainRedis, state.Logger, state.Config.Pool.Key, enc, creds)

	if err := p.Sync(ctx); err != nil {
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
