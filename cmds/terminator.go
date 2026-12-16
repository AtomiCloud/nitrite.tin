package cmds

import (
	"fmt"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/session"
	"github.com/AtomiCloud/nitrite.tin/lib/terminator"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/urfave/cli/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func (state *State) Terminator(c *cli.Context) error {
	if state.idleWithoutAuth(c, "terminator", true) {
		return nil
	}
	state.Logger.Info().Msg("Starting Terminator")

	ktmbConfig := state.Config.Ktmb
	termConfig := state.Config.Terminator
	enricherConfig := state.Config.Enricher
	ctx := c.Context

	mainRedis := state.Redis("main")
	stateRedis := state.Redis("state") // recorded cancellations (non-evicting)
	streamRedis := state.Redis("stream")

	encr := encryptor.NewSymEncryptor[ktmb.LoginRes](state.Config.Encryptor.Key, state.Logger)

	k := ktmb.New(ctx, ktmbConfig.ApiUrl, ktmbConfig.AppUrl, ktmbConfig.RequestSignature, state.Logger, nil, ktmb.WarmConfig{PoolSize: ktmbConfig.WarmPoolSize, IntervalMs: ktmbConfig.WarmIntervalMs, DnsRefreshMs: ktmbConfig.DnsRefreshMs})
	s := session.New(&k, &mainRedis, state.Logger, state.Config.Ktmb.LoginKey, encr)

	buyerConfig := state.Config.Buyer
	endpoint := fmt.Sprintf("%s://%s:%s", buyerConfig.Scheme, buyerConfig.Host, buyerConfig.Port)
	zClient, err := zinc.NewClient(endpoint,
		zinc.WithHTTPClient(otelhttp.DefaultClient),
		zinc.WithRequestEditorFn(state.Credential.RequestEditor()))
	if err != nil {
		return fmt.Errorf("create zinc client: %w", err)
	}

	term := terminator.NewTerminator(&k, &s, zClient, zClient, terminator.NewConfirmStore(stateRedis.Client), state.Logger, enricherConfig, termConfig)
	client := terminator.New(&term, &streamRedis, state.OtelConfigurator, termConfig, state.Logger, state.Psm)

	state.MarkReady()
	err = client.Start(ctx)
	if err != nil {
		state.Logger.Error().Err(err).Msg("Terminator failed")
		return err
	}
	return nil
}
