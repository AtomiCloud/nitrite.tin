package cmds

import (
	"fmt"

	"github.com/AtomiCloud/nitrite.tin/lib/withdrawer"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/urfave/cli/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func (state *State) buildWithdrawer() (*withdrawer.Client, error) {
	buyerCfg := state.Config.Buyer

	endpoint := fmt.Sprintf("%s://%s:%s", buyerCfg.Scheme, buyerCfg.Host, buyerCfg.Port)
	zClient, err := zinc.NewClient(endpoint,
		zinc.WithHTTPClient(otelhttp.DefaultClient),
		zinc.WithRequestEditorFn(state.Credential.RequestEditor()))
	if err != nil {
		state.Logger.Error().Err(err).Msg("Failed to create zinc client")
		return nil, err
	}

	client := withdrawer.New(zClient, state.OtelConfigurator, state.Logger, state.Config.Withdrawer)
	return client, nil
}

// Withdrawer runs the cron daemon with two sweeps: a nightly approve sweep
// that approves Pending withdrawals and re-drives Processing withdrawals
// stuck without a payout confirmation, and a 6-hourly reconcile sweep that
// asks zinc to reconcile every Processing withdrawal against Airwallex
func (state *State) Withdrawer(c *cli.Context) error {
	if state.idleWithoutAuth(c, "withdrawer", true) {
		return nil
	}
	state.Logger.Info().Msg("Starting Withdrawer")

	client, err := state.buildWithdrawer()
	if err != nil {
		return err
	}

	state.MarkReady()
	err = client.Start(c.Context)
	if err != nil {
		state.Logger.Error().Err(err).Msg("Withdrawer failed")
		return err
	}
	return nil
}
