package cmds

import (
	"fmt"
	"github.com/AtomiCloud/nitrite.tin/lib"
	"github.com/AtomiCloud/nitrite.tin/lib/buyer"
	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/reserver"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/urfave/cli/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func (state *State) Buyer(c *cli.Context) error {
	if state.idleWithoutAuth(c, "buyer", true) {
		return nil
	}
	state.Logger.Info().Msg("Starting Buyer")

	ktmbConfig := state.Config.Ktmb
	buyerCfg := state.Config.Buyer
	ctx := c.Context

	// every key whose loss would change a seat or money decision lives on the
	// non-evicting STATE cache, never on the cache-mode MAIN
	stateRedis := state.Redis("state")
	streamRedis := state.Redis("stream")
	k := ktmb.New(ctx, ktmbConfig.ApiUrl, ktmbConfig.AppUrl, ktmbConfig.RequestSignature, state.Logger, nil, ktmb.WarmConfig{PoolSize: ktmbConfig.WarmPoolSize, IntervalMs: ktmbConfig.WarmIntervalMs, DnsRefreshMs: ktmbConfig.DnsRefreshMs})
	encr := encryptor.NewSymEncryptor[reserver.ReserveDto](state.Config.Encryptor.Key, state.Logger)

	endpoint := fmt.Sprintf("%s://%s:%s", buyerCfg.Scheme, buyerCfg.Host, buyerCfg.Port)

	zClient, er := zinc.NewClient(endpoint,
		zinc.WithHTTPClient(otelhttp.DefaultClient),
		zinc.WithRequestEditorFn(state.Credential.RequestEditor()))
	if er != nil {
		state.Logger.Error().Err(er).Msg("Failed to create zinc client")
		return er
	}

	recoverEncr := encryptor.NewSymEncryptor[lib.RecoverDto](state.Config.Encryptor.Key, state.Logger)

	b := buyer.NewBuyer(k, state.Logger, state.Config.Buyer.ContactNumber, state.Config.Buyer.SleepBuffer, state.Config.Buyer.ConflictPatterns, state.Config.Buyer.RevertPatterns, state.Config.Buyer.PayEnabled)
	client := buyer.New(&b, &stateRedis, &streamRedis, state.OtelConfigurator, state.Logger, state.Config.Stream, state.Config.Buyer,
		state.Config.Recoverer, state.Psm, zClient, encr, recoverEncr)
	client.WithTracker(state.Closers.Track)
	client.WithPendingReleases(encryptor.NewSymEncryptor[buyer.PendingRelease](state.Config.Encryptor.Key, state.Logger))

	state.MarkReady()
	err := client.Start(ctx)
	if err != nil {
		state.Logger.Error().Err(err).Msg("Buyer failed")
		return err
	}
	return nil
}
