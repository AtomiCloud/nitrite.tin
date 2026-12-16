package cmds

import (
	"fmt"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/lib/ktmbcost"
	"github.com/AtomiCloud/nitrite.tin/lib/session"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/urfave/cli/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func (state *State) KtmbCostBackfill(c *cli.Context) error {
	if state.idleWithoutAuth(c, "ktmb-cost-backfill", false) {
		return nil
	}
	status := ktmbcost.StatusCompleted
	switch c.String("status") {
	case "completed":
	case "terminated":
		status = ktmbcost.StatusTerminated
	default:
		return fmt.Errorf("status must be completed or terminated")
	}
	if c.Bool("refund") {
		status = ktmbcost.StatusTerminated
	}
	state.Logger.Info().
		Bool("dryRun", c.Bool("dry-run")).
		Bool("refund", c.Bool("refund")).
		Int("status", status).
		Int("max", c.Int("max")).
		Int("pageSize", c.Int("page-size")).
		Msg("Starting KTMB actual-cost backfill")

	ktmbConfig := state.Config.Ktmb
	mainRedis := state.Redis("main")
	k := ktmb.New(c.Context, ktmbConfig.ApiUrl, ktmbConfig.AppUrl, ktmbConfig.RequestSignature, state.Logger, ktmbConfig.Proxy, ktmb.WarmConfig{})
	loginEncr := encryptor.NewSymEncryptor[ktmb.LoginRes](state.Config.Encryptor.Key, state.Logger)
	s := session.New(&k, &mainRedis, state.Logger, ktmbConfig.LoginKey, loginEncr)

	buyerConfig := state.Config.Buyer
	endpoint := fmt.Sprintf("%s://%s:%s", buyerConfig.Scheme, buyerConfig.Host, buyerConfig.Port)
	zClient, err := zinc.NewClient(endpoint,
		zinc.WithHTTPClient(otelhttp.DefaultClient),
		zinc.WithRequestEditorFn(state.Credential.RequestEditor()))
	if err != nil {
		return fmt.Errorf("create zinc client: %w", err)
	}

	client := ktmbcost.New(zClient, &k, &s, state.Logger, state.Config.Enricher.Email, state.Config.Enricher.Password, ktmbcost.Options{
		DryRun:      c.Bool("dry-run"),
		Refund:      c.Bool("refund"),
		Status:      status,
		Max:         c.Int("max"),
		PageSize:    c.Int("page-size"),
		SleepBuffer: time.Duration(buyerConfig.SleepBuffer) * time.Second,
	})
	state.MarkReady()
	summary, err := client.Run(c.Context)
	state.Logger.Info().
		Int("fetched", summary.Fetched).
		Int("attempted", summary.Attempted).
		Int("updated", summary.Updated).
		Int("failed", summary.Failed).
		Int("dryRun", summary.DryRun).
		Bool("refund", c.Bool("refund")).
		Msg("KTMB financial backfill finished")
	return err
}
