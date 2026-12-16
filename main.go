package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AtomiCloud/nitrite.tin/cmds"
	"github.com/AtomiCloud/nitrite.tin/lib/auth"
	"github.com/AtomiCloud/nitrite.tin/lib/buyer"
	"github.com/AtomiCloud/nitrite.tin/lib/encryptor"
	"github.com/AtomiCloud/nitrite.tin/lib/enricher"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/fence"
	"github.com/AtomiCloud/nitrite.tin/system/ready"
	"github.com/AtomiCloud/nitrite.tin/system/shutdown"
	"github.com/AtomiCloud/nitrite.tin/system/telemetry"
	"github.com/google/uuid"
	"github.com/urfave/cli/v2"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func main() {

	// Setup

	landscape := os.Getenv("LANDSCAPE")
	if landscape == "" {
		landscape = "lapras"
	}
	baseConfig := os.Getenv("BASE_CONFIG")
	if baseConfig == "" {
		baseConfig = "./config/app"
	}

	loader := config.Loader{
		Landscape:  landscape,
		BaseConfig: baseConfig,
	}

	cfg, cfgErr := loader.Load()
	if cfgErr != nil {
		panic(cfgErr)
	}

	metricConfigurator := telemetry.MetricConfigurator{Cfg: cfg.Otel.Metric}
	traceConfigurator := telemetry.TraceConfigurator{Cfg: cfg.Otel.Trace}
	otelConfigurator := telemetry.OtelConfigurator{
		App:    cfg.App,
		Otel:   cfg.Otel,
		Trace:  traceConfigurator,
		Metric: metricConfigurator,
	}
	logFactory := telemetry.LoggerFactory{
		Cfg: cfg.Otel.Log,
	}
	logger, loggerErr := logFactory.Get()
	if loggerErr != nil {
		panic(loggerErr)
	}

	cfgApp := cfg.App

	config.ApplyAuthEnv(&cfg.Auth.Logto, nil)
	cred, authErr := auth.NewCredentialsProvider(cfg.Auth.Logto)
	if authErr != nil {
		panic(authErr)
	}
	if auth.IsDisabled(cred) {
		logger.Warn().Msg("M2M auth disabled: auth.logto.clientId or clientSecret is empty (NITRITE_AUTH__CLIENT_ID/_CLIENT_SECRET); Logto is never called and modules that need zinc stay idle")
	}

	psm := fmt.Sprintf("%s.%s.%s", cfgApp.Platform, cfgApp.Service, cfgApp.Module)
	ps := fmt.Sprintf("%s.%s", cfgApp.Platform, cfgApp.Service)

	loc, err := time.LoadLocation("Asia/Singapore")
	if err != nil {
		logger.Error().Err(err).Msg("Failed to load location")
		panic(err)
	}

	state := cmds.State{
		Landscape:        landscape,
		Config:           cfg,
		OtelConfigurator: &otelConfigurator,
		Logger:           &logger,
		Credential:       cred,
		Psm:              psm,
		Ps:               ps,
		Location:         loc,
	}

	// readiness is marked by each command after init; cleared first thing when termination starts
	state.Ready = ready.NewGate(os.Getenv(ready.EnvFile))
	state.Closers.OnStop(func() { _ = state.Ready.Stop() })

	app := &cli.App{
		Name: "nitrite-tin",
		// fail closed before any command starts: local effect fence, then the cache clients it needs
		Before: func(c *cli.Context) error {
			command := c.Args().First()
			if err := fence.Check(landscape, command, cfg, cmds.RequiredCaches[command], os.Getenv); err != nil {
				return err
			}
			if command == "buyer" {
				if err := cfg.ValidateBuyerContact(); err != nil {
					return err
				}
			}
			if cmds.EnricherLoginCommands[command] {
				if err := cfg.ValidateEnricherLogin(); err != nil {
					return err
				}
			}
			return cfg.ValidateCaches(cmds.RequiredCaches[command]...)
		},
		Commands: []*cli.Command{
			{
				Name:   "ktmb-cost-backfill",
				Action: state.KtmbCostBackfill,
				Flags: []cli.Flag{
					&cli.StringFlag{
						Name:    "status",
						Value:   "completed",
						Usage:   "booking status whose purchase cost is backfilled: completed or terminated",
						EnvVars: []string{"KTMB_COST_BACKFILL_STATUS"},
					},
					&cli.BoolFlag{
						Name:    "refund",
						Usage:   "probe and backfill exact refunds for terminated bookings",
						EnvVars: []string{"KTMB_COST_BACKFILL_REFUND"},
					},
					&cli.BoolFlag{
						Name:    "dry-run",
						Usage:   "fetch and log KTMB costs or refunds without updating zinc",
						EnvVars: []string{"KTMB_COST_BACKFILL_DRY_RUN"},
					},
					&cli.IntFlag{
						Name:    "max",
						Value:   200,
						Usage:   "maximum number of missing bookings to process",
						EnvVars: []string{"KTMB_COST_BACKFILL_MAX"},
					},
					&cli.IntFlag{
						Name:    "page-size",
						Value:   50,
						Usage:   "number of missing bookings requested per zinc page",
						EnvVars: []string{"KTMB_COST_BACKFILL_PAGE_SIZE"},
					},
				},
			},
			{
				Name:   "spawner",
				Action: state.Spawner,
			},
			{
				Name:   "prober",
				Action: state.Prober,
				Flags: []cli.Flag{
					&cli.StringFlag{Name: "data", Aliases: []string{"d"}, Required: true},
					&cli.IntFlag{Name: "interval", Aliases: []string{"i"}, Required: true},
					&cli.Int64Flag{Name: "epoch", Required: true},
					&cli.StringFlag{Name: "job", Required: true},
				},
			},
			{
				Name:   "cdc",
				Action: state.Cdc,
			},
			{
				Name:   "poller",
				Action: state.Poller,
			},
			{
				Name:   "enricher",
				Action: state.Enricher,
			},
			{
				Name:   "loginer",
				Action: state.Loginer,
			},
			{
				Name:   "reserver",
				Action: state.Reserver,
			},
			{
				Name:   "buyer",
				Action: state.Buyer,
			},
			{
				Name:   "terminator",
				Action: state.Terminator,
			},
			{
				Name:   "recoverer",
				Action: state.Recoverer,
			},
			{
				Name:   "recover",
				Action: state.Recover,
			},
			{
				Name:   "withdrawer",
				Action: state.Withdrawer,
			},
			{
				Name:   "print-ticket",
				Action: state.PrintTicket,
			},
			{
				Name: "manual-buy",
				Action: func(context *cli.Context) error {
					buyerCfg := state.Config.Buyer
					endpoint := fmt.Sprintf("%s://%s:%s", buyerCfg.Scheme, buyerCfg.Host, buyerCfg.Port)

					state.Logger.Info().
						Str("endpoint", endpoint).
						Msg("Starting manual buy")

					if state.AuthDisabled() {
						return auth.ErrAuthDisabled
					}
					path := context.Args()
					ticketPath := path.Get(0)
					bookingNo := path.Get(1)
					ticketNo := path.Get(2)
					bookingId := path.Get(3)

					bId, er := uuid.Parse(bookingId)
					if er != nil {
						state.Logger.Error().Err(er).Msg("Failed to parse booking id")
						return er
					}
					zClient, er := zinc.NewClient(endpoint,
						zinc.WithHTTPClient(otelhttp.DefaultClient),
						zinc.WithRequestEditorFn(state.Credential.RequestEditor()))
					buy, er := os.ReadFile(ticketPath)
					if er != nil {
						state.Logger.Error().Err(er).Msg("Failed to read ticket")
						return er
					}

					reader := bytes.NewReader(buy)
					contentType, rr, er := buyer.CreateForm(map[string]io.Reader{
						"file": reader,
					})
					if er != nil {
						state.Logger.Error().Err(er).Msg("Failed to create form")
						return er
					}

					completed, er := zClient.PostApiVVersionBookingCompleteIdWithBody(context.Context, "1.0", bId, &zinc.PostApiVVersionBookingCompleteIdParams{
						BookingNo: &bookingNo,
						TicketNo:  &ticketNo,
					}, contentType, rr)
					if er != nil {
						state.Logger.Error().Err(er).Msg("Failed to complete booking")
						return er
					}
					defer completed.Body.Close()

					body, er := io.ReadAll(completed.Body)
					if er != nil {
						state.Logger.Error().Err(er).Msg("Failed to read response body")
						return er
					}

					responseString := string(body)
					state.Logger.Info().
						Int("status", completed.StatusCode).
						Str("response", responseString).
						Msg("Completed")
					return nil
				},
			},
			{
				Name: "resend",
				Action: func(context *cli.Context) error {

					mainRedis := state.Redis("main")

					r := mainRedis.LPush(context.Context, "buyqueue", ``)
					cmd, e := r.Result()
					if e != nil {
						state.Logger.Err(e).Msg("failed to push")
						return e
					}
					state.Logger.Info().Int64("cmd", cmd).Msg("succeeded")
					return nil
				},
			},
			{
				Name: "decrypt",
				Action: func(context *cli.Context) error {
					eKey := os.Getenv("ENCRYPTION_KEY")
					encr := encryptor.NewSymEncryptor[enricher.FindStore](eKey, state.Logger)
					find, e := encr.DecryptAny(context.Args().First())
					if e != nil {
						state.Logger.Err(e).Msg("failed to decrypt")
					}
					state.Logger.Info().Any("find", find).Msg("decrypted")
					return nil
				},
			},
		},
	}

	// Termination sequence: SIGTERM/SIGINT cancels ctx (every worker consumes
	// from it), in-flight work gets the drain budget, then Redis clients close
	// and the process exits 0.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := shutdown.Run(ctx, shutdown.DefaultDrainBudget, &state.Closers, func(ctx context.Context) error {
		return app.RunContext(ctx, os.Args)
	}); err != nil {
		log.Fatal(err)
	}
}
