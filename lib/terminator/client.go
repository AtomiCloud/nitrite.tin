package terminator

import (
	"context"
	"encoding/json"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/telemetry"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"math"
	"time"
)

type Client struct {
	terminator       *Terminator
	redis            *otelredis.OtelRedis
	otelConfigurator *telemetry.OtelConfigurator
	config           config.TerminatorConfig
	logger           *zerolog.Logger
	psm              string
}

var baseDelay = 1 * time.Second

func New(terminator *Terminator, redis *otelredis.OtelRedis, otelConfigurator *telemetry.OtelConfigurator,
	config config.TerminatorConfig,
	logger *zerolog.Logger,
	psm string) *Client {
	return &Client{
		terminator:       terminator,
		redis:            redis,
		otelConfigurator: otelConfigurator,
		config:           config,
		logger:           logger,
		psm:              psm,
	}
}

// confirmRetryEvery is how often unacknowledged cancellation reports are retried
var confirmRetryEvery = 30 * time.Second

// drainConfirmations retries recorded cancellation reports until ctx ends. It only
// reports; it never touches KTMB.
func (c *Client) drainConfirmations(ctx context.Context) {
	c.terminator.DrainConfirmations(ctx)
	tick := time.NewTicker(confirmRetryEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.terminator.DrainConfirmations(ctx)
		}
	}
}

// processingQueue is the reliable-queue list a claimed job sits in until it is handled
func (c *Client) processingQueue() string { return c.config.QueueName + ":processing" }

func (c *Client) Start(ctx context.Context) error {
	maxCounter := c.config.BackoffLimit
	// jobs a previous process claimed and died on go back to the queue: handling one is
	// idempotent (the durable record dedupes it and reconciles from KTMB)
	if n, err := c.redis.QueueRecover(ctx, c.config.QueueName, c.processingQueue()); err != nil {
		c.logger.Error().Err(err).Msg("Failed to recover claimed terminator jobs")
	} else if n > 0 {
		c.logger.Warn().Int("jobs", n).Msg("Re-queued terminator jobs left claimed by a previous process")
	}
	go c.drainConfirmations(ctx)

	errorCounter := 0

	for {
		shouldExit, err := c.loop(ctx)
		if err != nil {
			if errorCounter >= maxCounter {
				c.logger.Error().Err(err).Msg("Failed all backoff attempts, exiting...")
				return err
			}
			secRetry := math.Pow(2, float64(errorCounter))
			c.logger.Info().Msgf("Retrying operation in %f seconds", secRetry)
			delay := time.Duration(secRetry) * baseDelay
			time.Sleep(delay)
			errorCounter++
		} else {
			errorCounter = 0
		}
		if shouldExit {
			break
		}
	}
	return nil
}

func (c *Client) loop(ctx context.Context) (bool, error) {
	shutdown, err := c.otelConfigurator.Configure(ctx)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to configure telemetry")
		return true, err
	}
	defer func() {
		deferErr := telemetry.Flush(ctx, shutdown)
		if deferErr != nil {
			panic(deferErr)
		}
	}()

	tracer := otel.Tracer(c.psm)

	c.logger.Info().Ctx(ctx).Str("queue", c.config.QueueName).Msg("Terminator waiting for zinc message...")
	err = c.redis.QueueClaim(ctx, tracer, c.config.QueueName, c.processingQueue(), func(ctx context.Context, message json.RawMessage) error {
		c.logger.Info().Ctx(ctx).Msg("Terminator received zinc emitted termination")
		var termMessage BookingTermination
		e := json.Unmarshal(message, &termMessage)
		if e != nil {
			// a message that can never be read must not be retried forever
			c.logger.Error().Err(e).Msg("Dropping an unreadable zinc emitted termination")
			return nil
		}

		c.logger.Info().Any("termination", termMessage).Ctx(ctx).Msg("Termination message")
		er := c.terminator.Terminate(ctx, termMessage)
		if er != nil {
			c.logger.Error().Err(er).Msg("Failed to terminate")
			return er
		}
		return nil
	})
	if err != nil {
		c.logger.Error().
			Err(err).
			Msg("Failed to read from redis list in terminator (from zinc)")
		return false, err
	}
	return false, nil
}
