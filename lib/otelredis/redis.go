package otelredis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/shutdown"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.21.0"
	"go.opentelemetry.io/otel/trace"
)

type OtelRedis struct {
	*redis.Client
}

type OtelPubSub struct {
	*redis.PubSub
	Channel string
}

type OtelRedisMessage struct {
	Message interface{}            `json:"message"`
	Context propagation.MapCarrier `json:"context"`
}

func fqdnHost(host string) string {
	if net.ParseIP(host) != nil || !strings.Contains(host, ".") || strings.HasSuffix(host, ".") {
		return host
	}

	return host + "."
}

func normalizeRedisOptions(opt *redis.Options) {
	host, port, err := net.SplitHostPort(opt.Addr)
	if err != nil {
		return
	}

	opt.Addr = net.JoinHostPort(fqdnHost(host), port)
	if opt.TLSConfig != nil {
		opt.TLSConfig.ServerName = strings.TrimSuffix(host, ".")
	}
}

// Connect builds the Redis client from the first configured endpoint. Errors
// never include the password or the endpoint URL.
func Connect(cfg config.CacheConfig) (OtelRedis, error) {
	endpoint, ok := cfg.Endpoints[0]
	if !ok || strings.TrimSpace(endpoint) == "" {
		return OtelRedis{}, errors.New("cache has no endpoint configured (endpoints.0 is required)")
	}
	if _, _, err := net.SplitHostPort(endpoint); err != nil {
		return OtelRedis{}, errors.New("cache endpoint is not a valid host:port")
	}

	scheme := "redis"
	if cfg.Ssl {
		scheme = "rediss"
	}

	ep := url.URL{Scheme: scheme, User: url.UserPassword("default", cfg.Password), Host: endpoint}
	opt, err := redis.ParseURL(ep.String())
	if err != nil {
		return OtelRedis{}, errors.New("cache endpoint configuration could not be parsed")
	}
	normalizeRedisOptions(opt)
	return OtelRedis{redis.NewClient(opt)}, nil
}

// New is Connect for startup paths: an invalid cache configuration stops the
// process before any worker consumes work.
func New(cfg config.CacheConfig) OtelRedis {
	r, err := Connect(cfg)
	if err != nil {
		panic(err)
	}
	return r
}

func (r OtelRedis) QueuePush(ctx context.Context, tracer trace.Tracer, queue string, any interface{}) (*redis.IntCmd, error) {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("queue")),
	}

	ctx, childSpan := tracer.Start(ctx, "redis queue add to "+queue, opts...)
	defer childSpan.End()

	mc := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, mc)

	message := OtelRedisMessage{
		Message: any,
		Context: mc,
	}

	messageJson, err := json.Marshal(message)
	if err != nil {
		return nil, err
	}

	childSpan.SetAttributes(attribute.String("message", string(messageJson)))

	// Return the command's own error, not a bare nil: go-redis stores execution
	// errors (connection refused, context cancel, READONLY during failover) on
	// the *IntCmd, so returning (cmd, nil) would make every LPUSH failure look
	// like a successful enqueue. The recover-queue callers (buyer pushRecover,
	// recoverer requeue) treat this queue as the sole durable store of a captured
	// ticket's identifiers, so a silently-dropped push could later drive a
	// wrongful refund (§4/§5 durability).
	cmd := r.LPush(ctx, queue, string(messageJson))
	return cmd, cmd.Err()
}

func (r OtelRedis) QueuePop(ctx context.Context, tracer trace.Tracer, queue string, handler func(ctx context.Context, message json.RawMessage) error) error {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("queue")),
	}

	propagator := otel.GetTextMapPropagator()

	result := r.BRPop(ctx, 0, queue)

	popped, err := result.Result()
	if err != nil {

		return err
	}

	val := popped[1]

	var msg OtelRedisMessage
	err = json.Unmarshal([]byte(val), &msg)
	if err != nil {
		return err
	}

	ctx = propagator.Extract(ctx, msg.Context)
	marshal, err := json.Marshal(msg.Message)
	if err != nil {
		return err
	}
	ctx, childSpan := tracer.Start(ctx, "redis read from queue: "+queue, opts...)
	defer childSpan.End()
	// the popped message is in flight: it finishes during the drain and is only
	// cancelled when the drain budget is exhausted
	ctx, inflightDone := shutdown.InFlight(ctx)
	defer inflightDone()
	return handler(ctx, marshal)
}

// QueuePopNoWait pops one message without blocking. Returns false when the
// queue is empty. Same envelope handling as QueuePop.
func (r OtelRedis) QueuePopNoWait(ctx context.Context, tracer trace.Tracer, queue string, handler func(ctx context.Context, message json.RawMessage) error) (bool, error) {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("queue")),
	}

	propagator := otel.GetTextMapPropagator()

	val, err := r.RPop(ctx, queue).Result()
	if err != nil {
		if err == redis.Nil {
			return false, nil
		}
		return false, err
	}

	var msg OtelRedisMessage
	err = json.Unmarshal([]byte(val), &msg)
	if err != nil {
		return true, err
	}

	ctx = propagator.Extract(ctx, msg.Context)
	marshal, err := json.Marshal(msg.Message)
	if err != nil {
		return true, err
	}
	ctx, childSpan := tracer.Start(ctx, "redis read from queue: "+queue, opts...)
	defer childSpan.End()
	// the popped message is in flight: it finishes during the drain and is only
	// cancelled when the drain budget is exhausted
	ctx, inflightDone := shutdown.InFlight(ctx)
	defer inflightDone()
	return true, handler(ctx, marshal)
}

func (r OtelRedis) StreamAdd(ctx context.Context, tracer trace.Tracer, stream string, any interface{}) (*redis.StringCmd, error) {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("stream")),
	}

	ctx, childSpan := tracer.Start(ctx, "redis stream add to "+stream, opts...)
	defer childSpan.End()

	mc := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, mc)

	messageJson, err := json.Marshal(any)
	if err != nil {
		return nil, err
	}
	contextJson, err := json.Marshal(mc)
	if err != nil {
		return nil, err
	}

	childSpan.SetAttributes(attribute.String("message", string(messageJson)))
	childSpan.SetAttributes(attribute.String("context", string(contextJson)))

	return r.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,

		MaxLen: 50,
		Values: map[string]interface{}{
			"message": messageJson,
			"context": contextJson,
		},
	}), nil
}

func (r OtelRedis) StreamRead(ctx context.Context, tracer trace.Tracer, stream string, handler func(ctx context.Context, message json.RawMessage) error) error {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("stream")),
	}

	propagator := otel.GetTextMapPropagator()

	result := r.XRead(ctx, &redis.XReadArgs{
		Streams: []string{stream, "0"},
		Count:   0,
		Block:   0,
	})

	streams, err := result.Result()
	if err != nil {
		return err
	}
	values := streams[0].Messages[0].Values
	msgJson := fmt.Sprintf("%v", values["message"])
	mcJson := fmt.Sprintf("%v", values["context"])

	var msg json.RawMessage
	err = json.Unmarshal([]byte(msgJson), &msg)
	if err != nil {
		return err
	}
	var mc propagation.MapCarrier
	err = json.Unmarshal([]byte(mcJson), &mc)
	if err != nil {
		return err
	}

	ctx = propagator.Extract(ctx, mc)
	ctx, childSpan := tracer.Start(ctx, "redis read from stream: "+stream, opts...)
	defer childSpan.End()
	marshal, err := json.Marshal(msg)
	return handler(ctx, marshal)
}

func (r OtelRedis) StreamGroupRead(ctx context.Context, tracer trace.Tracer, stream string, groupId, consumerId string, handler func(ctx context.Context, message json.RawMessage) error) error {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("stream")),
	}

	propagator := otel.GetTextMapPropagator()

	result := r.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    groupId,
		Consumer: consumerId,
		Streams:  []string{stream, ">"},
		Count:    1,
		Block:    0,
		NoAck:    false,
	})

	streams, err := result.Result()
	if err != nil {
		return err
	}
	values := streams[0].Messages[0].Values
	msgJson := fmt.Sprintf("%v", values["message"])
	mcJson := fmt.Sprintf("%v", values["context"])

	var msg json.RawMessage
	err = json.Unmarshal([]byte(msgJson), &msg)
	if err != nil {
		return err
	}
	var mc propagation.MapCarrier
	err = json.Unmarshal([]byte(mcJson), &mc)
	if err != nil {
		return err
	}
	ctx = propagator.Extract(ctx, mc)
	ctx, childSpan := tracer.Start(ctx, "redis read from stream: "+stream, opts...)
	defer childSpan.End()
	childSpan.SetAttributes(attribute.String("redis.consumer.group", groupId), attribute.String("redis.consumer.id", consumerId))
	return handler(ctx, msg)
}

func (r OtelRedis) Pub(ctx context.Context, tracer trace.Tracer, logger zerolog.Logger, channel string, any interface{}) (*redis.IntCmd, error) {

	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("pubsub")),
	}

	ctx, childSpan := tracer.Start(ctx, "redis publish to "+channel, opts...)
	defer childSpan.End()

	logger.Info().Ctx(ctx).Msg("Publishing to " + channel)

	mc := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, mc)
	message := OtelRedisMessage{
		Message: any,
		Context: mc,
	}

	logger.Info().Ctx(ctx).Msg("Marshaling JSON...")
	marshal, err := json.Marshal(message)
	if err != nil {
		return nil, err
	}
	childSpan.SetAttributes(attribute.String("message", string(marshal)))
	return r.Publish(ctx, channel, string(marshal)), nil
}

func (r OtelRedis) Sub(ctx context.Context, channel string) OtelPubSub {
	ps := r.Subscribe(ctx, channel)
	return OtelPubSub{ps, channel}
}

func (ps OtelPubSub) Recv(ctx context.Context, tracer trace.Tracer, handler func(ctx context.Context, message json.RawMessage) error) error {

	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("pubsub")),
	}

	propagator := otel.GetTextMapPropagator()

	message, err := ps.ReceiveMessage(ctx)
	if err != nil {
		return err
	}
	var msg OtelRedisMessage
	err = json.Unmarshal([]byte(message.Payload), &msg)
	if err != nil {
		return err
	}
	ctx = propagator.Extract(ctx, msg.Context)

	marshal, err := json.Marshal(msg.Message)
	if err != nil {
		return err
	}

	ctx, childSpan := tracer.Start(ctx, "redis receiving message from "+ps.Channel, opts...)
	defer childSpan.End()
	return handler(ctx, marshal)
}

// QueueClaim is the reliable counterpart of QueuePop: it moves the next message
// ATOMICALLY from queue to the processing list (BLMOVE) instead of deleting it, runs
// the handler, and only then removes it from processing. A handler error puts the
// message back at the tail of the queue (atomically), and a crash leaves it in
// processing for QueueRecover, so a job is never lost between the pop and its work.
func (r OtelRedis) QueueClaim(ctx context.Context, tracer trace.Tracer, queue, processing string, handler func(ctx context.Context, message json.RawMessage) error) error {
	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(semconv.MessagingSystemKey.String("queue")),
	}
	val, err := r.BLMove(ctx, queue, processing, "RIGHT", "LEFT", 0).Result()
	if err != nil {
		return err
	}
	// settle the claimed message even when ctx is cancelled by the shutdown
	settle := func(requeue bool) {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimSettleTimeout)
		defer cancel()
		pipe := r.TxPipeline()
		pipe.LRem(sctx, processing, 1, val)
		if requeue {
			pipe.LPush(sctx, queue, val)
		}
		_, _ = pipe.Exec(sctx)
	}

	var msg OtelRedisMessage
	if err := json.Unmarshal([]byte(val), &msg); err != nil {
		settle(false) // a poison message must not loop forever
		return fmt.Errorf("malformed queue message dropped: %w", err)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, msg.Context)
	marshal, err := json.Marshal(msg.Message)
	if err != nil {
		settle(false)
		return fmt.Errorf("malformed queue message dropped: %w", err)
	}
	ctx, childSpan := tracer.Start(ctx, "redis claim from queue: "+queue, opts...)
	defer childSpan.End()
	ctx, inflightDone := shutdown.InFlight(ctx)
	defer inflightDone()
	if herr := handler(ctx, marshal); herr != nil {
		settle(true)
		return herr
	}
	settle(false)
	return nil
}

// QueueRecover moves every message left in the processing list (claimed by a process
// that died) back to the queue. Call it once at start, before consuming.
func (r OtelRedis) QueueRecover(ctx context.Context, queue, processing string) (int, error) {
	n := 0
	for {
		_, err := r.LMove(ctx, processing, queue, "RIGHT", "LEFT").Result()
		if errors.Is(err, redis.Nil) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		n++
	}
}

var claimSettleTimeout = 5 * time.Second
