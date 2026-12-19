package config

type RootConfig struct {
	ErrorPortal ErrorPortalConfig
	Cache       map[string]CacheConfig
	App         AppConfig
	Otel        OtelConfig
	Cdc         CdcConfig
	Stream      StreamConfig
	Auth        AuthConfig
	Poller      PollerConfig
	Prober      ProberConfig
	Reserver    ReserverConfig
	Encryptor   EncryptorConfig
	Enricher    EnricherConfig
	Ktmb        KtmbConfig
	Buyer       BuyerConfig
	Terminator  TerminatorConfig
	Recoverer   RecovererConfig
	Withdrawer  WithdrawerConfig
	Buffer      BufferConfig
	Pool        PoolConfig
}

// Credential is a single KTMB account login.
type Credential struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// Pool Config (multi-account userData pool for helium pollee jobs).
// Separate from the reserver/enricher single-session loginer.
type PoolConfig struct {
	// Logins is a JSON array of {email,password}; supplied as one secret via
	// ATOMI_POOL__LOGINS (Viper cannot auto-bind a list-of-structs from env).
	Logins string
	// Key is the Redis HASH (field=email, value=encrypted userData) holding the pool.
	Key string
}

// Buffer Config
type BufferConfig struct {
	// Number of minutes before reserver and poller stops working
	Closing int
}

// Buyer Config
type BuyerConfig struct {
	// PayEnabled is the second, independent buy fence: the buyer worker may be
	// running (chart buyer.enabled) and the landscape fence satisfied, yet no
	// money moves unless this is explicitly true. Default false. It is checked
	// immediately before the KTMB Pay call.
	PayEnabled    bool
	BackoffLimit  int
	ContactNumber string

	SleepBuffer int

	Scheme string
	Host   string
	Port   string

	// CompleteRetries is how many times the buyer retries reporting a captured
	// ticket to zinc before parking the booking for recovery
	CompleteRetries int
	// ParkRetries is how many times the buyer retries each parking step (the
	// recover-queue push and the Buying -> Recovering transition); the queue
	// push is the sole durable store of a captured ticket's identifiers
	ParkRetries int
	// ConflictPatterns are case-insensitive substrings of KTMB SetPassenger
	// error messages that mean "this passenger already holds a ticket"
	ConflictPatterns []string
	// RevertPatterns are case-insensitive substrings of KTMB error messages that
	// mean the buy failed for a transient reason that captured NO ticket (e.g.
	// "wallet balance is insufficient" at Pay). The buyer reverts these bookings
	// Buying -> Pending so the pipeline retries them once the condition clears,
	// instead of stranding them in Buying.
	RevertPatterns []string
	// WalletLowHoldMinutes is how long the "KTMB wallet is low" hold flag
	// (lib/walletlow) stays up after the latest RevertPatterns refusal. While
	// it is up the recoverer holds bookings instead of refunding them as
	// Duplicate. Must be > 0.
	WalletLowHoldMinutes int
	// MaxCardOffersPerSeat caps how many card bookings one held seat is offered
	// to (declined 402 / unknown 409 -> next booking) before it is released.
	// 0 = 3.
	MaxCardOffersPerSeat int
	// CardOfferBudgetSeconds caps the time from popping a seat to the last card
	// offer for it; past it the seat is released. 0 = 30.
	CardOfferBudgetSeconds int
	// MaxSeatAgeForCardSeconds: a seat older than this (from reservedAt) is
	// released instead of being offered to another card booking. 0 = 120.
	MaxSeatAgeForCardSeconds int
	// ZincCallTimeoutSeconds bounds each zinc call of the offer loop. 0 = 15.
	ZincCallTimeoutSeconds int
	// PendingReleaseQueue is the Redis list of seat releases KTMB could not
	// confirm before shutdown; the buyer retries them. Empty = buyer-pending-release.
	PendingReleaseQueue string
	// PassOfferedIds sends the already-offered booking ids to GET reserve as
	// repeated exclude=<id> params (zinc PR 18). Keep on once zinc ships it.
	PassOfferedIds bool
	// SlotAware turns on multi-slot booking support (docs/plans/multi-slot-booking.md
	// in nitrite.zinc). Default false = today's calls byte for byte. When true tin still
	// stays in old behaviour (feature rows released) until zinc's
	// GET Booking/machine/capabilities reports multiSlot AND payFence.
	SlotAware bool
}

// Terminator Config
type TerminatorConfig struct {
	BackoffLimit int
	QueueName    string
	// ActiveStatuses / CancelledStatuses are KTMB's ticket status keys or labels that
	// mean "active" and "cancelled/refunded" (exact, case-insensitive). A ticket in any
	// other status is ambiguous: alerted and retried, never cancelled or confirmed.
	ActiveStatuses    []string
	CancelledStatuses []string
}

// Recoverer Config
type RecovererConfig struct {
	QueueName string
	// DrainCron is how often the recover queue is drained (robfig/cron syntax,
	// e.g. '@every 15m') — the fast path for freshly-parked bookings.
	DrainCron string
	// SweepCron is how often zinc is reconciled for Recovering bookings whose
	// queue item was lost (e.g. '@every 1h'); each sweep also drains first.
	SweepCron string
	// MaxAttempts is how many drain cycles an item may fail before it is
	// parked as RequireManualIntervention
	MaxAttempts int
	// CheckQueueName is the stream-cache list zinc pushes admin "check our
	// KTMB account" requests to; the recoverer answers each one read-only
	// (same scan as a recovery, never a transition) between drain ticks.
	CheckQueueName string
	// RepairEnable turns on the missing-ticket repair sweep: each sweep tick
	// also lists Completed bookings whose ticket file is missing and restores
	// them by re-downloading the PDF from KTMB and re-attaching it to zinc.
	// Read-mostly and idempotent.
	RepairEnable bool
	// RepairLimit bounds how many missing-ticket bookings one repair sweep
	// processes (a single zinc page; leftovers are picked up next sweep).
	RepairLimit int
	// UncertainGraceMinutes: a booking parked after a Pay/Complete whose outcome
	// was unknown is never recycled before this long has passed. 0 = 60.
	UncertainGraceMinutes int
	// StuckBuyingMinutes: the sweep also reconciles bookings stuck in Buying for
	// at least this long (a buyer that paid but could not park). 0 = 15.
	StuckBuyingMinutes int
	// RepairNotFoundPatterns are case-insensitive substrings of KTMB
	// PrintTicket error messages that DEFINITIVELY mean the booking/ticket is
	// unknown to KTMB (same matching style as Buyer.ConflictPatterns). A match
	// parks the booking as RequireManualIntervention; any other error is
	// treated as transient and retried next sweep. An empty list never parks.
	RepairNotFoundPatterns []string
	// FeatureQueueName is the base name of the leased queue for multi-slot / party
	// ("feature") recover items (docs/plans/multi-slot-booking.md §5). Empty =
	// recover-feature.
	FeatureQueueName string
	// FeatureMaxAttempts is the retry budget of one feature recover item (failed
	// passes and reclaimed dead claims) before it is dead-lettered with an alert.
	// 0 = MaxAttempts.
	FeatureMaxAttempts int
	// FeatureLeaseSeconds is how long a worker's claim on a feature item lasts
	// between heartbeats; an expired claim is reclaimed. 0 = 120.
	FeatureLeaseSeconds int
}

// Withdrawer Config
type WithdrawerConfig struct {
	// ApproveEnable is the deploy-level killswitch for the approve sweep.
	// Two-gate model: this static flag AND zinc's runtime sweepEnabled setting
	// (admin-flippable in the zinc UI) must both be on for a sweep tick to
	// run. When false, Pending withdrawals are never auto-approved — each pays
	// out only when a human clicks approve in zinc, regardless of the zinc
	// setting — while the reconcile sweep keeps running so in-flight
	// Processing payouts still settle.
	ApproveEnable bool
	// Cron is when Pending withdrawals are swept and approved. robfig/cron v1
	// syntax with a leading SECONDS field (6 fields, dow optional), evaluated
	// in UTC — e.g. '0 0 0 * * *' for every day at 00:00 UTC.
	Cron string
	// ReconcileCron is when Processing withdrawals are swept and reconciled
	// against Airwallex via zinc's reconcile endpoint. Same robfig/cron v1
	// syntax as Cron, evaluated in UTC — e.g. '0 0 */6 * * *' for every 6
	// hours at 00/06/12/18 UTC.
	ReconcileCron string
	// Limit is the page size used when listing Pending withdrawals from zinc
	Limit int
}

// KTMB Config
type KtmbConfig struct {
	ApiUrl           string
	AppUrl           string
	RequestSignature string
	LoginKey         string
	Proxy            *string

	// WarmPoolSize is the number of KTMB connections kept warm per host (and the
	// per-host idle pool size). 0 disables the warmer + DNS cache entirely
	// (plain pooled client). Set this only where latency matters (the reserver).
	WarmPoolSize int
	// WarmIntervalMs is how often the warmer re-pings to keep connections hot
	// (default 30000 when WarmPoolSize > 0).
	WarmIntervalMs int
	// DnsRefreshMs is how often the background resolver re-resolves KTMB hosts
	// (default 60000 when WarmPoolSize > 0).
	DnsRefreshMs int
}

// Auth Config
type AuthConfig struct {
	Logto LogtoConfig
}

// LogtoConfig is the OAuth2 client_credentials (M2M) setup against Logto.
type LogtoConfig struct {
	TokenEndpoint  string
	ClientId       string
	ClientSecret   string
	Resource       string
	Scopes         string
	TimeoutSeconds int
}

// Encryptor
type EncryptorConfig struct {
	Key string
}

// Reserver
type ReserverConfig struct {
	Group                  string
	BackoffLimit           int
	NormalConcurrency      int
	MaintenanceConcurrency int
	NormalAttempts         int
	MaintenanceAttempts    int
}

// Enricher
type EnricherConfig struct {
	Group        string
	BackoffLimit int

	Email    string
	Password string

	UserDataKey string
	StoreKey    string

	// Delay is the pause (in milliseconds) between launching each per-slot
	// enrichment request. With X-Real-IP rotation defeating the rate limiter
	// this can be ~1ms; it was 16000 (16s) before rotation existed.
	Delay int
}

// Poller
type PollerConfig struct {
	Group        string
	BackoffLimit int

	// ShardSize is the max number of streams (date-direction targets) per helium
	// pod. Targets are chunked into groups of this size, one pod per chunk.
	// <= 0 means no sharding (all targets in a single pod).
	ShardSize int

	// MaxStreams caps the total streams (date-direction targets) polled per run:
	// targets are sorted by date ascending and the first MaxStreams are kept
	// (e.g. 42 = ~3 weeks across both directions). <= 0 means no cap.
	MaxStreams int

	// BoostKey is the LIVE-redis key helium's schedule updater writes when KTMB
	// releases new dates: JSON {"dates": {"dd-mm-yyyy": <unix expiry>}}.
	// Targets on those dates are watched on top of the MaxStreams window until
	// they expire, so a new month is watched the moment it opens.
	BoostKey string

	// MaxBoostStreams caps the extra (released-date) targets added on top of
	// MaxStreams. <= 0 disables the release boost.
	MaxBoostStreams int

	// Light-power level for every date beyond the window that is not boosted:
	// LightDelay is the per-stream inter-poll delay (ms), LightShardSize the
	// streams per pod, MaxLightStreams the cap (<= 0 disables the light level).
	LightDelay      int
	LightShardSize  int
	MaxLightStreams int

	// GenerationKey / MinGenerationSeconds dedupe watcher generations across
	// triggers and replicas: the same target set is spawned at most once per
	// MinGenerationSeconds. 0 disables it.
	GenerationKey        string
	MinGenerationSeconds int

	Pollee PolleeConfig
}

// Prober configures the probe-by-reserving fleet. The spawner uses the epoch,
// sharding and fanout fields; each short-lived prober Job uses the remaining
// fields. DryRun must remain enabled until the KTMB response patterns have been
// validated in the target landscape.
type ProberConfig struct {
	EpochMinutes            int
	JobMinutes              int
	JobCpu                  string
	JobMemory               string
	SlotsPerJob             int
	Fanout                  int
	PaceMs                  int
	DryRun                  bool
	ErrorLimit              int
	ErrorBackoffMs          int
	ReleaseDrainLimit       int
	ReleaseDrainBudgetMs    int
	ReleaseTerminalPatterns []string

	SoldOutPatterns   []string
	StaleDataPatterns []string
	SessionPatterns   []string
	RateLimitPatterns []string
}

type PolleeConfig struct {
	Namespace string
	Image     string
	Version   string
	SecretRef string
	// AuthSecretRef optionally names a different secret for NITRITE_AUTH__* (default SecretRef)
	AuthSecretRef string
	// AuthKeyPrefix is prepended to each NITRITE_AUTH__* name to form the SECRET KEY
	// read from the auth secret (the env var name in the Job stays NITRITE_AUTH__*).
	// helium's platform secret materialises keys as HELIUM_<KEY>, so the default is
	// "HELIUM_" (config/app/settings.yaml). Empty means unprefixed keys.
	AuthKeyPrefix string
	ConfigRef     string
}

// Stream
type StreamConfig struct {
	Cdc      string
	Update   string
	Enrich   string
	Reserver string
}

// Cdc
type CdcConfig struct {
	Group string

	BackoffLimit int

	Scheme string
	Host   string
	Port   string

	Parallelism int
}

// Cache
type CacheConfig struct {
	Password  string
	Ssl       bool
	Endpoints map[int]string
}

// App
type AppConfig struct {
	Landscape string
	Platform  string
	Service   string
	Module    string
	Version   string
}

type OtelConfig struct {
	Metric MetricConfig
	Trace  TraceConfig
	Log    LogConfig
}

// Log
type LogConfig struct {
	Zerolog ZeroLogConfig
}

type ZeroLogConfig struct {
	TimeFormat           string
	DurationFieldInteger bool
	LogLevel             string

	Stacktrace bool
	Caller     bool
	Timestamp  bool
	Pretty     bool

	Fields ZeroLogFieldConfig
}

type ZeroLogFieldConfig struct {
	Caller     *string `mapstructure:",omitempty"`
	Timestamp  *string `mapstructure:",omitempty"`
	Error      *string `mapstructure:",omitempty"`
	ErrorStack *string `mapstructure:",omitempty"`
	Level      *string `mapstructure:",omitempty"`
	Message    *string `mapstructure:",omitempty"`
	TraceId    *string `mapstructure:",omitempty"`
	SpanId     *string `mapstructure:",omitempty"`
}

// Trace
type TraceConfig struct {
	Enable    bool
	Processor TraceProcessorConfig
	Exporter  TraceExporterConfig
}

type TraceProcessorConfig struct {
	ProcessorType        string                     // Sync or Batch
	BatchProcessorConfig *TraceBatchProcessorConfig `mapstructure:",omitempty"`
}

type TraceBatchProcessorConfig struct {
	BatchTimeout  *int  `mapstructure:",omitempty"`
	ExportTimeout *int  `mapstructure:",omitempty"`
	Blocking      *bool `mapstructure:",omitempty"`
	BatchSize     *int  `mapstructure:",omitempty"`
	QueueSize     *int  `mapstructure:",omitempty"`
}

type TraceExporterConfig struct {
	ExporterType string                      // OTLP or console
	Otlp         *TraceExporterOTLPConfig    `mapstructure:",omitempty"`
	Console      *TraceExporterConsoleConfig `mapstructure:",omitempty"`
}

type TraceExporterOTLPConfig struct {
	Protocol    string // GRPC or HTTP
	Endpoint    string
	Insecure    *bool              `mapstructure:",omitempty"`
	Headers     *map[string]string `mapstructure:",omitempty"`
	Compression *string            `mapstructure:",omitempty"` // None or gzip
	Timeout     *int               `mapstructure:",omitempty"`
}

type TraceExporterConsoleConfig struct {
	PrettyPrint *bool `mapstructure:",omitempty"`
	Timestamp   *bool `mapstructure:",omitempty"`
}

// Metric
type MetricConfig struct {
	Enable   bool
	Reader   MetricReaderConfig
	Exporter MetricExporterConfig
}

type MetricExporterConfig struct {
	ExporterType string                      // OTLP or console
	Otlp         *TraceExporterOTLPConfig    `mapstructure:",omitempty"`
	Console      *TraceExporterConsoleConfig `mapstructure:",omitempty"`
}

type MetricExporterOTLPConfig struct {
	Protocol    string // GRPC or HTTP
	Endpoint    string
	Insecure    *bool              `mapstructure:",omitempty"`
	Headers     *map[string]string `mapstructure:",omitempty"`
	Compression *string            `mapstructure:",omitempty"` // None or gzip
	Timeout     *int               `mapstructure:",omitempty"`
}

type MetricExporterConsoleConfig struct {
	PrettyPrint *bool `mapstructure:",omitempty"`
	Timestamp   *bool `mapstructure:",omitempty"`
}

type MetricReaderConfig struct {
	Interval *int `mapstructure:",omitempty"`
	Timeout  *int `mapstructure:",omitempty"`
}

// ErrorPortalConfig is the public origin of the error portal (errors-and-problems §3).
type ErrorPortalConfig struct {
	Url string
}
