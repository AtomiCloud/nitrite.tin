package cmds

import (
	"context"
	"sync"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/auth"
	"github.com/AtomiCloud/nitrite.tin/lib/otelredis"
	"github.com/AtomiCloud/nitrite.tin/system/config"
	"github.com/AtomiCloud/nitrite.tin/system/shutdown"
	"github.com/AtomiCloud/nitrite.tin/system/telemetry"
	"github.com/rs/zerolog"
)

type State struct {
	Landscape        string
	Config           config.RootConfig
	OtelConfigurator *telemetry.OtelConfigurator
	Logger           *zerolog.Logger
	Credential       auth.CredentialsProvider
	Location         *time.Location
	Psm              string
	Ps               string

	// Closers is released by the composition root after the drain.
	Closers shutdown.Registry
	mu      sync.Mutex
}

// Redis builds the named cache client and registers it for the termination sequence.
func (state *State) Redis(name string) otelredis.OtelRedis {
	r := otelredis.New(state.Config.Cache[name])
	state.mu.Lock()
	defer state.mu.Unlock()
	state.Closers.Add(func(context.Context) error { return r.Close() })
	return r
}
