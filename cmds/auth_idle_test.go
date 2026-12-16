package cmds

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/auth"
	"github.com/AtomiCloud/nitrite.tin/system/ready"
	"github.com/rs/zerolog"
	"github.com/urfave/cli/v2"
)

func disabledState(t *testing.T) (*State, string) {
	t.Helper()
	logger := zerolog.New(io.Discard)
	file := filepath.Join(t.TempDir(), "ready")
	// Config is deliberately empty: a command that got past the idle guard would
	// panic on the missing cache/endpoint config instead of returning nil.
	return &State{
		Logger:     &logger,
		Credential: auth.DisabledProvider{},
		Ready:      ready.NewGate(file),
	}, file
}

func ctxCli(ctx context.Context) *cli.Context { return &cli.Context{Context: ctx} }

type daemon struct {
	name string
	run  func(*State, *cli.Context) error
}

var zincDaemons = []daemon{
	{"buyer", (*State).Buyer},
	{"terminator", (*State).Terminator},
	{"cdc", (*State).Cdc},
	{"withdrawer", (*State).Withdrawer},
	{"recoverer", (*State).Recoverer},
}

// Every zinc-dependent daemon idles (ready, alive) until termination, builds nothing, returns nil.
func TestZincDaemonsIdleWhenAuthDisabled(t *testing.T) {
	for _, d := range zincDaemons {
		t.Run(d.name, func(t *testing.T) {
			state, readyFile := disabledState(t)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- d.run(state, ctxCli(ctx)) }()

			select {
			case err := <-done:
				t.Fatalf("daemon returned before termination: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			if _, err := os.Stat(readyFile); err != nil {
				t.Fatalf("idle daemon must be marked ready: %v", err)
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("idle daemon error on termination: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("idle daemon ignored termination")
			}
		})
	}
}

func TestOneShotCostBackfillExitsCleanlyWhenAuthDisabled(t *testing.T) {
	state, _ := disabledState(t)
	app := &cli.App{Name: "t", Flags: nil, Action: state.KtmbCostBackfill}
	if err := app.RunContext(context.Background(), []string{"t"}); err != nil {
		t.Fatalf("backfill with auth disabled: %v", err)
	}
}

func TestInteractiveRecoverFailsLoudlyWhenAuthDisabled(t *testing.T) {
	state, _ := disabledState(t)
	err := state.Recover(ctxCli(context.Background()))
	if !errors.Is(err, auth.ErrAuthDisabled) {
		t.Fatalf("recover error = %v, want ErrAuthDisabled", err)
	}
}

func TestAuthDisabledFalseForRealProvider(t *testing.T) {
	state := &State{Credential: auth.NewCredentialProvider(nil, nil)}
	if state.AuthDisabled() {
		t.Fatal("a real provider must not read as disabled")
	}
}
