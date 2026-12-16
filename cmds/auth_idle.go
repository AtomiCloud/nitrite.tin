package cmds

import (
	"github.com/AtomiCloud/nitrite.tin/lib/auth"
	"github.com/urfave/cli/v2"
)

// AuthDisabled reports whether M2M auth has no credentials (Logto not
// provisioned yet), so every module that calls zinc must stay idle.
func (state *State) AuthDisabled() bool {
	return auth.IsDisabled(state.Credential)
}

// idleWithoutAuth is called first by every command that needs zinc, before it
// opens Redis or KTMB clients. When M2M auth is disabled it never builds a zinc
// client (so Logto is never called) and returns true:
//
//   - a daemon (daemon=true) is marked ready and idles until the termination
//     signal, so the rollout completes and the pod does not crash-loop;
//   - a one-shot command logs and returns immediately.
//
// The caller must return nil when this reports true.
func (state *State) idleWithoutAuth(c *cli.Context, command string, daemon bool) bool {
	if !state.AuthDisabled() {
		return false
	}
	state.Logger.Warn().Str("command", command).Bool("daemon", daemon).
		Msg("M2M auth is disabled (no Logto client id/secret): zinc is not called; module is idle")
	if daemon {
		state.MarkReady()
		<-c.Context.Done()
	}
	return true
}
