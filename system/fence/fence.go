// Package fence fails closed on commands that cause real-world effects (KTMB
// tickets and sessions, payouts) when running in a local landscape.
package fence

import (
	"errors"
	"net"
	"net/url"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// FixtureEnv must be "1" to run an effect command in a local landscape.
const FixtureEnv = "NITRITE_EFFECTS_FIXTURE"

// EffectCommands act on KTMB (tickets, sessions) or move money.
var EffectCommands = map[string]bool{
	"buyer": true, "reserver": true, "loginer": true, "prober": true, "spawner": true,
	"terminator": true, "recoverer": true, "recover": true, "ktmb-cost-backfill": true,
	"print-ticket": true, "manual-buy": true, "withdrawer": true,
}

// Check returns an error when command is an effect command, the landscape is
// local, and it is not explicitly pointed at a fixture (opt-in env plus a
// loopback/.local/.svc KTMB endpoint). Non-local landscapes are not fenced here.
func Check(landscape, command, ktmbApiURL string, getenv func(string) string) error {
	if !EffectCommands[command] || !config.IsLocalLandscape(landscape) {
		return nil
	}
	if getenv(FixtureEnv) != "1" {
		return errors.New("refusing to run effect command '" + command + "' in local landscape '" + landscape + "': set " + FixtureEnv + "=1 and point ktmb.apiUrl at a fixture")
	}
	if !isFixtureHost(ktmbApiURL) {
		return errors.New("refusing to run effect command '" + command + "' in local landscape '" + landscape + "': ktmb.apiUrl is not a fixture (loopback, *.local, *.svc or *.localhost)")
	}
	return nil
}

func isFixtureHost(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return false
	}
	h := strings.ToLower(u.Hostname())
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return h == "localhost" || strings.HasSuffix(h, ".localhost") || strings.HasSuffix(h, ".local") ||
		strings.HasSuffix(h, ".svc") || strings.HasSuffix(h, ".svc.cluster.local")
}
