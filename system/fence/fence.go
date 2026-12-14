// Package fence fails closed on commands that cause real-world effects (KTMB
// tickets and sessions, payouts through zinc, queue writes) when running in a
// local landscape. Approval is bound to the fixtures each command actually talks
// to: KTMB, zinc, the key-value caches and the token endpoint.
package fence

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// FixtureEnv must be "1" to run an effect command in a local landscape.
const FixtureEnv = "NITRITE_EFFECTS_FIXTURE"

// Needs lists the external systems an effect command touches.
type Needs struct {
	Ktmb bool // logs into / buys from KTMB
	Zinc bool // writes bookings, wallets or payouts through zinc
}

// EffectCommands maps each effect command to what it touches. Every effect
// command also writes to the key-value caches and authenticates against the
// token endpoint, so those are always checked.
var EffectCommands = map[string]Needs{
	"buyer":              {Ktmb: true, Zinc: true},
	"reserver":           {Ktmb: true},
	"loginer":            {Ktmb: true},
	"prober":             {Ktmb: true},
	"spawner":            {Ktmb: true}, // recovers a session and looks up trips before creating jobs
	"enricher":           {Ktmb: true},
	"terminator":         {Ktmb: true, Zinc: true},
	"recoverer":          {Ktmb: true, Zinc: true},
	"recover":            {Ktmb: true, Zinc: true},
	"ktmb-cost-backfill": {Ktmb: true, Zinc: true},
	"print-ticket":       {Ktmb: true},
	"manual-buy":         {Ktmb: true, Zinc: true},
	"withdrawer":         {Zinc: true}, // payouts are approved through zinc
	"resend":             {},           // writes the buy queue
}

// Check returns an error when command is an effect command in a local
// landscape and it is not explicitly pointed at fixtures: the opt-in env, plus
// a fixture host for every system the command touches. caches are the cache
// names the command opens. Only landscapes explicitly listed as deployed are exempt; an unknown landscape is fenced (fail closed).
func Check(landscape, command string, cfg config.RootConfig, caches []string, getenv func(string) string) error {
	needs, effect := EffectCommands[command]
	if !effect || config.IsDeployedLandscape(landscape) {
		return nil
	}
	refuse := func(why string) error {
		return errors.New("refusing to run effect command '" + command + "' in local landscape '" + landscape + "': " + why)
	}
	if getenv(FixtureEnv) != "1" {
		return refuse("set " + FixtureEnv + "=1 and point every dependency at a fixture")
	}
	var bad []string
	if needs.Ktmb {
		// every transport a KTMB client can use: the api and app URLs and the proxy
		if !isFixtureURL(cfg.Ktmb.ApiUrl) {
			bad = append(bad, "ktmb.apiUrl")
		}
		if !isFixtureURL(cfg.Ktmb.AppUrl) {
			bad = append(bad, "ktmb.appUrl")
		}
		if p := cfg.Ktmb.Proxy; p != nil {
			// the transport picks one of the ;-separated entries at random: all must be fixtures
			entries := ktmb.ProxyEntries(*p)
			if len(entries) == 0 && strings.TrimSpace(*p) != "" {
				// only delimiters/whitespace: malformed, refuse rather than guess
				bad = append(bad, "ktmb.proxy (no usable entry)")
			}
			for idx, entry := range entries {
				if !isFixtureURL(entry) {
					bad = append(bad, fmt.Sprintf("ktmb.proxy[%d]", idx))
				}
			}
		}
	}
	if needs.Zinc && !isFixtureHost(cfg.Buyer.Host) {
		bad = append(bad, "buyer.host (zinc)")
	}
	if !isFixtureURL(cfg.Auth.Logto.TokenEndpoint) {
		bad = append(bad, "auth.logto.tokenEndpoint")
	}
	sorted := append([]string(nil), caches...)
	sort.Strings(sorted)
	for _, name := range sorted {
		for k, v := range cfg.Cache {
			if !strings.EqualFold(k, name) {
				continue
			}
			for idx, ep := range v.Endpoints {
				host, _, err := net.SplitHostPort(ep)
				if err != nil || !isFixtureHost(host) {
					bad = append(bad, fmt.Sprintf("cache.%s.endpoints.%d", name, idx))
				}
			}
		}
	}
	if len(bad) > 0 {
		return refuse("not a fixture (loopback, single-label cluster name, *.local, *.svc or *.localhost): " + strings.Join(bad, ", "))
	}
	return nil
}

func isFixtureURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return isFixtureHost(u.Hostname())
}

func isFixtureHost(h string) bool {
	h = strings.ToLower(strings.TrimSpace(h))
	if h == "" {
		return false
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	// a single-label name (e.g. zinc-maincache) only resolves inside the cluster
	if !strings.Contains(h, ".") {
		return true
	}
	return strings.HasSuffix(h, ".localhost") || strings.HasSuffix(h, ".local") ||
		strings.HasSuffix(h, ".svc") || strings.HasSuffix(h, ".svc.cluster.local")
}
