package fence

import (
	"strings"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

func env(v string) func(string) string {
	return func(k string) string {
		if k == FixtureEnv {
			return v
		}
		return ""
	}
}

func fixtureCfg() config.RootConfig {
	var c config.RootConfig
	c.Ktmb.ApiUrl = "http://ktmb-fixture.local:8080"
	c.Buyer.Host = "zinc-api"
	c.Auth.Logto.TokenEndpoint = "http://localhost:3001/oidc/token"
	c.Cache = map[string]config.CacheConfig{
		"main":   {Endpoints: map[int]string{0: "zinc-maincache:6379"}},
		"stream": {Endpoints: map[int]string{0: "zinc-streamcache-master:6379"}},
	}
	return c
}

func TestEveryDependencyMustBeAFixture(t *testing.T) {
	cachesFor := func(command string) []string {
		if command == "loginer" || command == "resend" { // these open only the main cache
			return []string{"main"}
		}
		return []string{"main", "stream"}
	}
	cases := map[string]struct {
		landscape, command, fixture string
		mutate                      func(*config.RootConfig)
		wantErr                     string // substring; "" = allowed
	}{
		"all fixtures":            {"lapras", "buyer", "1", nil, ""},
		"no opt-in":               {"lapras", "buyer", "", nil, "NITRITE_EFFECTS_FIXTURE"},
		"real ktmb":               {"lapras", "buyer", "1", func(c *config.RootConfig) { c.Ktmb.ApiUrl = "https://online-api.ktmb.com.my" }, "ktmb.apiUrl"},
		"real zinc payout":        {"lapras", "withdrawer", "1", func(c *config.RootConfig) { c.Buyer.Host = "api.zinc.example.com" }, "buyer.host"},
		"withdrawer ignores ktmb": {"lapras", "withdrawer", "1", func(c *config.RootConfig) { c.Ktmb.ApiUrl = "https://online-api.ktmb.com.my" }, ""},
		"real redis": {"tauros", "reserver", "1", func(c *config.RootConfig) {
			c.Cache["main"] = config.CacheConfig{Endpoints: map[int]string{0: "redis.prod.example.com:6379"}}
		}, "cache.main"},
		"unrelated cache ignored": {"lapras", "loginer", "1", func(c *config.RootConfig) {
			c.Cache["stream"] = config.CacheConfig{Endpoints: map[int]string{0: "redis.prod.example.com:6379"}}
		}, ""},
		"real token endpoint": {"lapras", "buyer", "1", func(c *config.RootConfig) { c.Auth.Logto.TokenEndpoint = "https://auth.example.com/oidc/token" }, "tokenEndpoint"},
		"resend real queue": {"lapras", "resend", "1", func(c *config.RootConfig) {
			c.Cache["main"] = config.CacheConfig{Endpoints: map[int]string{0: "redis.prod.example.com:6379"}}
		}, "cache.main"},
		"resend needs opt-in":  {"rotom", "resend", "", nil, "NITRITE_EFFECTS_FIXTURE"},
		"resend fixture":       {"absol", "resend", "1", nil, ""},
		"lookalike host":       {"lapras", "buyer", "1", func(c *config.RootConfig) { c.Ktmb.ApiUrl = "https://ktmb.local.evil.com" }, "ktmb.apiUrl"},
		"poller not an effect": {"lapras", "poller", "", func(c *config.RootConfig) { c.Ktmb.ApiUrl = "https://online-api.ktmb.com.my" }, ""},
		"cluster landscape":    {"pichu", "buyer", "", func(c *config.RootConfig) { c.Ktmb.ApiUrl = "https://online-api.ktmb.com.my" }, ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := fixtureCfg()
			if c.mutate != nil {
				c.mutate(&cfg)
			}

			// Act
			err := Check(c.landscape, c.command, cfg, cachesFor(c.command), env(c.fixture))

			// Assert
			if c.wantErr == "" && err != nil {
				t.Fatalf("expected allowed, got %v", err)
			}
			if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("expected error containing %q, got %v", c.wantErr, err)
			}
		})
	}
}
