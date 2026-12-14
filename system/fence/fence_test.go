package fence

import "testing"

func env(v string) func(string) string {
	return func(k string) string {
		if k == FixtureEnv {
			return v
		}
		return ""
	}
}

func TestEffectCommandsAreFencedInLocalLandscapes(t *testing.T) {
	const real = "https://online-api.ktmb.com.my"
	cases := map[string]struct {
		landscape, command, url, fixture string
		wantErr                          bool
	}{
		"buyer local no opt-in":      {"lapras", "buyer", real, "", true},
		"buyer local opt-in real":    {"lapras", "buyer", real, "1", true},
		"buyer local opt-in fixture": {"lapras", "buyer", "http://ktmb-fixture.local:8080", "1", false},
		"withdrawer local":           {"tauros", "withdrawer", real, "", true},
		"prober local":               {"rotom", "prober", real, "", true},
		"loopback fixture":           {"absol", "reserver", "http://127.0.0.1:9000", "1", false},
		"svc fixture":                {"lapras", "loginer", "http://ktmb.default.svc:80", "1", false},
		"lookalike host":             {"lapras", "buyer", "https://ktmb.local.evil.com", "1", true},
		"bad url":                    {"lapras", "buyer", "::", "1", true},
		"poller local ok":            {"lapras", "poller", real, "", false},
		"buyer cluster not fenced":   {"pichu", "buyer", real, "", false},
		"raichu not fenced":          {"raichu", "withdrawer", real, "", false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			getenv := env(c.fixture)

			// Act
			err := Check(c.landscape, c.command, c.url, getenv)

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, c.wantErr)
			}
		})
	}
}
