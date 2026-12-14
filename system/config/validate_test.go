package config

import (
	"strings"
	"testing"
)

func TestValidateCacheEndpoints(t *testing.T) {
	cases := map[string]struct {
		endpoints map[int]string
		wantErr   bool
	}{
		"valid":   {map[int]string{0: "zinc-maincache:6379"}, false},
		"none":    {nil, false}, // absence is rejected by the Redis constructor, not the loader
		"blank":   {map[int]string{0: " "}, true},
		"no port": {map[int]string{0: "zinc-maincache"}, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := RootConfig{ErrorPortal: ErrorPortalConfig{Url: "https://errors.example.test"}, Cache: map[string]CacheConfig{"MAIN": {Password: "hunter2", Endpoints: c.endpoints}}}

			// Act
			err := cfg.Validate("pichu")

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, c.wantErr)
			}
			if err != nil && strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("error leaks the password: %v", err)
			}
		})
	}
}

func TestValidateErrorPortalOrigin(t *testing.T) {
	cases := map[string]struct {
		url       string
		landscape string
		wantErr   bool
	}{
		"https origin":    {"https://errors.example.test", "pichu", false},
		"https with port": {"https://errors.example.test:8443", "pichu", false},
		"trailing slash":  {"https://errors.example.test/", "pichu", false},
		"missing":         {"", "pichu", true},
		"blank":           {"  ", "pichu", true},
		"http in cluster": {"http://errors.example.test", "pichu", true},
		"http local":      {"http://errors.example.test", "lapras", false},
		"path prefix":     {"https://errors.example.test/docs", "pichu", true},
		"query":           {"https://errors.example.test?x=1", "pichu", true},
		"fragment":        {"https://errors.example.test#x", "pichu", true},
		"credentials":     {"https://u:p@errors.example.test", "pichu", true},
		"no host":         {"https://", "pichu", true},
		"relative":        {"errors.example.test", "pichu", true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			// Arrange
			cfg := RootConfig{ErrorPortal: ErrorPortalConfig{Url: c.url}}

			// Act
			err := cfg.Validate(c.landscape)

			// Assert
			if (err != nil) != c.wantErr {
				t.Fatalf("url=%q err=%v wantErr=%v", c.url, err, c.wantErr)
			}
		})
	}
}
