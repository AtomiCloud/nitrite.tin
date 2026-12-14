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
			cfg := RootConfig{Cache: map[string]CacheConfig{"MAIN": {Password: "hunter2", Endpoints: c.endpoints}}}

			// Act
			err := cfg.Validate()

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
