package config

import (
	"os"
	"strconv"
)

// ApplyAuthEnv overlays the shared SNATCHERSEAL_AUTH__* variables (identical in
// tin and helium) on top of the file/ATOMI_* config. Empty variables are ignored.
//
//	SNATCHERSEAL_AUTH__TOKEN_ENDPOINT, __CLIENT_ID, __CLIENT_SECRET,
//	__RESOURCE, __SCOPES, __TIMEOUT_SECONDS
func ApplyAuthEnv(c *LogtoConfig, get func(string) string) {
	if get == nil {
		get = os.Getenv
	}
	set := func(dst *string, key string) {
		if v := get("SNATCHERSEAL_AUTH__" + key); v != "" {
			*dst = v
		}
	}
	set(&c.TokenEndpoint, "TOKEN_ENDPOINT")
	set(&c.ClientId, "CLIENT_ID")
	set(&c.ClientSecret, "CLIENT_SECRET")
	set(&c.Resource, "RESOURCE")
	set(&c.Scopes, "SCOPES")
	if v := get("SNATCHERSEAL_AUTH__TIMEOUT_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.TimeoutSeconds = n
		}
	}
}
