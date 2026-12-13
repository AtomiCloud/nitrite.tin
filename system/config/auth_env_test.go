package config

import "testing"

func TestApplyAuthEnv(t *testing.T) {
	env := map[string]string{
		"SNATCHERSEAL_AUTH__CLIENT_ID":       "id",
		"SNATCHERSEAL_AUTH__CLIENT_SECRET":   "sec",
		"SNATCHERSEAL_AUTH__TIMEOUT_SECONDS": "7",
		"SNATCHERSEAL_AUTH__TOKEN_ENDPOINT":  "",
	}
	c := LogtoConfig{TokenEndpoint: "http://keep", Resource: "r"}
	ApplyAuthEnv(&c, func(k string) string { return env[k] })
	if c.ClientId != "id" || c.ClientSecret != "sec" || c.TimeoutSeconds != 7 || c.TokenEndpoint != "http://keep" || c.Resource != "r" {
		t.Fatalf("%+v", c)
	}
}
