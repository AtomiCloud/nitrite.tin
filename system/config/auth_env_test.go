package config

import "testing"

func TestApplyAuthEnv(t *testing.T) {
	env := map[string]string{
		"NITRITE_AUTH__CLIENT_ID":       "id",
		"NITRITE_AUTH__CLIENT_SECRET":   "sec",
		"NITRITE_AUTH__TIMEOUT_SECONDS": "7",
		"NITRITE_AUTH__TOKEN_ENDPOINT":  "",
	}
	c := LogtoConfig{TokenEndpoint: "http://keep", Resource: "r"}
	ApplyAuthEnv(&c, func(k string) string { return env[k] })
	if c.ClientId != "id" || c.ClientSecret != "sec" || c.TimeoutSeconds != 7 || c.TokenEndpoint != "http://keep" || c.Resource != "r" {
		t.Fatalf("%+v", c)
	}
}
