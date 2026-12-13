package poller

import "testing"

func TestAuthEnvReferencesSecretNeverInlines(t *testing.T) {
	env := authEnv("snatcherseal-helium")
	if len(env) != 6 {
		t.Fatalf("got %d", len(env))
	}
	for _, e := range env {
		if e.Value != "" || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
			t.Fatalf("%s must be a secretKeyRef", e.Name)
		}
		r := e.ValueFrom.SecretKeyRef
		if r.Name != "snatcherseal-helium" || r.Key != e.Name || r.Optional == nil || !*r.Optional {
			t.Fatalf("bad ref for %s: %+v", e.Name, r)
		}
	}
}
