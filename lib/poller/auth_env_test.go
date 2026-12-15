package poller

import (
	"os"
	"strings"
	"testing"
)

func TestAuthEnvReferencesPrefixedSecretKeysNeverInlines(t *testing.T) {
	// Arrange / Act
	env := authEnv("helium", "HELIUM_")

	// Assert: env name unchanged (what the app reads), secret key prefixed (what helium writes)
	if len(env) != 6 {
		t.Fatalf("got %d", len(env))
	}
	for _, e := range env {
		if e.Value != "" || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
			t.Fatalf("%s must be a secretKeyRef", e.Name)
		}
		if !strings.HasPrefix(e.Name, "NITRITE_AUTH__") {
			t.Fatalf("env name must stay NITRITE_AUTH__*, got %s", e.Name)
		}
		r := e.ValueFrom.SecretKeyRef
		if r.Name != "helium" || r.Key != "HELIUM_"+e.Name || r.Optional == nil || !*r.Optional {
			t.Fatalf("bad ref for %s: %+v", e.Name, r)
		}
	}
}

func TestAuthEnvEmptyPrefixKeepsUnprefixedKeys(t *testing.T) {
	// Arrange / Act
	env := authEnv("s", "")

	// Assert
	for _, e := range env {
		if e.ValueFrom.SecretKeyRef.Key != e.Name {
			t.Fatalf("empty prefix must keep the name: %+v", e.ValueFrom.SecretKeyRef)
		}
	}
}

// The committed default must carry the prefix helium's chart writes, so a Job
// created with only the base settings reads keys that exist.
func TestCommittedSettingsDefaultTheHeliumKeyPrefix(t *testing.T) {
	for _, f := range []string{"../../config/app/settings.yaml", "../../infra/consumer_chart/app/settings.yaml"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "authKeyPrefix: 'HELIUM_'") {
			t.Fatalf("%s must default pollee.authKeyPrefix to HELIUM_", f)
		}
	}
}
