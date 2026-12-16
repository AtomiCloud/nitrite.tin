package cmds

import (
	"os"
	"strings"
	"testing"
)

func has(list []string, name string) bool {
	for _, n := range list {
		if n == name {
			return true
		}
	}
	return false
}

// every key whose loss changes a seat or money decision lives on STATE: the commands
// that own such keys must require it, and the buyer must not even open the
// cache-mode MAIN
func TestDurableStateCommandsRequireTheStateCache(t *testing.T) {
	for _, cmd := range []string{"buyer", "recoverer", "recover", "prober"} {
		if !has(RequiredCaches[cmd], "state") {
			t.Errorf("%s must require the STATE cache: %v", cmd, RequiredCaches[cmd])
		}
	}
	if has(RequiredCaches["buyer"], "main") {
		t.Error("the buyer keeps nothing durable on the evicting MAIN cache and needs no handle to it")
	}
}

func TestSettingsDeclareTheStateCacheWithItsDefaultEndpoint(t *testing.T) {
	for _, f := range []string{"../config/app/settings.yaml", "../infra/consumer_chart/app/settings.yaml"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		s := string(raw)
		if !strings.Contains(s, "  STATE:") || !strings.Contains(s, "tin-statecache:6379") {
			t.Errorf("%s must declare cache.STATE with the tin-statecache:6379 default", f)
		}
	}
}

// the terminator records confirmed cancellations on the non-evicting STATE cache
func TestTerminatorRequiresTheStateCache(t *testing.T) {
	if !has(RequiredCaches["terminator"], "state") {
		t.Errorf("terminator must require the STATE cache: %v", RequiredCaches["terminator"])
	}
}
