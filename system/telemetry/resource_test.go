package telemetry

import (
	"testing"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

func TestResourceCarriesOnlyEnvIdentityNotOriginAttributes(t *testing.T) {
	// Arrange
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "k8s.pod.uid=uid-1,k8s.pod.name=pod-1,k8s.container.name=golang-chart")
	t.Setenv("OTEL_SERVICE_NAME", "")
	o := OtelConfigurator{App: config.AppConfig{Landscape: "pichu", Platform: "nitrite", Service: "tin", Module: "buyer", Version: "1.2.3"}}

	// Act
	res, err := o.newResource()

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, kv := range res.Attributes() {
		got[string(kv.Key)] = kv.Value.Emit()
	}
	for _, k := range []string{"atomicloud.landscape", "atomicloud.platform", "atomicloud.service", "atomicloud.module", "atomicloud.version", "durian.cloud.landscape", "service.namespace"} {
		if v, ok := got[k]; ok {
			t.Errorf("app must not stamp %s (got %q)", k, v)
		}
	}
	if got["service.name"] == "nitrite.tin.buyer" {
		t.Errorf("app must not derive service.name from the PSM")
	}
	for k, want := range map[string]string{"k8s.pod.uid": "uid-1", "k8s.pod.name": "pod-1", "k8s.container.name": "golang-chart"} {
		if got[k] != want {
			t.Errorf("%s = %q, want %q", k, got[k], want)
		}
	}
}
