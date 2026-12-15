package poller

import (
	v1 "k8s.io/api/core/v1"
)

// authEnvVars are the shared Logto M2M variables (identical in tin and helium).
// Each maps to a key (with the configured prefix) in the helium secret; all are optional so
// a missing key falls back to the mounted config file (auth.logto.*).
var authEnvVars = []string{
	"NITRITE_AUTH__TOKEN_ENDPOINT",
	"NITRITE_AUTH__CLIENT_ID",
	"NITRITE_AUTH__CLIENT_SECRET",
	"NITRITE_AUTH__RESOURCE",
	"NITRITE_AUTH__SCOPES",
	"NITRITE_AUTH__TIMEOUT_SECONDS",
}

// authEnv builds secretKeyRef env entries for the helium Job. The env NAME is
// the NITRITE_AUTH__* variable the app reads; the secret KEY is keyPrefix+name
// (helium's chart writes HELIUM_NITRITE_AUTH__*). Secret values are referenced,
// never inlined.
func authEnv(secretName, keyPrefix string) []v1.EnvVar {
	opt := true
	out := make([]v1.EnvVar, 0, len(authEnvVars))
	for _, n := range authEnvVars {
		out = append(out, v1.EnvVar{
			Name: n,
			ValueFrom: &v1.EnvVarSource{
				SecretKeyRef: &v1.SecretKeySelector{
					LocalObjectReference: v1.LocalObjectReference{Name: secretName},
					Key:                  keyPrefix + n,
					Optional:             &opt,
				},
			},
		})
	}
	return out
}

// authSecretRef is the secret holding NITRITE_AUTH__* for helium Jobs:
// pollee.authSecretRef, defaulting to pollee.secretRef.
func (h HeliumJobCreator) authSecretRef() string {
	if h.authSecret != "" {
		return h.authSecret
	}
	return h.secretRef
}
