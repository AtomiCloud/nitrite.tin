package auth

import (
	"context"
	"errors"
	"net/http"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// ErrAuthDisabled is returned by the disabled provider: M2M auth has no
// credentials, so nothing may call zinc. It is never sent over the network.
var ErrAuthDisabled = errors.New("m2m auth is disabled: auth.logto.clientId or auth.logto.clientSecret is empty")

// DisabledProvider is the credentials provider used when no Logto M2M client is
// configured (the cluster can start before Logto exists). It holds no
// collaborators, so it can never contact Logto, and it refuses to decorate a
// request rather than letting one go out unauthenticated.
type DisabledProvider struct{}

// RequestEditor always fails with ErrAuthDisabled.
func (DisabledProvider) RequestEditor() func(ctx context.Context, req *http.Request) error {
	return func(context.Context, *http.Request) error { return ErrAuthDisabled }
}

// IsDisabled reports whether p is the disabled provider.
func IsDisabled(p CredentialsProvider) bool {
	switch p.(type) {
	case DisabledProvider, *DisabledProvider:
		return true
	}
	return false
}

// Configured reports whether both M2M client credentials are present. An empty
// id or secret (typically empty NITRITE_AUTH__CLIENT_ID/_SECRET because Logto
// is not provisioned yet) means M2M auth is off rather than a startup error.
func Configured(cfg config.LogtoConfig) bool {
	return cfg.ClientId != "" && cfg.ClientSecret != ""
}

// NewCredentialsProvider returns the Logto M2M provider when the client
// credentials are present (validating the rest of the config as before) and the
// disabled provider when the id or the secret is empty.
func NewCredentialsProvider(cfg config.LogtoConfig) (CredentialsProvider, error) {
	if !Configured(cfg) {
		return DisabledProvider{}, nil
	}
	return NewLogtoM2MCredentialProvider(cfg)
}
