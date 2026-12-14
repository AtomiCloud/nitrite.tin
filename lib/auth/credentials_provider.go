package auth

import (
	"context"
	"net/http"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

// CredentialsProvider injects a bearer token into outbound requests.
type CredentialsProvider interface {
	RequestEditor() func(ctx context.Context, req *http.Request) error
}

// LogtoM2MCredentialProvider injects Logto client_credentials tokens. It holds
// no state itself: the exchange and the cache/single-flight are collaborators
// set at composition time.
type LogtoM2MCredentialProvider struct {
	source TokenSource
	cache  *SingleFlightTokenCache
}

// NewCredentialProvider composes a provider from its collaborators.
func NewCredentialProvider(source TokenSource, cache *SingleFlightTokenCache) *LogtoM2MCredentialProvider {
	return &LogtoM2MCredentialProvider{source: source, cache: cache}
}

// NewLogtoM2MCredentialProvider validates config and composes the provider.
func NewLogtoM2MCredentialProvider(cfg config.LogtoConfig) (CredentialsProvider, error) {
	return newLogtoProvider(cfg, nil)
}

func newLogtoProvider(cfg config.LogtoConfig, hc *http.Client) (*LogtoM2MCredentialProvider, error) {
	client, err := NewLogtoTokenClient(cfg, hc)
	if err != nil {
		return nil, err
	}
	return NewCredentialProvider(client, NewSingleFlightTokenCache(defaultSkew, nil)), nil
}

func (l *LogtoM2MCredentialProvider) RequestEditor() func(ctx context.Context, req *http.Request) error {
	return func(ctx context.Context, req *http.Request) error {
		token, err := l.cache.Get(ctx, l.source)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	}
}
