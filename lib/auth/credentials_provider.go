package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AtomiCloud/snatcherseal-tin/system/config"
)

// CredentialsProvider injects a bearer token into outbound requests.
type CredentialsProvider interface {
	RequestEditor() func(ctx context.Context, req *http.Request) error
}

const (
	defaultTimeout    = 10 * time.Second
	defaultScope      = "tin"
	defaultSkew       = 30 * time.Second
	maxResponseBytes  = 1 << 20
	maxErrorBodyBytes = 256
)

// LogtoM2MCredentialProvider fetches OAuth2 client_credentials tokens from Logto
// (HTTP Basic client auth, RFC 8707 resource indicator) and caches them until
// shortly before expiry. Safe for concurrent use; concurrent callers share one
// in-flight refresh.
type LogtoM2MCredentialProvider struct {
	endpoint     string
	clientID     string
	clientSecret string
	resource     string
	scope        string
	skew         time.Duration
	httpClient   *http.Client
	now          func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
}

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int64  `json:"expires_in"`
}

// NewLogtoM2MCredentialProvider validates config and builds the provider.
func NewLogtoM2MCredentialProvider(cfg config.LogtoConfig) (CredentialsProvider, error) {
	return newLogtoProvider(cfg, nil)
}

func newLogtoProvider(cfg config.LogtoConfig, hc *http.Client) (*LogtoM2MCredentialProvider, error) {
	if cfg.TokenEndpoint == "" {
		return nil, errors.New("auth.logto.tokenEndpoint is required")
	}
	if _, err := url.ParseRequestURI(cfg.TokenEndpoint); err != nil {
		return nil, errors.New("auth.logto.tokenEndpoint is not a valid URL")
	}
	if cfg.ClientId == "" || cfg.ClientSecret == "" {
		return nil, errors.New("auth.logto.clientId and auth.logto.clientSecret are required")
	}
	timeout := defaultTimeout
	if cfg.TimeoutSeconds > 0 {
		timeout = time.Duration(cfg.TimeoutSeconds) * time.Second
	}
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	scope := strings.TrimSpace(cfg.Scopes)
	if scope == "" {
		scope = defaultScope
	}
	return &LogtoM2MCredentialProvider{
		endpoint:     cfg.TokenEndpoint,
		clientID:     cfg.ClientId,
		clientSecret: cfg.ClientSecret,
		resource:     cfg.Resource,
		scope:        scope,
		skew:         defaultSkew,
		httpClient:   hc,
		now:          time.Now,
	}, nil
}

// fetch performs one token request. Errors never include the secret or token.
func (l *LogtoM2MCredentialProvider) fetch(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("scope", l.scope)
	if l.resource != "" {
		form.Set("resource", l.resource)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, errors.New("logto token request could not be built")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(url.QueryEscape(l.clientID), url.QueryEscape(l.clientSecret))

	res, err := l.httpClient.Do(req)
	if err != nil {
		// url.Error may embed the URL; keep only the cause class.
		var ue *url.Error
		if errors.As(err, &ue) {
			return "", 0, fmt.Errorf("logto token request failed: %w", ue.Err)
		}
		return "", 0, errors.New("logto token request failed")
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes))
	if err != nil {
		return "", 0, errors.New("logto token response unreadable")
	}
	if res.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
			Desc  string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &e)
		detail := e.Error
		if e.Desc != "" {
			detail = fmt.Sprintf("%s: %s", e.Error, e.Desc)
		}
		if len(detail) > maxErrorBodyBytes {
			detail = detail[:maxErrorBodyBytes]
		}
		if detail == "" {
			return "", 0, fmt.Errorf("logto token endpoint returned status %d", res.StatusCode)
		}
		return "", 0, fmt.Errorf("logto token endpoint returned status %d (%s)", res.StatusCode, detail)
	}
	var tr tokenResponse
	if err := json.Unmarshal(body, &tr); err != nil {
		return "", 0, errors.New("logto token response is not valid JSON")
	}
	if tr.AccessToken == "" {
		return "", 0, errors.New("logto token response has no access_token")
	}
	if tr.TokenType != "" && !strings.EqualFold(tr.TokenType, "bearer") {
		return "", 0, fmt.Errorf("logto token response has unsupported token_type %q", tr.TokenType)
	}
	if tr.ExpiresIn <= 0 {
		return "", 0, errors.New("logto token response has no valid expires_in")
	}
	return tr.AccessToken, time.Duration(tr.ExpiresIn) * time.Second, nil
}

func (l *LogtoM2MCredentialProvider) getToken(ctx context.Context) (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.token != "" && l.now().Before(l.expires) {
		return l.token, nil
	}
	tok, ttl, err := l.fetch(ctx)
	if err != nil {
		return "", err
	}
	l.token = tok
	l.expires = l.now().Add(ttl - l.skew)
	return tok, nil
}

func (l *LogtoM2MCredentialProvider) RequestEditor() func(ctx context.Context, req *http.Request) error {
	return func(ctx context.Context, req *http.Request) error {
		token, err := l.getToken(ctx)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	}
}
