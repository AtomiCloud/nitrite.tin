package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AtomiCloud/nitrite.tin/system/config"
)

const (
	defaultTimeout   = 10 * time.Second
	defaultScope     = "tin"
	maxResponseBytes = 1 << 20
)

// TokenSource performs one token exchange. Implementations hold no mutable state.
type TokenSource interface {
	Fetch(ctx context.Context) (token string, ttl time.Duration, err error)
}

// LogtoTokenClient is the stateless OAuth2 client_credentials exchange against
// Logto (HTTP Basic client auth, RFC 8707 resource indicator).
type LogtoTokenClient struct {
	endpoint     string
	clientID     string
	clientSecret string
	resource     string
	scope        string
	httpClient   *http.Client
}

type tokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int64  `json:"expires_in"`
}

// NewLogtoTokenClient validates config and builds the exchange client.
func NewLogtoTokenClient(cfg config.LogtoConfig, hc *http.Client) (*LogtoTokenClient, error) {
	if cfg.TokenEndpoint == "" {
		return nil, errors.New("auth.logto.tokenEndpoint is required")
	}
	if _, err := url.ParseRequestURI(cfg.TokenEndpoint); err != nil {
		return nil, errors.New("auth.logto.tokenEndpoint is not a valid URL")
	}
	if cfg.ClientId == "" || cfg.ClientSecret == "" {
		return nil, errors.New("auth.logto.clientId and auth.logto.clientSecret are required")
	}
	if err := validateResource(cfg.Resource); err != nil {
		return nil, err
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
	return &LogtoTokenClient{
		endpoint:     cfg.TokenEndpoint,
		clientID:     cfg.ClientId,
		clientSecret: cfg.ClientSecret,
		resource:     cfg.Resource,
		scope:        scope,
		httpClient:   hc,
	}, nil
}

// Fetch performs one token request. Errors never include the secret or token.
func (l *LogtoTokenClient) Fetch(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("scope", l.scope)
	form.Set("resource", l.resource)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, errors.New("logto token request could not be built")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(url.QueryEscape(l.clientID), url.QueryEscape(l.clientSecret))

	res, err := l.httpClient.Do(req)
	if err != nil {
		// never relay upstream/transport error text (URLs, reflected credentials)
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			return "", 0, errors.New("logto token request timed out")
		case errors.Is(err, context.Canceled):
			return "", 0, errors.New("logto token request cancelled")
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return "", 0, errors.New("logto token request timed out")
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
		}
		_ = json.Unmarshal(body, &e)
		// only an allowlisted OAuth error code is surfaced; error_description and
		// any other server-supplied text may reflect secrets and is dropped.
		detail := ""
		if oauthErrorCodes[e.Error] {
			detail = e.Error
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
		return "", 0, errors.New("logto token response has unsupported token_type")
	}
	if tr.ExpiresIn <= 0 {
		return "", 0, errors.New("logto token response has no valid expires_in")
	}
	return tr.AccessToken, time.Duration(tr.ExpiresIn) * time.Second, nil
}

var oauthErrorCodes = map[string]bool{
	"invalid_request":        true,
	"invalid_client":         true,
	"invalid_grant":          true,
	"unauthorized_client":    true,
	"unsupported_grant_type": true,
	"invalid_scope":          true,
}

// validateResource requires an approved, coordinate-specific API resource
// (RFC 8707 audience): an absolute http(s) URI with a host, no fragment and no
// credentials. A token without the Zinc audience must never be requested.
func validateResource(resource string) error {
	if strings.TrimSpace(resource) == "" {
		return errors.New("auth.logto.resource is required (the Zinc API audience)")
	}
	u, err := url.Parse(resource)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.Fragment != "" || u.User != nil {
		return errors.New("auth.logto.resource must be an absolute http(s) URI without fragment or credentials")
	}
	return nil
}
