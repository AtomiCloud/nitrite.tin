package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
)

// localLandscapes are the laptop/dev profiles: plain http portal and the
// effect fences apply here.
var localLandscapes = map[string]bool{"lapras": true, "tauros": true, "pinsir": true, "absol": true, "rotom": true}

// deployedLandscapes are the profiles that run in a real cluster. The effect
// fence is an explicit contract: any landscape NOT listed here (a typo, a new
// local profile, an unset value) is treated as local and fenced.
var deployedLandscapes = map[string]bool{"pichu": true, "pikachu": true, "raichu": true, "suicune": true}

// IsDeployedLandscape reports whether the landscape is a known deployed profile.
func IsDeployedLandscape(landscape string) bool { return deployedLandscapes[landscape] }

// IsLocalLandscape reports whether the landscape is a local profile.
func IsLocalLandscape(landscape string) bool { return localLandscapes[landscape] }

// Validate checks the merged configuration at the process boundary. Messages
// carry the config key only, never a value, so credentials cannot leak.
func (c RootConfig) Validate(landscape string) error {
	if err := c.ErrorPortal.validate(landscape); err != nil {
		return err
	}
	if err := c.Ktmb.validateProxy(); err != nil {
		return err
	}
	names := make([]string, 0, len(c.Cache))
	for name := range c.Cache {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for idx, ep := range c.Cache[name].Endpoints {
			if err := validateEndpoint(fmt.Sprintf("cache.%s.endpoints.%d", name, idx), ep); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateCaches requires each named cache to exist with a valid endpoint 0.
// Names are matched case-insensitively (viper lower-cases keys).
func (c RootConfig) ValidateCaches(required ...string) error {
	for _, name := range required {
		var found *CacheConfig
		for k, v := range c.Cache {
			if strings.EqualFold(k, name) {
				v := v
				found = &v
				break
			}
		}
		if found == nil {
			return fmt.Errorf("cache.%s is required but not configured", name)
		}
		ep, ok := found.Endpoints[0]
		if !ok {
			return fmt.Errorf("cache.%s.endpoints.0 is required", name)
		}
		if err := validateEndpoint(fmt.Sprintf("cache.%s.endpoints.0", name), ep); err != nil {
			return err
		}
	}
	return nil
}

func validateEndpoint(key, ep string) error {
	if strings.TrimSpace(ep) == "" {
		return fmt.Errorf("%s is empty", key)
	}
	host, port, err := net.SplitHostPort(ep)
	if err != nil || host == "" {
		return fmt.Errorf("%s is not a valid host:port", key)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%s has an invalid port", key)
	}
	return nil
}

// validate enforces the §3 contract with a canonical origin: scheme://host[:port]
// exactly, https (http only in a local landscape), no path (not even "/"),
// query or fragment (not even an empty delimiter) and no credentials.
func (p ErrorPortalConfig) validate(landscape string) error {
	raw := p.Url
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("errorPortal.url is required")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("errorPortal.url is not a valid origin")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && localLandscapes[landscape]) {
		return fmt.Errorf("errorPortal.url must be https (http only in a local landscape)")
	}
	if u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" ||
		strings.ContainsAny(raw, "?#") || strings.HasSuffix(raw, "/") || raw != u.Scheme+"://"+u.Host {
		return fmt.Errorf("errorPortal.url must be a canonical origin (scheme://host[:port]): no path, query, fragment, credentials or trailing delimiter")
	}
	return nil
}

// validateProxy fails closed on a malformed proxy in EVERY landscape (not only
// fenced local effects): a non-blank setting must hold at least one entry, and
// every entry must be an absolute URL with a host. Blank or unset is the
// explicit no-proxy setting. Messages name the key only, never the value.
func (k KtmbConfig) validateProxy() error {
	if k.Proxy == nil || strings.TrimSpace(*k.Proxy) == "" {
		return nil
	}
	entries := ktmb.ProxyEntries(*k.Proxy)
	if len(entries) == 0 {
		return errors.New("ktmb.proxy has no usable entry (only delimiters)")
	}
	for idx, e := range entries {
		u, err := url.Parse(e)
		if err != nil || u.Scheme == "" || u.Hostname() == "" {
			return fmt.Errorf("ktmb.proxy[%d] is not an absolute proxy URL", idx)
		}
	}
	return nil
}

// ValidateEnricherLogin requires the KTMB login email the enricher-account
// commands sign in with. There is deliberately no committed default: an
// account must come from the environment/secret, never from the repo. The
// message names the key only.
func (c RootConfig) ValidateEnricherLogin() error {
	if strings.TrimSpace(c.Enricher.Email) == "" {
		return errors.New("enricher.email is required (set ATOMI_ENRICHER__EMAIL); no default account is committed")
	}
	return nil
}

// ValidateBuyerContact requires the contact number the buyer submits to KTMB.
// There is no committed default (it would be a real person's number in a
// public repo); it must come from the environment/secret. Key name only.
func (c RootConfig) ValidateBuyerContact() error {
	if strings.TrimSpace(c.Buyer.ContactNumber) == "" {
		return errors.New("buyer.contactNumber is required (set ATOMI_BUYER__CONTACTNUMBER); no default number is committed")
	}
	return nil
}
