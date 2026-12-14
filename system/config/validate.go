package config

import (
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
)

// Validate checks the merged configuration at the process boundary. Messages
// carry the config key only, never a value, so credentials cannot leak.
func (c RootConfig) Validate(landscape string) error {
	if err := c.ErrorPortal.validate(landscape); err != nil {
		return err
	}
	names := make([]string, 0, len(c.Cache))
	for name := range c.Cache {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for idx, ep := range c.Cache[name].Endpoints {
			if strings.TrimSpace(ep) == "" {
				return fmt.Errorf("cache.%s.endpoints.%d is empty", name, idx)
			}
			if _, _, err := net.SplitHostPort(ep); err != nil {
				return fmt.Errorf("cache.%s.endpoints.%d is not a valid host:port", name, idx)
			}
		}
	}
	return nil
}

// localLandscapes may use plain http for the portal origin.
var localLandscapes = map[string]bool{"lapras": true, "tauros": true, "pinsir": true, "absol": true}

// validate enforces the §3 contract: an https origin (http only in a local
// landscape), host required, no path, query, fragment or credentials.
func (p ErrorPortalConfig) validate(landscape string) error {
	if strings.TrimSpace(p.Url) == "" {
		return fmt.Errorf("errorPortal.url is required")
	}
	u, err := url.Parse(p.Url)
	if err != nil || u.Host == "" {
		return fmt.Errorf("errorPortal.url is not a valid origin")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && localLandscapes[landscape]) {
		return fmt.Errorf("errorPortal.url must be https (http only in a local landscape)")
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return fmt.Errorf("errorPortal.url must be an origin only: no path, query, fragment or credentials")
	}
	return nil
}
