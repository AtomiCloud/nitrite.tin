package config

import (
	"fmt"
	"net"
	"sort"
	"strings"
)

// Validate checks the merged configuration at the process boundary. Messages
// carry the config key only, never a value, so credentials cannot leak.
func (c RootConfig) Validate() error {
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
