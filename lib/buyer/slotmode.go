package buyer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/AtomiCloud/nitrite.tin/lib/safelog"
	"github.com/AtomiCloud/nitrite.tin/lib/zinc"
)

// capabilitiesRefresh is how often tin re-reads zinc's capabilities (plan §5)
const capabilitiesRefresh = 5 * time.Minute

// slotMode is tin's multi-slot mode switch (docs/plans/multi-slot-booking.md §5):
// slot-aware mode is on only while buyer.slotAware is set AND zinc's
// GET Booking/machine/capabilities reports multiSlot and payFence. Any other state
// (flag off, no answer, an error, an old zinc without the route) is OFF: tin acts as
// old tin and releases the seat of any feature row. There is no 404 fallback to "on".
type slotMode struct {
	mu sync.Mutex
	// refreshMu serialises probes end to end: an earlier probe's answer can never overwrite a
	// later probe's result
	refreshMu sync.Mutex
	on        bool
	checkedAt time.Time
	known     bool
}

// slotAwareOn is the mode for one seat. With buyer.slotAware false it is false
// without any zinc call (today's calls, byte for byte).
func (c *Client) slotAwareOn(ctx context.Context) bool {
	if !c.buyerCfg.SlotAware {
		return false
	}
	c.slot.mu.Lock()
	fresh := c.slot.known && c.now().Sub(c.slot.checkedAt) < capabilitiesRefresh
	on := c.slot.on
	c.slot.mu.Unlock()
	if fresh {
		return on
	}
	return c.refreshCapabilities(ctx)
}

// refreshCapabilities reads the capabilities once and stores the mode; fail closed.
func (c *Client) refreshCapabilities(ctx context.Context) bool {
	c.slot.refreshMu.Lock()
	defer c.slot.refreshMu.Unlock()
	on := c.readCapabilities(ctx)
	c.slot.mu.Lock()
	was := c.slot.on && c.slot.known
	c.slot.on, c.slot.known, c.slot.checkedAt = on, true, c.now()
	c.slot.mu.Unlock()
	switch {
	case on && !was:
		c.logger.Info().Ctx(ctx).Msg("slot-aware mode on: zinc reports multiSlot and payFence")
	case !on && was:
		c.logger.Warn().Ctx(ctx).Msg("slot-aware mode OFF: zinc no longer reports multiSlot and payFence; feature rows are released, ordinary rows are bought as before")
	}
	return on
}

func (c *Client) readCapabilities(ctx context.Context) bool {
	rctx, cancel := context.WithTimeout(ctx, c.zincCallTimeout())
	defer cancel()
	resp, err := c.zinc.GetApiVVersionBookingMachineCapabilities(rctx, "1.0")
	if err != nil {
		c.logger.Warn().Ctx(ctx).Err(err).Msg("Could not read zinc capabilities: slot-aware mode stays off")
		return false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		c.logger.Warn().Ctx(ctx).Int("status", resp.StatusCode).Str("body", safelog.Body(body)).Msg("zinc capabilities not available: slot-aware mode stays off")
		return false
	}
	var caps zinc.Capabilities
	if err := json.Unmarshal(body, &caps); err != nil {
		c.logger.Warn().Ctx(ctx).Err(err).Msg("Unreadable zinc capabilities: slot-aware mode stays off")
		return false
	}
	return caps.SlotAware()
}

// watchCapabilities reads the capabilities at start and then every 5 minutes
func (c *Client) watchCapabilities(ctx context.Context) {
	if !c.buyerCfg.SlotAware {
		return
	}
	c.refreshCapabilities(ctx)
	tick := time.NewTicker(capabilitiesRefresh)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.refreshCapabilities(ctx)
		}
	}
}

// clockOf normalises "HH:mm" / "HH:mm:ss" to seconds since midnight; ok=false for
// anything else
func clockOf(s string) (int, bool) {
	s = strings.TrimSpace(s)
	var h, m, sec int
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, false
	}
	vals := []*int{&h, &m, &sec}
	for i, p := range parts {
		if len(p) == 0 || len(p) > 2 {
			return 0, false
		}
		n := 0
		for _, ch := range p {
			if ch < '0' || ch > '9' {
				return 0, false
			}
			n = n*10 + int(ch-'0')
		}
		*vals[i] = n
	}
	if h > 23 || m > 59 || sec > 59 {
		return 0, false
	}
	return h*3600 + m*60 + sec, true
}

// acceptsTime is the accepted-time guard: the hold's time must be one of the
// booking's acceptedTimes (compared as clock times, so 08:30 equals 08:30:00)
func acceptsTime(accepted []string, holdTime string) bool {
	want, ok := clockOf(holdTime)
	if !ok {
		return false
	}
	for _, a := range accepted {
		if got, ok := clockOf(a); ok && got == want {
			return true
		}
	}
	return false
}

// acceptedOf is the booking's acceptedTimes (nil for an ordinary row)
func acceptedOf(b zinc.BookingPrincipalRes) []string {
	if b.AcceptedTimes == nil {
		return nil
	}
	return *b.AcceptedTimes
}
