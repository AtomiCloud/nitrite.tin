package ktmb

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/rs/zerolog"
)

// ctxRecorder is an in-memory transport that records the context each request
// carried and fails fast, so a method that discards its context is caught.
type ctxRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (r *ctxRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.errs = append(r.errs, req.Context().Err())
	r.mu.Unlock()
	return nil, errors.New("stop: not a real KTMB")
}

type ctxCall struct {
	name string
	call func(ctx context.Context, k *Ktmb)
}

func allContextCalls() []ctxCall {
	return []ctxCall{
		{"Login", func(c context.Context, k *Ktmb) { _, _ = k.LoginContext(c, "e", "p") }},
		{"Logout", func(c context.Context, k *Ktmb) { _, _ = k.LogoutContext(c, "u") }},
		{"StationsAll", func(c context.Context, k *Ktmb) { _, _ = k.StationsAllContext(c, "u") }},
		{"SearchStations", func(c context.Context, k *Ktmb) {
			_, _ = k.SearchStationsContext(c, "u", "a", "b", "c", "d", "2026-01-01", 1)
		}},
		{"Trip", func(c context.Context, k *Ktmb) { _, _ = k.TripContext(c, "u", "d", "s") }},
		{"Reserve", func(c context.Context, k *Ktmb) { _, _ = k.ReserveContext(c, "u", "a", "s", "t") }},
		{"BookStart", func(c context.Context, k *Ktmb) { _, _ = k.BookStartContext(c, "u", "b") }},
		{"SetPassenger", func(c context.Context, k *Ktmb) { _, _ = k.SetPassengerContext(c, "u", "b", nil) }},
		{"Pay", func(c context.Context, k *Ktmb) { _, _ = k.PayContext(c, "u", "b", "m", 1) }},
		{"Complete", func(c context.Context, k *Ktmb) { _, _ = k.CompleteContext(c, "u", "b") }},
		{"PrintTicket", func(c context.Context, k *Ktmb) { _, _ = k.PrintTicketContext(c, "u", "bn", "tn") }},
		{"Cancel", func(c context.Context, k *Ktmb) { _, _ = k.CancelContext(c, "u", "b") }},
		{"GetTicket", func(c context.Context, k *Ktmb) { _, _ = k.GetTicketContext(c, "u", "bn", "tn") }},
		{"GetTicketRaw", func(c context.Context, k *Ktmb) { _, _ = k.GetTicketRawContext(c, "u", "bn", "tn") }},
		{"RefundTicket", func(c context.Context, k *Ktmb) { _, _ = k.RefundTicketContext(c, "u", "p", "b", "t") }},
		{"ListTicket", func(c context.Context, k *Ktmb) { _, _ = k.ListTicketContext(c, "u", 1) }},
		{"GetRefundPolicy", func(c context.Context, k *Ktmb) { _, _ = k.GetRefundPolicyContext(c, "u", "b", "t") }},
	}
}

func TestEveryKtmbCallCarriesTheCallersContext(t *testing.T) {
	for _, c := range allContextCalls() {
		t.Run(c.name, func(t *testing.T) {
			// Arrange
			rec := &ctxRecorder{}
			logger := zerolog.Nop()
			k := &Ktmb{ApiUrl: "http://ktmb-fixture.local", AppUrl: "http://ktmb-fixture.local", logger: &logger, client: &http.Client{Transport: rec}}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			// Act
			c.call(ctx, k)

			// Assert
			if len(rec.errs) != 1 {
				t.Fatalf("expected exactly one request, got %d", len(rec.errs))
			}
			if !errors.Is(rec.errs[0], context.Canceled) {
				t.Fatalf("%s discarded the caller's context (request ctx err = %v)", c.name, rec.errs[0])
			}
		})
	}
}
