package buyer

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/rs/zerolog"
)

// fakeKtmb answers the pre-payment steps and counts calls to Pay.
func fakeKtmb(t *testing.T, payCalls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/GetBookingForUpdate"):
			_, _ = w.Write([]byte(`{"status":true,"data":{"bookingData":"b1","userData":"u1","passengers":[{"passengerData":"pd"}]}}`))
		case strings.HasSuffix(r.URL.Path, "/UpdatePassenger"):
			_, _ = w.Write([]byte(`{"status":true,"data":{"bookingData":"b2","userData":"u2","paymentAmount":10}}`))
		case strings.HasSuffix(r.URL.Path, "/UpdatePayment"):
			payCalls.Add(1)
			_, _ = w.Write([]byte(`{"status":false,"messages":["stop: not a real KTMB"]}`))
		default:
			t.Errorf("unexpected KTMB call %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func buyWith(t *testing.T, payEnabled bool) (error, *atomic.Int32) {
	t.Helper()
	var pay atomic.Int32
	srv := fakeKtmb(t, &pay)
	logger := zerolog.Nop()
	k := ktmb.New(context.Background(), srv.URL, srv.URL, "sig", &logger, nil, ktmb.WarmConfig{})
	b := NewBuyer(k, &logger, "+10000000000", 0, nil, nil, payEnabled)
	_, err := b.Buy(context.Background(), "u0", "b0", Passenger{FullName: "A"}, "JToW", "2026-12-20", "08:30")
	return err, &pay
}

func TestPayFenceDefaultOffRefusesPayAndReleasesViaRevert(t *testing.T) {
	// Arrange / Act
	err, pay := buyWith(t, false)

	// Assert
	var revert *RevertError
	if !errors.As(err, &revert) {
		t.Fatalf("expected RevertError so the reservation is released, got %v", err)
	}
	if revert.UserData != "u2" || revert.BookingData != "b2" {
		t.Fatalf("revert must carry the latest tokens for release: %+v", revert)
	}
	if pay.Load() != 0 {
		t.Fatalf("KTMB Pay was called %d time(s) with payEnabled=false", pay.Load())
	}
}

func TestPayFenceOnReachesKtmbPay(t *testing.T) {
	// Arrange / Act
	_, pay := buyWith(t, true)

	// Assert
	if pay.Load() != 1 {
		t.Fatalf("expected exactly one Pay call when enabled, got %d", pay.Load())
	}
}
