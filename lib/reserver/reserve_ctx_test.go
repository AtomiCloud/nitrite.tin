//go:build integration

package reserver

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/AtomiCloud/nitrite.tin/lib/ktmb"
	"github.com/rs/zerolog"
)

// The real handler path: Client.reserve must hand its context to KTMB. With a
// cancelled context the request must never reach the server.
func TestReserveHandlerPathPropagatesCancellationToKtmb(t *testing.T) {
	// Arrange
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"status":true,"data":{}}`))
	}))
	defer srv.Close()
	logger := zerolog.Nop()
	c := &Client{ktmb: ktmb.New(context.Background(), srv.URL, srv.URL, "sig", &logger, nil, ktmb.WarmConfig{}), logger: &logger}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Act
	err := c.reserve(ctx, "JToW", "2026-12-20", "08:30", "user", "search", "trip")

	// Assert
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from the handler path, got %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("a cancelled reserve reached KTMB %d time(s)", hits.Load())
	}
}
