package zinc

import (
	"encoding/json"
	"io"
	"testing"

	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
)

func TestCancellationConfirmedRequestShape(t *testing.T) {
	var id openapi_types.UUID
	if err := id.UnmarshalText([]byte("aaaaaaaa-0000-4000-8000-000000000001")); err != nil {
		t.Fatal(err)
	}
	req, err := NewPostApiVVersionBookingIdKtmbCancellationConfirmedRequest("https://zinc.local", "1.0", id,
		PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody{AttemptId: "run-1"})
	if err != nil {
		t.Fatal(err)
	}
	if req.Method != "POST" || req.URL.Path != "/api/v1.0/Booking/aaaaaaaa-0000-4000-8000-000000000001/ktmb-cancellation-confirmed" {
		t.Fatalf("%s %s", req.Method, req.URL.Path)
	}
	raw, _ := io.ReadAll(req.Body)
	var body map[string]string
	if err := json.Unmarshal(raw, &body); err != nil || body["attemptId"] != "run-1" || len(body) != 1 {
		t.Fatalf("body %s", raw)
	}
}

func TestIsBookingNotFound(t *testing.T) {
	if !IsBookingNotFound(404, []byte(`{"data":{"code":"booking_not_found"}}`)) {
		t.Fatal("explicit code is terminal")
	}
	for _, c := range []struct {
		s int
		b string
	}{{404, ""}, {404, `{"title":"Not Found"}`}, {404, `{"data":{"code":"other"}}`}, {409, `{"data":{"code":"booking_not_found"}}`}} {
		if IsBookingNotFound(c.s, []byte(c.b)) {
			t.Fatalf("%d %q must not be terminal", c.s, c.b)
		}
	}
}
