package zinc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
)

// PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody is the body of the
// explicit, idempotent "KTMB confirmed the cancellation" report. AttemptId is the
// terminator run id (1-64 chars of A-Za-z0-9_-); zinc keeps the first one for audit.
type PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody struct {
	AttemptId string `json:"attemptId"`
}

// PostApiVVersionBookingIdKtmbCancellationConfirmed reports that KTMB confirmed the
// cancellation: the ONLY signal that makes a card refund payable. Send it only after
// KTMB confirmed, and repeat it until a 2xx; never re-cancel to repeat it.
func (c *Client) PostApiVVersionBookingIdKtmbCancellationConfirmed(ctx context.Context, version string, id openapi_types.UUID, body PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewPostApiVVersionBookingIdKtmbCancellationConfirmedRequest(c.Server, version, id, body)
	if err != nil {
		return nil, err
	}
	req = req.WithContext(ctx)
	if err := c.applyEditors(ctx, req, reqEditors); err != nil {
		return nil, err
	}
	return c.Client.Do(req)
}

func NewPostApiVVersionBookingIdKtmbCancellationConfirmedRequest(server, version string, id openapi_types.UUID, body PostApiVVersionBookingIdKtmbCancellationConfirmedJSONBody) (*http.Request, error) {
	serverURL, err := url.Parse(server)
	if err != nil {
		return nil, err
	}
	requestURL, err := serverURL.Parse(fmt.Sprintf("./api/v%s/Booking/%s/ktmb-cancellation-confirmed", url.PathEscape(version), url.PathEscape(id.String())))
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(http.MethodPost, requestURL.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}
