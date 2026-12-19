package zinc

// Machine entry points. zinc splits its former admin-or-tin routes: the
// original path is admin-only and a copy under "machine/" is tin-only. Tin must
// use these. Hand-written pending swagger regeneration (zinc PR #13); each one
// reuses the generated request builder so the body, query and auth match the
// admin route exactly, then moves the request under machine/.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
)

// machinePath inserts "machine/" after the Booking segment of a generated request.
func machinePath(req *http.Request, resource string) (*http.Request, error) {
	marker := "/" + resource + "/"
	if strings.HasSuffix(req.URL.Path, "/"+resource) { // collection route, e.g. GET Withdrawal
		req.URL.Path += "/machine"
		req.URL.RawPath = ""
		return req, nil
	}
	if !strings.Contains(req.URL.Path, marker) || strings.Contains(req.URL.Path, marker+"machine/") {
		return nil, fmt.Errorf("zinc machine route: unexpected path %q", req.URL.Path)
	}
	req.URL.Path = strings.Replace(req.URL.Path, marker, marker+"machine/", 1)
	req.URL.RawPath = ""
	return req, nil
}

func (c *Client) doMachine(ctx context.Context, req *http.Request, err error, reqEditors []RequestEditorFn) (*http.Response, error) {
	if err != nil {
		return nil, err
	}
	req = req.WithContext(ctx)
	if err := c.applyEditors(ctx, req, reqEditors); err != nil {
		return nil, err
	}
	if isStrict(ctx) {
		return c.doStrict(req)
	}
	return c.Client.Do(req)
}

// PostApiVVersionBookingMachineCompleteIdWithBody is POST Booking/machine/complete/{id}.
func (c *Client) PostApiVVersionBookingMachineCompleteIdWithBody(ctx context.Context, version string, id openapi_types.UUID, params *PostApiVVersionBookingCompleteIdParams, contentType string, body io.Reader, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewPostApiVVersionBookingCompleteIdRequestWithBody(c.Server, version, id, params, contentType, body)
	if err == nil {
		req, err = machinePath(req, "Booking")
	}
	return c.doMachine(ctx, req, err, reqEditors)
}

// PostApiVVersionBookingMachineRevertId is POST Booking/machine/revert/{id}.
func (c *Client) PostApiVVersionBookingMachineRevertId(ctx context.Context, version string, id openapi_types.UUID, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewPostApiVVersionBookingRevertIdRequest(c.Server, version, id)
	if err == nil {
		req, err = machinePath(req, "Booking")
	}
	return c.doMachine(ctx, req, err, reqEditors)
}

// GetApiVVersionBookingMachineCounts is GET Booking/machine/counts.
func (c *Client) GetApiVVersionBookingMachineCounts(ctx context.Context, version string, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewGetApiVVersionBookingCountsRequest(c.Server, version)
	if err == nil {
		req, err = machinePath(req, "Booking")
	}
	return c.doMachine(ctx, req, err, reqEditors)
}

// GetApiVVersionWithdrawalMachine is GET Withdrawal/machine, tin's worklist
// search: the same query parameters as GET Withdrawal, but tin-only and not
// scoped to a user.
func (c *Client) GetApiVVersionWithdrawalMachine(ctx context.Context, version string, params *GetApiVVersionWithdrawalParams, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewGetApiVVersionWithdrawalRequest(c.Server, version, params)
	if err == nil {
		req, err = machinePath(req, "Withdrawal")
	}
	return c.doMachine(ctx, req, err, reqEditors)
}

// CodeStaleAttempt is the card problem code zinc answers (409) when a recovery
// transition or completion names an attempt that is not the booking's current
// live one: nothing moved, the caller drops the item.
const CodeStaleAttempt = "stale_attempt"

// WithAttemptId adds the card payment attempt id as the attemptId query
// parameter (recovering, recover-revert, machine/revert). Sends nothing for a
// wallet booking (empty id).
func WithAttemptId(attemptId string) RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		if attemptId == "" {
			return nil
		}
		q := req.URL.Query()
		q.Set("attemptId", attemptId)
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// WithExpectedStatus sends expectedStatus (zinc PR 18 contract): the booking must
// still be in that status inside the transition's own transaction, else zinc
// refuses and changes nothing. Sends nothing for an empty status.
func WithExpectedStatus(status string) RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		if status == "" {
			return nil
		}
		q := req.URL.Query()
		q.Set("expectedStatus", status)
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// CodeStaleStatus is the problem code zinc answers (409) when expectedStatus no
// longer matches the booking's status: the transition changed nothing.
const CodeStaleStatus = "stale_status"

// IsStaleStatus reports whether a zinc answer is the 409 stale_status problem
func IsStaleStatus(status int, body []byte) bool {
	if status != http.StatusConflict {
		return false
	}
	var p struct {
		Data struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	return json.Unmarshal(body, &p) == nil && p.Data.Code == CodeStaleStatus
}

// IsStaleAttempt reports whether a zinc answer is the 409 stale_attempt card problem
func IsStaleAttempt(status int, body []byte) bool {
	if status != http.StatusConflict {
		return false
	}
	var p struct {
		Data struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	return json.Unmarshal(body, &p) == nil && p.Data.Code == CodeStaleAttempt
}

// GetApiVVersionBookingMachineBookingId is GET Booking/machine/booking/{id}: the
// tin-only read that carries paymentAttemptId (the current live attempt, or
// null) and paymentAttemptUncertain.
func (c *Client) GetApiVVersionBookingMachineBookingId(ctx context.Context, version string, id openapi_types.UUID, reqEditors ...RequestEditorFn) (*http.Response, error) {
	req, err := NewGetApiVVersionBookingIdRequest(c.Server, version, id, &GetApiVVersionBookingIdParams{})
	if err == nil {
		marker := "/Booking/"
		if !strings.Contains(req.URL.Path, marker) {
			err = fmt.Errorf("zinc machine route: unexpected path %q", req.URL.Path)
		} else {
			req.URL.Path = strings.Replace(req.URL.Path, marker, marker+"machine/booking/", 1)
			req.URL.RawPath = ""
		}
	}
	return c.doMachine(ctx, req, err, reqEditors)
}

// CodeBookingNotFound is the problem code zinc answers (404) when the booking truly
// does not exist, as opposed to a 404 for a route that is not deployed yet
const CodeBookingNotFound = "booking_not_found"

// IsBookingNotFound reports whether a zinc answer is the 404 booking_not_found problem
func IsBookingNotFound(status int, body []byte) bool {
	if status != http.StatusNotFound {
		return false
	}
	var p struct {
		Data struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	return json.Unmarshal(body, &p) == nil && p.Data.Code == CodeBookingNotFound
}
