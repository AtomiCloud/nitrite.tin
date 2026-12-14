package zinc

// Machine entry points. zinc splits its former admin-or-tin routes: the
// original path is admin-only and a copy under "machine/" is tin-only. Tin must
// use these. Hand-written pending swagger regeneration (zinc PR #13); each one
// reuses the generated request builder so the body, query and auth match the
// admin route exactly, then moves the request under machine/.

import (
	"context"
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
