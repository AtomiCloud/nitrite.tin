package zinc

// HAND-ADDED: zinc's multi-slot booking endpoints and query parameters
// (nitrite.zinc docs/plans/multi-slot-booking.md §4.2-§4.4, §5), written by hand
// because `pls sdk:gen` needs a running zinc that carries the feature. Replace
// with the generated client once one is up; the optional BookingPrincipalRes
// fields live in main.go next to the other hand-added ones.
//
// Nothing here is reached unless buyer.slotAware is on AND zinc's capabilities
// report multiSlot and payFence, except IsFeatureRow (a pure read of a booking).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"time"

	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
)

// Hand-off and fence problem codes (409 `data.code`) zinc answers for feature rows.
const (
	CodeBookingNotPending = "booking_not_pending"
	CodeSlotNotAcceptable = "slot_not_acceptable"
	CodePartyPinned       = "party_pinned"
	CodeSlotRequired      = "slot_required"
	CodePassengerBusy     = "passenger_busy"
	CodePayStarted        = "pay_started"
	CodeAlreadyGranted    = "already_granted"
)

// Evidence kinds of POST machine/attempt-evidence.
const (
	EvidenceVerified = "verified"
	EvidenceObserved = "observed"
	// EvidenceCandidate is tin-internal (never sent to zinc): a ticket a scan found and has not yet
	// classified (verified / observed) because a lookup failed; its ownership is checked again on retry
	EvidenceCandidate = "candidate"
)

// IsFeatureRow reports whether a booking read carries the multi-slot / party
// fields: a booking with slotOptions or a partyId (acceptedTimes only ever
// accompanies one of the two). Ordinary rows omit all of them, so this is false.
func IsFeatureRow(b BookingPrincipalRes) bool {
	return (b.SlotOptions != nil && len(*b.SlotOptions) > 0) || b.PartyId != nil ||
		(b.AcceptedTimes != nil && len(*b.AcceptedTimes) > 0)
}

// IsFenced reports whether the pay fence was granted for the booking's current attempt.
func IsFenced(b BookingPrincipalRes) bool { return b.PayStartedAt != nil }

// Capabilities is GET Booking/machine/capabilities.
type Capabilities struct {
	MultiSlot bool `json:"multiSlot"`
	PayFence  bool `json:"payFence"`
}

// SlotAware reports whether zinc supports everything tin's slot-aware mode needs.
func (c Capabilities) SlotAware() bool { return c.MultiSlot && c.PayFence }

// AttemptEvidenceReq is the body of POST machine/attempt-evidence/{id}.
type AttemptEvidenceReq struct {
	// Kind is EvidenceVerified (only the holder of the attempt's pay grant: attemptId
	// + payToken) or EvidenceObserved (anything else).
	Kind          string `json:"kind"`
	KtmbBookingNo string `json:"ktmbBookingNo,omitempty"`
	KtmbTicketNo  string `json:"ktmbTicketNo,omitempty"`
	// Time is the ticket's train (HH:mm:ss)
	Time string `json:"time,omitempty"`
	// Source says who saw it (buyer-complete, recoverer-scan, ...); logging only
	Source string `json:"source,omitempty"`
}

// AttemptEvidenceRes is one record of GET machine/attempt-evidence/{id}.
type AttemptEvidenceRes struct {
	Kind          string `json:"kind"`
	AttemptId     string `json:"attemptId,omitempty"`
	KtmbBookingNo string `json:"ktmbBookingNo,omitempty"`
	KtmbTicketNo  string `json:"ktmbTicketNo,omitempty"`
	Time          string `json:"time,omitempty"`
}

// DecodeAttemptEvidence reads the answer of GET machine/attempt-evidence: a JSON
// array of records, or an object wrapping one under "evidence" / "items".
func DecodeAttemptEvidence(body []byte) ([]AttemptEvidenceRes, error) {
	var list []AttemptEvidenceRes
	if err := json.Unmarshal(body, &list); err == nil {
		return list, nil
	}
	var wrapped struct {
		Evidence []AttemptEvidenceRes `json:"evidence"`
		Items    []AttemptEvidenceRes `json:"items"`
	}
	if err := json.Unmarshal(body, &wrapped); err != nil {
		return nil, err
	}
	return append(wrapped.Evidence, wrapped.Items...), nil
}

// WithSlotAware adds slotAware=true to GET reserve.
func WithSlotAware() RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		q := req.URL.Query()
		q.Set("slotAware", "true")
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// WithTime adds time=<hold time> to POST buying. Sends nothing for an empty time.
func WithTime(t string) RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		if t == "" {
			return nil
		}
		q := req.URL.Query()
		q.Set("time", t)
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// WithPayToken adds the pay-grant token (paying, pay-not-sent, attempt-evidence).
func WithPayToken(token string) RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		if token == "" {
			return nil
		}
		q := req.URL.Query()
		q.Set("payToken", token)
		req.URL.RawQuery = q.Encode()
		return nil
	}
}

// machineURL builds ./api/v{version}/Booking/machine/{segments...}
func (c *Client) machineURL(version string, segments ...string) (string, error) {
	serverURL, err := url.Parse(c.Server)
	if err != nil {
		return "", err
	}
	parts := make([]string, 0, len(segments))
	for _, s := range segments {
		parts = append(parts, url.PathEscape(s))
	}
	u, err := serverURL.Parse(fmt.Sprintf("./api/v%s/Booking/machine/%s", url.PathEscape(version), strings.Join(parts, "/")))
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func (c *Client) machineDo(ctx context.Context, method, target string, body io.Reader, eds []RequestEditorFn) (*http.Response, error) {
	ctx = Strict(ctx)
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Add("Content-Type", "application/json")
	}
	return c.doMachine(ctx, req, nil, eds)
}

// GetApiVVersionBookingMachineCapabilities is GET Booking/machine/capabilities.
func (c *Client) GetApiVVersionBookingMachineCapabilities(ctx context.Context, version string, reqEditors ...RequestEditorFn) (*http.Response, error) {
	u, err := c.machineURL(version, "capabilities")
	if err != nil {
		return nil, err
	}
	return c.machineDo(ctx, http.MethodGet, u, nil, reqEditors)
}

// PostApiVVersionBookingMachinePayingId is POST Booking/machine/paying/{id}
// ?attemptId=&payToken= (pay fence grant; 2xx only on the initial write).
func (c *Client) PostApiVVersionBookingMachinePayingId(ctx context.Context, version string, id openapi_types.UUID, reqEditors ...RequestEditorFn) (*http.Response, error) {
	u, err := c.machineURL(version, "paying", id.String())
	if err != nil {
		return nil, err
	}
	return c.machineDo(ctx, http.MethodPost, u, nil, reqEditors)
}

// PostApiVVersionBookingMachinePayNotSentId is POST Booking/machine/pay-not-sent/{id}
// ?attemptId=&payToken= (token-bound abort of a feature row's pay attempt).
func (c *Client) PostApiVVersionBookingMachinePayNotSentId(ctx context.Context, version string, id openapi_types.UUID, reqEditors ...RequestEditorFn) (*http.Response, error) {
	u, err := c.machineURL(version, "pay-not-sent", id.String())
	if err != nil {
		return nil, err
	}
	return c.machineDo(ctx, http.MethodPost, u, nil, reqEditors)
}

// PostApiVVersionBookingMachineAttemptEvidenceId is POST Booking/machine/attempt-evidence/{id}
// ?attemptId=[&payToken=] with an AttemptEvidenceReq body.
func (c *Client) PostApiVVersionBookingMachineAttemptEvidenceId(ctx context.Context, version string, id openapi_types.UUID, body AttemptEvidenceReq, reqEditors ...RequestEditorFn) (*http.Response, error) {
	u, err := c.machineURL(version, "attempt-evidence", id.String())
	if err != nil {
		return nil, err
	}
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return c.machineDo(ctx, http.MethodPost, u, strings.NewReader(string(buf)), reqEditors)
}

// GetApiVVersionBookingMachineAttemptEvidenceId is GET Booking/machine/attempt-evidence/{id}
// ?attemptId= (zinc's evidence records of one attempt).
func (c *Client) GetApiVVersionBookingMachineAttemptEvidenceId(ctx context.Context, version string, id openapi_types.UUID, reqEditors ...RequestEditorFn) (*http.Response, error) {
	u, err := c.machineURL(version, "attempt-evidence", id.String())
	if err != nil {
		return nil, err
	}
	return c.machineDo(ctx, http.MethodGet, u, nil, reqEditors)
}

// ProblemCode extracts data.code from a zinc Problem Details body ("" when absent)
func ProblemCode(body []byte) string {
	var p struct {
		Data struct {
			Code string `json:"code"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return ""
	}
	return p.Data.Code
}

// IsStale is IsStaleAttempt plus the shorthand `stale` the multi-slot plan names for a
// feature row's transition that does not carry the current attempt. Used only on feature
// rows' own paths; an ordinary row keeps IsStaleAttempt exactly.
func IsStale(status int, body []byte) bool {
	if IsStaleAttempt(status, body) {
		return true
	}
	return status == http.StatusConflict && ProblemCode(body) == "stale"
}

type strictKey struct{}

// Strict marks a context so the zinc machine call made with it never follows a redirect: the
// answer a feature row's money steps act on (paying, pay-not-sent, attempt-evidence, complete)
// must come from the URL that was called, never from a redirect target.
func Strict(ctx context.Context) context.Context { return context.WithValue(ctx, strictKey{}, true) }

func isStrict(ctx context.Context) bool { v, _ := ctx.Value(strictKey{}).(bool); return v }

func (c *Client) doStrict(req *http.Request) (*http.Response, error) {
	doer := c.Client
	if hc, ok := c.Client.(*http.Client); ok {
		clone := *hc // shares the transport; the shared client is not modified
		clone.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		doer = &clone
	}
	resp, err := doer.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 ||
		(resp.Request != nil && (resp.Request.Method != req.Method || resp.Request.URL.String() != req.URL.String())) {
		status := resp.StatusCode
		_ = resp.Body.Close()
		return nil, fmt.Errorf("zinc answered a redirect (status %d): refused", status)
	}
	return resp, nil
}

// PayFenceGrant is the answer of a granted machine/paying call
type PayFenceGrant struct {
	AttemptId    string     `json:"attemptId"`
	PayToken     string     `json:"payToken"`
	PayStartedAt *time.Time `json:"payStartedAt"`
}

// ValidateGrant checks a 2xx paying answer is a real grant: zinc answers EXACTLY attemptId, payToken
// and payStartedAt, and ALL THREE are required: the attempt and token must be the ones asked for and
// payStartedAt must be set. Anything else (a generic 200, a proxy or redirect target, a partial echo)
// is not a grant and the buyer must not Pay.
func ValidateGrant(body []byte, attemptId, payToken string) error {
	var g PayFenceGrant
	if err := json.Unmarshal(body, &g); err != nil {
		return fmt.Errorf("unreadable pay fence answer: %w", err)
	}
	if g.PayStartedAt == nil || g.PayStartedAt.IsZero() {
		return fmt.Errorf("pay fence answer carries no payStartedAt")
	}
	if g.AttemptId == "" || !strings.EqualFold(g.AttemptId, attemptId) {
		return fmt.Errorf("pay fence answer is not for this attempt")
	}
	if g.PayToken == "" || g.PayToken != payToken {
		return fmt.Errorf("pay fence answer does not echo this token")
	}
	return nil
}

// WithExclude sends {"exclude":["<id>",...]} as the JSON BODY of POST Booking/recovery-expire: bookings
// with a feature recover item queued or claimed in tin, which the bulk expiry must leave alone. Never a
// query parameter (zinc answers 400 for both), never chunked (each call would expose the other chunks),
// and nothing at all (no body, no content type) for an empty list, so the call stays byte-identical to
// before when no such item exists.
func WithExclude(ids []string) RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		if len(ids) == 0 {
			return nil
		}
		buf, err := json.Marshal(struct {
			Exclude []string `json:"exclude"`
		}{ids})
		if err != nil {
			return err
		}
		req.Body = io.NopCloser(bytes.NewReader(buf))
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(buf)), nil }
		req.ContentLength = int64(len(buf))
		req.Header.Set("Content-Type", "application/json")
		return nil
	}
}
