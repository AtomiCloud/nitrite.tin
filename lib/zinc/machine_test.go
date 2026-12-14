package zinc

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	openapi_types "github.com/deepmap/oapi-codegen/pkg/types"
)

func recordingServer(t *testing.T) (*Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		mu.Unlock()
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return c, func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), seen...) }
}

func TestMachineEntryPointsHitTheTinOnlyRoutes(t *testing.T) {
	// Arrange
	c, seen := recordingServer(t)
	ctx := context.Background()
	id := openapi_types.UUID{1}
	idStr := id.String()

	// Act
	r1, e1 := c.PostApiVVersionBookingMachineCompleteIdWithBody(ctx, "1.0", id, &PostApiVVersionBookingCompleteIdParams{}, "multipart/form-data", strings.NewReader(""))
	r2, e2 := c.PostApiVVersionBookingMachineRevertId(ctx, "1.0", id)
	r3, e3 := c.GetApiVVersionBookingMachineCounts(ctx, "1.0")
	for _, r := range []*http.Response{r1, r2, r3} {
		if r != nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
	}

	r4, e4 := c.GetApiVVersionWithdrawalMachine(ctx, "1.0", &GetApiVVersionWithdrawalParams{})
	if r4 != nil {
		_ = r4.Body.Close()
	}

	// Assert
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
		t.Fatalf("errors: %v %v %v %v", e1, e2, e3, e4)
	}
	want := []string{
		"POST /api/v1.0/Booking/machine/complete/" + idStr,
		"POST /api/v1.0/Booking/machine/revert/" + idStr,
		"GET /api/v1.0/Booking/machine/counts",
		"GET /api/v1.0/Withdrawal/machine",
	}
	got := seen()
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("paths = %v, want %v", got, want)
	}
}

// Guard: zinc's admin-only routes must never be called by tin code again. The
// generated SDK still carries them; only lib/zinc/machine.go may reference them.
func TestTinNeverCallsTheAdminOnlyZincRoutes(t *testing.T) {
	// Arrange
	banned := regexp.MustCompile(`\.(PostApiVVersionBookingCompleteId(WithBody)?|PostApiVVersionBookingRevertId|GetApiVVersionBookingCounts|GetApiVVersionWithdrawal)\(|Booking/(complete|revert|counts)\b|Withdrawal/%s/(approve|reconcile)|Withdrawal/%s/%s`)
	var offenders []string

	// Act
	for _, root := range []string{"../../lib", "../../cmds"} {
		_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") ||
				strings.HasSuffix(p, "lib/zinc/main.go") || strings.HasSuffix(p, "lib/zinc/machine.go") {
				return nil
			}
			b, _ := os.ReadFile(p)
			for i, line := range strings.Split(string(b), "\n") {
				if banned.MatchString(line) && !strings.HasPrefix(strings.TrimSpace(line), "//") {
					offenders = append(offenders, p+":"+string(rune('0'+i%10)))
				}
			}
			return nil
		})
	}

	// Assert
	if len(offenders) > 0 {
		t.Fatalf("admin-only zinc routes used outside the SDK: %v", offenders)
	}
}
