package safelog

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// logOrError is a line that builds an error string or a log field
var logOrError = regexp.MustCompile(`fmt\.Errorf\(|errors\.New\(|\.Str\("|\.Strs\("|\.Any\("|\.Msgf\(|\.Interface\(`)

// payload is something that may echo passenger data or credentials
var payload = regexp.MustCompile(`string\((body|content|resp|bin|b)\)|\.Messages\b|\.Body\b|[Pp]assport(Number)?\b|FullName|UserData\b|BookingData\b`)

// TestNoUpstreamPayloadOrPassengerFieldInLogsOrErrors: upstream bodies, KTMB
// messages, passenger fields and hold tokens must reach a log line or an error
// string only through safelog (a length and a hash). The scan is deliberately
// crude and strict: a legitimate new use belongs in the allowlist with a reason.
func TestNoUpstreamPayloadOrPassengerFieldInLogsOrErrors(t *testing.T) {
	root := filepath.Join("..", "..")
	var bad []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() && (info.Name() == ".git" || info.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(raw), "\n") {
			trim := strings.TrimSpace(line)
			if strings.HasPrefix(trim, "//") || !logOrError.MatchString(line) || !payload.MatchString(line) {
				continue
			}
			if strings.Contains(line, "safelog.") || strings.Contains(line, "holdID(") || allowed(path, trim) {
				continue
			}
			bad = append(bad, filepath.ToSlash(path)+":"+itoa(i+1)+": "+trim)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("payloads or passenger fields reach logs/errors without safelog:\n%s", strings.Join(bad, "\n"))
	}
}

// allowed lines are reviewed: they carry no upstream payload, only a field NAME or an operator-supplied value
func allowed(path, line string) bool {
	switch {
	case strings.Contains(line, "usage: recover <passport>"): // CLI usage text, no value
		return true
	}
	return false
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
