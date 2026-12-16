package lib

import "regexp"

// identifierLike matches a token of 5+ letters/digits that contains a digit:
// passport, booking, ticket and phone numbers, hold tokens. KTMB echoes the
// passenger's passport number inside its duplicate-passport rejection, so an
// upstream message must never reach a log or an error string as is.
var identifierLike = regexp.MustCompile(`[A-Za-z0-9]*[0-9][A-Za-z0-9]*`)

// RedactText masks identifier-like tokens (see identifierLike) and keeps the words
func RedactText(s string) string {
	return identifierLike.ReplaceAllStringFunc(s, func(tok string) string {
		if len(tok) < 5 {
			return tok
		}
		return "[redacted]"
	})
}

// RedactMessages is RedactText over every message of an upstream KTMB response
func RedactMessages(msgs []string) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = RedactText(m)
	}
	return out
}
