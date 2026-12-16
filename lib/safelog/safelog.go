// Package safelog makes upstream payloads safe to put in a log line or an error
// string. A KTMB or zinc body or message can echo the passenger's name, passport
// number or session tokens, so none of it is ever logged: only its length and a
// short SHA-256 prefix, enough to tell two payloads apart and to correlate them
// with a captured copy, never enough to read them.
package safelog

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Body fingerprints a response body
func Body(b []byte) string {
	sum := sha256.Sum256(b)
	return fmt.Sprintf("len=%d sha256=%s", len(b), hex.EncodeToString(sum[:4]))
}

// Text fingerprints a string payload
func Text(s string) string { return Body([]byte(s)) }

// Messages fingerprints every message of an upstream KTMB response
func Messages(msgs []string) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = Text(m)
	}
	return out
}
