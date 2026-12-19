package lib

// RecoverDto is a recovery work item for a booking whose KTMB purchase hit a
// conflict (duplicate passport) or whose captured ticket could not be reported
// back to zinc. Pushed by the buyer onto the recover queue, drained by the
// recoverer. BookingNo/TicketNo are set only when the KTMB purchase is known
// to have succeeded — the recoverer can then force-complete without scanning.
type RecoverDto struct {
	BookingId      string `json:"bookingId"`
	Direction      string `json:"direction"`
	Date           string `json:"date"`
	Time           string `json:"time"`
	FullName       string `json:"fullName"`
	Gender         string `json:"gender"`
	PassportExpiry string `json:"passportExpiry"`
	PassportNumber string `json:"passportNumber"`
	BookingNo      string `json:"bookingNo"`
	TicketNo       string `json:"ticketNo"`
	Attempts       int    `json:"attempts"`
	// AttemptId is the card payment attempt zinc bound at buying (empty for
	// wallet bookings); the recoverer sends it back on complete
	AttemptId string `json:"attemptId,omitempty"`
	// Uncertain marks a Pay/Complete whose outcome is unknown (the ticket may
	// exist); the recoverer must not recycle or refund it until reconciled.
	// UncertainAt (RFC3339) is when it was parked.
	Uncertain   bool   `json:"uncertain,omitempty"`
	UncertainAt string `json:"uncertainAt,omitempty"`
	// Feature marks a multi-slot / party booking's item (docs/plans/multi-slot-booking.md):
	// it is routed to the leased feature queue and handled by the fence rules.
	Feature bool `json:"feature,omitempty"`
	// PayToken is the buyer's pay-grant token for this attempt (the holder of attemptId +
	// payToken is the only one that may write `verified` evidence). Feature rows only.
	PayToken string `json:"payToken,omitempty"`
	// EvidencePending: BookingNo/TicketNo came from KTMB Complete (Time is the train) but
	// zinc has not committed the verified evidence yet; any worker retries the write.
	EvidencePending bool `json:"evidencePending,omitempty"`
	// EvidenceKind is the kind of evidence (verified / observed) the numbers of a scan-discovered
	// item are to be recorded as; stored with the numbers so retries and dead letters keep it.
	EvidenceKind string `json:"evidenceKind,omitempty"`
	// Reconstructed marks an item rebuilt from zinc by the sweep (never queued, so
	// never serialized): nothing the buyer knew about Pay came with it
	Reconstructed bool `json:"-"`
}
