# Card hand-off, seat cleanup and recovery guarantees

How the buyer treats a held KTMB seat when card bookings are involved (WP8).

## Hand-off
- `POST Booking/buying/{id}` answering **402 `card_declined`**, **409 `card_auth_unknown`** or **409 `stale`** (Problem Details `data.code`) hands the same seat to the next pending booking. Any other refusal releases the seat.
- At most `buyer.maxCardOffersPerSeat` (3) offers or `buyer.cardOfferBudgetSeconds` (30 s) per seat; the budget and seat age (`maxSeatAgeForCardSeconds`) are re-checked before every re-offer. Offered ids go to zinc as repeated `exclude=<id>` params (max 20).

## Durable records
- **Seat release**: written ahead (Redis sorted set `buyer.pendingReleaseQueue`, 60 s lease) before the KTMB cancel, removed only when KTMB answers Cancel `status=true`. A drain loop retries due records.
- **Payment attempt**: `attempt:<bookingId>` hash holds the attempt id, the stable KTMB hold id (SHA-256 of bookingData, never raw tokens), the KTMB booking number once known, and the uncertain flag.
- The shutdown registry tracks each hold in flight; Redis closes only after tracked work has written its records (bounded by the drain deadline).

## Limits (accepted)
- **Beyond the drain budget the KTMB hold expires on its own.** If the drain deadline passes before a seat release (or a park) could be written, tin does not try to beat it: the seat lapses at KTMB's natural hold expiry, which is the backstop. The buyer logs the seat age and KTMB `bookingExpiryDateTime` to measure it.
- **Paid but never parked** (hard drain): the booking stays in Buying. The recoverer sweep also lists bookings stuck in Buying for `recoverer.stuckBuyingMinutes` (15) and reconciles them by ticket lookup. A card booking completes only when the attempt record links the ticket's KTMB booking number to the attempt, otherwise it is parked for manual intervention.
- KTMB UpdatePayment returns no booking number, so a card booking with an uncertain Pay/Complete and a lost attempt record always needs a human.

## Recovery guards
Every recovery write carries the attempt id (`attemptId` query on recovering, recover-revert, machine/revert, manual-intervention, duplicate; form field on machine/complete). zinc answers 409 `stale_attempt` when it is not the live attempt: the item is dropped, except an item with a proven KTMB booking+ticket, which is completed against its own attempt (zinc records an unpaid late ticket and never charges the newer attempt).
