# Card hand-off, seat cleanup and recovery guarantees

How the buyer treats a held KTMB seat when card bookings are involved (WP8).

## Hand-off

- `POST Booking/buying/{id}` answering **402 `card_declined`**, **409 `card_auth_unknown`** or **409 `stale`** (Problem Details `data.code`) hands the same seat to the next pending booking. Any other refusal releases the seat.
- At most `buyer.maxCardOffersPerSeat` (3) offers or `buyer.cardOfferBudgetSeconds` (30 s) per seat; the budget and seat age (`maxSeatAgeForCardSeconds`) are re-checked before every re-offer. Offered ids go to zinc as repeated `exclude=<id>` params (max 20).

## Durable records

- **Hold guard** (`buyer-pending-release` sorted set, `guard: true`): written the moment a hold is claimed, BEFORE any zinc or KTMB call, due after 2 minutes, pushed out every 30 s by a heartbeat while the buyer lives (so only a dead or cut-off buyer's guard ever falls due). Removed when the cleanup's own record takes over, or right before Pay starts. That drop is conditional: if a drain already claimed the guard, the drop fails and the Pay is NOT attempted (the seat is being cancelled). A buyer that is cut off by a hard drain, or dies, leaves it behind and any buyer's drain releases the seat once it is due.
- **Seat release**: written ahead (same sorted set, 60 s lease) before the KTMB cancel, removed only when KTMB answers Cancel `status=true`. A drain loop retries due records. Every pre-purchase exit, including a ticket-less Pay refusal, goes through this one cleanup.
- **Pay intent** (`buyer-paying` sorted set + `paying:<bookingId>` key): written right before KTMB Pay, after the pay fence and before the hold guard is dropped. It is the encrypted recover record already flagged uncertain, due after 5 minutes. The buyer removes it once the booking is completed in zinc or the recover record is queued, and withdraws it (with the key) when KTMB refuses Pay with a known, revertable answer. If the buyer never finishes (a hard drain closed Redis before the park, or the process died), the drain promotes it to the recover queue as an uncertain item dated from when Pay began. If the intent cannot be written, Pay is not attempted and the seat is released.
- **Payment attempt**: `attempt:<bookingId>` hash holds the attempt id, the stable KTMB hold id (SHA-256 of bookingData, never raw tokens), the KTMB booking number once known, and the uncertain flag.
- The shutdown registry tracks each hold in flight; Redis closes only after tracked work has written its records (bounded by the drain deadline). The records above are what survive when that deadline passes first. The zinc complete retries stop sleeping once the drain budget is spent, so the park starts at once.

## Limits (accepted)

- A seat whose guard and release record both missed the write (Redis already gone) lapses at KTMB's natural hold expiry. The buyer logs the seat age and KTMB `bookingExpiryDateTime` to measure it.
- **Paid but never parked** (hard drain): the pay intent promotes an uncertain recover record within 5 minutes; the recoverer sweep also lists bookings stuck in Buying for `recoverer.stuckBuyingMinutes` (15) and reconciles them by ticket lookup. A card booking completes only when the attempt record links the ticket's KTMB booking number to the attempt, otherwise it is parked for manual intervention.
- KTMB UpdatePayment returns no booking number, so a card booking with an uncertain Pay/Complete and a lost attempt record always needs a human.
- An item rebuilt by the sweep (never queued) is held as uncertain from its first sighting unless Redis positively shows the buyer never reached Pay (a card booking whose attempt record survives and no pay marker was left). The wait does not spend the item's attempt budget.
- A rebuilt recovery item gets its uncertain flag and time from the attempt record, the `paying:` key, or zinc's `paymentAttemptUncertainAt` (earlier time wins) / `paymentAttemptUncertain` (first sighting, stored, so the grace never restarts).

## Recovery guards

Every recovery write carries the attempt id (`attemptId` query on recovering, recover-revert, machine/revert, manual-intervention, duplicate; form field on machine/complete). zinc answers 409 `stale_attempt` when it is not the live attempt: the item is dropped, except an item with a proven KTMB booking+ticket, which is completed against its own attempt (zinc records an unpaid late ticket and never charges the newer attempt).

A Pending booking is back in the pipeline: an item for it without a proven ticket is dropped, and an uncertain one is dropped after the recoverer recycled that booking itself (it records each recycle for 2 hours). A proven ticket on a Pending booking, or an uncertain outcome nobody recycled, still goes to a human.

Every manual-intervention POST carries `expectedStatus` (the status the decision was made in); zinc re-checks it inside the transition's transaction and refuses with 400/409 when the booking moved (tin then drops the item). A recycle is recorded per booking AND attempt for 2 hours, so a later attempt's uncertain item is never swallowed by an earlier attempt's recycle.

## Logs

Neither the decrypted reserve DTO (KTMB session and hold tokens) nor upstream KTMB messages are logged raw: messages go through `lib.RedactMessages`, which masks identifier-like tokens (passport, booking, ticket and phone numbers) and keeps the words.
