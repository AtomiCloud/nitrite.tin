# Card hand-off, seat cleanup and recovery guarantees

How the buyer treats a held KTMB seat when card bookings are involved (WP8).

## Hand-off

- `POST Booking/buying/{id}` answering **402 `card_declined`**, **409 `card_auth_unknown`** or **409 `stale`** (Problem Details `data.code`) hands the same seat to the next pending booking. Any other refusal releases the seat.
- At most `buyer.maxCardOffersPerSeat` (3) offers or `buyer.cardOfferBudgetSeconds` (30 s) per seat; the budget and seat age (`maxSeatAgeForCardSeconds`) are re-checked before every re-offer. Offered ids go to zinc as repeated `exclude=<id>` params (max 20).

## Where the durable state lives

Everything whose loss would change a seat or money decision is on the **STATE** cache (`cache.STATE`, default `tin-statecache:6379`, password `ATOMI_CACHE__STATE__PASSWORD` from secret `nitrite-statecache-password` key `STATECACHE` (not `nitrite-cache-passwords`)), which MUST be a persistent, non-evicting instance. The cache-mode MAIN evicts keys independently, so a half-lost pair of keys would read as a decision. Keys on STATE:

- `buyer:hold:<holdId>`: hold claim and done markers (a duplicated queue message must never reach Buy twice)
- `buyer-pending-release` (sorted set): seat release records and hold guards
- `buyer-pending-release:owners` (hash): the guard ownership tokens
- `buyer-paying` (sorted set): the pay-intent outbox
- `paying:<bookingId>:<attemptId|->`: the Pay-began markers
- `attempt:<bookingId>` (hash): attempt records (current pointer, KTMB booking number, uncertain, NoPay)
- `{ps}:prober:release` (list): the prober's failed-dry-run hold-release records
- `nitrite.tin:terminator:cancel-confirmed` (hash): one durable record per termination, written BEFORE KTMB is touched: phase `started` -> `cancelling` (written before the cancel is sent) -> `confirmed` (KTMB confirmed; report to zinc outstanding). The sweep resumes unfinished records by reconciling against KTMB state (ticket already cancelled: confirm it; still active: cancel; vanished after a cancel was sent: ALERT, neither re-cancel nor confirm). Unacknowledged confirmations are reported until zinc acks (retryable: 409, 5xx, network, a 404 without `booking_not_found`); an acknowledged record is KEPT as proof so a duplicate job never re-cancels; a permanent refusal (400, or 404 `booking_not_found`) is kept as `rejected`, stops retrying, logs an ALERT and needs manual handling
- `<terminator queue>:processing` (list, STREAM cache): the reliable-queue list a claimed terminate job sits in until handled; recovered into the queue at start
- `recover` (list, `recoverer.queueName`): the recover queue; it holds proven ticket numbers
- `recovery:recycled:<bookingId>:<attemptId|->`: recycle history
- `nitrite.tin:ktmb-wallet-low`: the wallet-low flag that turns a Duplicate refund into a hold

Pure caches (the KTMB login session, counts, pools, stores) stay on MAIN. The code is conservative regardless: the guard needs its ownership token PRESENT (a missing token, member or hash means no Pay), and "Pay never ran" needs the buyer's explicit NoPay record (a lost pay marker or outbox is never read as absence).

## Durable records

- **Hold guard** (`buyer-pending-release` sorted set, `guard: true`): written the moment a hold is claimed, BEFORE any zinc or KTMB call, due after 2 minutes, pushed out every 30 s by a heartbeat while the buyer lives (so only a dead or cut-off buyer's guard ever falls due). Removed when the cleanup's own record takes over, or right before Pay starts. That drop is conditional: ownership is an explicit claim (the buyer writes a token into the `buyer-pending-release:owners` hash with its guard; the drain's claim removes it in the same Lua script; a buyer's refresh and drop require its token to be PRESENT, never a clock, a score or the absence of a claim entry), so a drainer with a skewed clock can at worst claim early, and a claimed guard is never mistaken for the buyer's own. If a drain claimed the guard the drop fails and the Pay is NOT attempted (the seat is being cancelled). A buyer that is cut off by a hard drain, or dies, leaves it behind and any buyer's drain releases the seat once it is due.
- **Seat release**: written ahead (same sorted set, 60 s lease) before the KTMB cancel, removed only when KTMB answers Cancel `status=true`. A drain loop retries due records. Every pre-purchase exit, including a ticket-less Pay refusal, goes through this one cleanup.
- **Pay intent** (`buyer-paying` sorted set + `paying:<bookingId>:<attemptId|->` key (per attempt; a withdrawal deletes the marker only if it is still the one that Pay wrote)): written right before KTMB Pay, after the pay fence and before the hold guard is dropped. It is the encrypted recover record already flagged uncertain, due after 5 minutes. The buyer removes it once the booking is completed in zinc or the recover record is queued, and withdraws it (with the key) when KTMB refuses Pay with a known, revertable answer. If the buyer never finishes (a hard drain closed Redis before the park, or the process died), the drain promotes it to the recover queue as an uncertain item dated from when Pay began. If the intent cannot be written, Pay is not attempted and the seat is released.
- **Payment attempt**: `attempt:<bookingId>` hash holds the attempt id, the stable KTMB hold id (SHA-256 of bookingData, never raw tokens), the KTMB booking number once known, and the uncertain flag.
- The shutdown registry tracks each hold in flight; Redis closes only after tracked work has written its records (bounded by the drain deadline). The records above are what survive when that deadline passes first. The zinc complete retries stop sleeping once the drain budget is spent, so the park starts at once.

## Limits (accepted)

- A seat whose guard and release record both missed the write (Redis already gone) lapses at KTMB's natural hold expiry. The buyer logs the seat age and KTMB `bookingExpiryDateTime` to measure it.
- **Paid but never parked** (hard drain): the pay intent promotes an uncertain recover record within 5 minutes; the recoverer sweep also lists bookings stuck in Buying for `recoverer.stuckBuyingMinutes` (15) and reconciles them by ticket lookup. A card booking completes only when the attempt record links the ticket's KTMB booking number to the attempt, otherwise it is parked for manual intervention.
- KTMB UpdatePayment returns no booking number, so a card booking with an uncertain Pay/Complete and a lost attempt record always needs a human.
- An item rebuilt by the sweep (never queued) is held as uncertain from its first sighting unless Redis positively shows the buyer never reached Pay (the attempt record carries the buyer's explicit NoPay and no pay marker was left; a surviving attempt record alone is not evidence). The wait does not spend the item's attempt budget.
- A rebuilt recovery item gets its uncertain flag and time from the attempt record, the `paying:` key, or zinc's `paymentAttemptUncertainAt` (earlier time wins) / `paymentAttemptUncertain` (first sighting, stored, so the grace never restarts).

## Recovery guards

Every recovery write carries the attempt id (`attemptId` query on recovering, recover-revert, machine/revert, manual-intervention, duplicate; form field on machine/complete). zinc answers 409 `stale_attempt` when it is not the live attempt: the item is dropped, except an item with a proven KTMB booking+ticket, which is completed against its own attempt (zinc records an unpaid late ticket and never charges the newer attempt).

A Pending booking is back in the pipeline: an item for it without a proven ticket is dropped, and an uncertain one is dropped after the recoverer recycled that booking itself (it records each recycle for 2 hours). A proven ticket on a Pending booking, or an uncertain outcome nobody recycled, still goes to a human.

Every manual-intervention POST carries `expectedStatus` (the status the decision was made in); zinc re-checks it inside the transition's transaction and answers 409 `data.code=stale_status` when the booking moved: only that answer (and `stale_attempt`) drops the item. Any other refusal (`attempt_required`, a 400, a 5xx) is a failure: it is retried and escalates. The max-attempts park reads the booking first and parks only a booking the robot still holds (Recovering/Buying), with that status as `expectedStatus`. A recycle is recorded per booking AND attempt for 2 hours, so a later attempt's uncertain item is never swallowed by an earlier attempt's recycle.

## Logs

Upstream payloads and passenger fields never reach a log line or an error string. KTMB and zinc bodies and KTMB `messages` are printed only as a length and a short SHA-256 prefix (`lib/safelog`); the decrypted reserve DTO is never logged (only the hashed hold id, date, time, direction); the passport number is not interpolated anywhere. `lib/safelog/guard_test.go` scans every non-test Go file and fails on a log field or error that formats `string(body)`, `.Messages`, `.Body`, a passport/name field or a token without going through `safelog`.

## Terminator: one worker per booking

- `nitrite.tin:terminator:lease:<bookingId>` (STATE): a cross-pod lease (`SET NX PX` with an owner token, renewed while working, released by Lua compare-and-delete). Only the holder may talk to KTMB about that booking, and every write to the termination record is conditional on still holding it, so two overlapping pods can never both submit a cancel. A lost lease cancels the in-flight work; the next worker reconciles from KTMB's state first.
- A cancel that was sent recently is not repeated for `cancelSettle` (3 min) even if KTMB still lists the ticket active: it may still be in flight.
- KTMB ticket status is read against explicit vocabularies (`terminator.activeStatuses`, `terminator.cancelledStatuses`, exact, case-insensitive). Anything else (pending, unfamiliar, empty) is ambiguous: ALERT and retry, never cancelled and never confirmed.
- The terminator Deployment uses the `Recreate` strategy (belt and braces; the lease is the real guard). The drain-budget CI gate allows `Recreate` for the terminator only.

## Multi-slot / party ("feature") rows

See `docs/contributor/buyer/features/multi-slot.mdx`. In short: with `buyer.slotAware` on and zinc reporting `multiSlot` + `payFence`,
five more 409 codes (`booking_not_pending`, `slot_not_acceptable`, `party_pinned`, `slot_required`, `passenger_busy`) hand the seat on
(feature rows only); the Pay is preceded by `machine/paying` and any failure after it is uncertain; the recover items of such rows live
on the leased `recover-feature` queue on the STATE cache (never the plain `recover` list).
