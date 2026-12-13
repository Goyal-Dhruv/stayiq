# StayIQ – Findings

## Phase 0
- 0.1 Schema check: wanderbricks bookings = 72,247 rows; statuses: pending, confirmed, cancelled, completed. Clickstream has no "booking" event (bookings come from the bookings table).
- 0.2 Created catalog `stayiq` with schemas raw, bronze, silver, gold, ml, ai and volumes raw.landing, raw.checkpoints.
- Chat model: Meta Llama 3.3 70B Instruct (system.ai.meta-llama-3-3-70b-instruct, via Unity Gateway). Foundation models are now under AI Gateway, not Serving.
## Phase 1
- 1.1 Landing simulator: dims land in full, facts in 10 hash-sliced batches (~10% each). Fixed the guide's slicing: hashing only the first column gave empty batches for clickstream (event has 4 values); now hashing the whole row.
- booking_updates (83,068) > bookings (72,247): many bookings have several status updates → used for SCD2 in step 1.4.
- Name differences vs guide: properties.base_price (not price), destinations.destination (not name). destinations also has country, state_or_province.