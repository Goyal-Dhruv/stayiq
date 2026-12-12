# StayIQ – Findings

## Phase 0
- 0.1 Schema check: wanderbricks bookings = 72,247 rows; statuses: pending, confirmed, cancelled, completed. Clickstream has no "booking" event (bookings come from the bookings table).
- 0.2 Created catalog `stayiq` with schemas raw, bronze, silver, gold, ml, ai and volumes raw.landing, raw.checkpoints.
- Chat model: Meta Llama 3.3 70B Instruct (system.ai.meta-llama-3-3-70b-instruct, via Unity Gateway). Foundation models are now under AI Gateway, not Serving.