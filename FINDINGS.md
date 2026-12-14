# StayIQ – Findings

What I measured and learned while building StayIQ on `samples.wanderbricks` (Databricks Free Edition). One line per finding, with the number behind it.

## Phase 0 · Setup

- **Dataset size:** bookings 72,247 rows; statuses pending, confirmed, cancelled, completed. Clickstream has no "booking" event, so bookings come from the bookings table.
- **Real column names differ from the docs:** `properties.base_price` (not `price`), `destinations.destination` (not `name`); destinations also has `country` and `state_or_province`.
- **`information_schema` is incomplete:** `samples.information_schema.columns` missed 5 Wanderbricks tables; reading `spark.table(t).columns` per table is reliable.
- **Layout:** one catalog `stayiq` with schemas raw, bronze, silver, gold, ml, ai, and volumes `raw.landing` and `raw.checkpoints`.
- **Models:** foundation models are now under AI Gateway, not Serving. Chat model: Meta Llama 3.3 70B Instruct (`system.ai.meta-llama-3-3-70b-instruct`); embeddings: `databricks-gte-large-en`.

## Phase 1 · Data engineering

### Landing simulator (1.1)
- Dimensions land once in full; facts arrive in 10 hash-sliced batches of ~10% each.
- Hashing only the first column left clickstream batches empty (`event` has 4 values). Hashing the whole row gives even batches.
- Batches 3 and 7 corrupt ~1% of bookings on purpose (null `user_id`, negative `total_amount`) to prove the silver rules work.
- `booking_updates` (83,068) > `bookings` (72,247): many bookings change several times, which feeds the SCD Type 2 history.

### Bronze (1.2)
- One Lakeflow pipeline (`stayiq_pipeline`, triggered, serverless) with Auto Loader on 10 tables. Batch 0 bronze counts matched landing exactly (e.g. users 124,509, bookings 7,278, clickstream 10,024).
- The new pipeline editor creates its own folder with sample code and a tests path. Fixed by pointing the root folder and source path at `stayiq/01_pipeline` and removing the test path.
- Audit columns: `_source_file` traces every row to its landing file; `_ingested_at` records load time.
- Bronze profile (1,000 rows): `_rescued_data` empty, no duplicate `booking_id`, amounts 101–1,049, timestamps land as ISO strings (cast in silver).

### Silver (1.3)
- Reviews 10,070 → 10,020 (50 soft-deleted removed). Support logs 201 tickets → 804 messages after explode (~4 per ticket).
- A second run with no new files reprocessed nothing: Auto Loader only reads new files.
- 0 NULLs after casting dates; stays are 1–9 nights.
- **Data limitation:** every clickstream event has the same timestamp (2025-09-04 23:26:54), so a daily funnel is meaningless. Gold builds the funnel by device × referrer instead.

### CDC (1.4)
- AUTO CDC, SCD Type 2, `SEQUENCE BY struct(updated_at, booking_update_id)` (id breaks timestamp ties).
- `__START_AT` / `__END_AT` hold the sequence struct, not a plain date; use `.updated_at` when a date is needed.
- ~1% of versions keep the same status: guest-count and amount edits (e.g. booking 6170: guests 3→4→3, amount 281→303→211). Kept full history rather than tracking status only.

### Gold (1.5)
- 7 materialized views: dim_property, dim_user, fact_bookings, daily_kpis, funnel_by_segment, property_engagement, property_reviews.
- `fact_bookings` rows = unique `booking_id` (joins created no duplicates); 0 bookings without a destination.
- **Synthetic clickstream:** 12 device × referrer segments with ~equal users and events; clicks exceed views in 8 of 12 segments, which a real funnel can't do. No funnel insight is claimed.

### Orchestration and quality (1.6)
- Lakeflow Job `stayiq_daily`: landing_simulator → run_pipeline → data_quality_checks, serverless. First run 5 min; later quality checks ~15 s.
- **10 batches, 10 green runs, gap = 0 every time** between landed files and bronze (an assert fails the job otherwise). Final bronze bookings 72,247 = the full source table.
- **Quality rules proven:** batch 3 → 71 rows dropped (null `user_id`); batch 7 → 77 more; clean batches dropped 0. Final silver 72,099 = 72,247 − 148.
- Negative amounts are kept and counted, not dropped (warn-only rule): 63 rows after batch 3 (≈1%, minus rows that also had a null `user_id`).
- **Out-of-order CDC test:** 13,416 bookings received an older update in a later batch. History still has exactly one current row per booking (47,726) and 0 current rows that differ from the latest update.
- Every update became exactly one version: 47,726 current rows + 35,342 transitions = 83,068 = all of `booking_updates`.
- Final status paths: confirmed→completed 14,689 · pending→confirmed 7,690 · pending→pending 7,634 (edits) · pending→cancelled 3,831 · confirmed→cancelled 1,498. Nothing leaves cancelled or completed.
- After batch 0, 67 bookings seemed to jump pending→completed; once all batches arrived, the missing "confirmed" update filled the gap. Partial history shows skipped states; complete history is clean.

### Governance (1.7)
- Table comments are written in `gold.sql` (`COMMENT` clause), so they survive every pipeline refresh; a hand-run `COMMENT ON` on a pipeline table would not.
- Each materialized view has a hidden backing table (`__materialization_mat_…`) visible in `information_schema`; never query or drop it.
- 10 PII columns tagged `pii` (email, phone, name of hosts and users) in **both bronze and silver**. Gold has no PII (`dim_user` drops name and email). `users.company_name` is not personal data and is not tagged. Tags are kept in `00_setup/governance` so they can be re-applied.
- Lineage runs pipeline → bronze.bookings → silver.bookings → fact_bookings (+ dim_property) → daily_kpis; the quality notebook appears as a consumer automatically.

## ML signal check (before choosing the ML problem)

`00_setup/ml_signal_check` tested five candidate problems on the full dataset.

- **Cancellation:** ROC-AUC 0.52 with a time split (0.53 without user history) → no signal. Dropped.
- **Booking price:** corr(nightly price, property base_price) = 0.01 → what a guest pays is random relative to the property. The R² of 0.56 for nightly price is an artefact (nightly = total / nights).
- **Property base_price:** R² 0.91 from bedrooms, bathrooms, max_guests, type, country → the one real structure (probably the generator's own rule).
- **Amenities:** average base_price is 181 at every amenity count → no price effect.
- **Reviews:** 99,793 reviews but only 15 distinct texts, each averaging rating ≈ 3.20 → templated, no information.
- **Support:** 7,600 messages, 6,299 distinct (83% unique) → the only real free text. Sentiment labels are messy (21 values with typos). Negative support vs cancellation: 0.73 vs 0.67, ~1.3 standard errors, not significant.
- **Payments:** no payment → 99.5% cancelled, refunded → 100% → a generator rule, and payments arrive ~27 days after booking (leakage).
- **Decision:** ML = Fair Price Advisor (regression on base_price: suggest a price for new listings, flag listings priced >30% from the model). GenAI works on support conversations, not reviews.