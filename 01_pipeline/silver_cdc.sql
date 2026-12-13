-- Target table: every version of every booking
CREATE OR REFRESH STREAMING TABLE stayiq.silver.booking_history
COMMENT 'Every status version of every booking (SCD Type 2)';

-- The CDC flow: reads updates, keeps history
CREATE FLOW booking_history_cdc AS AUTO CDC INTO stayiq.silver.booking_history
FROM STREAM stayiq.bronze.booking_updates
KEYS (booking_id)                                   -- which booking
SEQUENCE BY struct(updated_at, booking_update_id)   -- order: latest update wins; id breaks ties
COLUMNS * EXCEPT (_source_file, _ingested_at, _rescued_data)
STORED AS SCD TYPE 2;