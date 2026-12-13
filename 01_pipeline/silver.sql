-- ========== BOOKINGS (with quality rules) ==========
CREATE OR REFRESH STREAMING TABLE stayiq.silver.bookings (
  CONSTRAINT has_ids      EXPECT (booking_id IS NOT NULL AND user_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_stay   EXPECT (check_out > check_in)                           ON VIOLATION DROP ROW,
  CONSTRAINT valid_amount EXPECT (total_amount >= 0)   -- warn only: row kept, violation counted
)
COMMENT 'Cleaned bookings, one row per booking'
AS SELECT booking_id, user_id, property_id,
          CAST(check_in AS DATE)       AS check_in,
          CAST(check_out AS DATE)      AS check_out,
          datediff(CAST(check_out AS DATE), CAST(check_in AS DATE)) AS nights,
          guests_count,
          CAST(total_amount AS DOUBLE) AS total_amount,
          status,
          CAST(created_at AS TIMESTAMP) AS created_at,
          _ingested_at
FROM STREAM stayiq.bronze.bookings;

-- ========== REVIEWS (live only) ==========
CREATE OR REFRESH STREAMING TABLE stayiq.silver.reviews (
  CONSTRAINT valid_rating EXPECT (rating BETWEEN 1 AND 5)
)
COMMENT 'Live reviews only (soft-deleted removed)'
AS SELECT review_id, booking_id, property_id, user_id,
          CAST(rating AS DOUBLE)        AS rating,
          trim(comment)                 AS comment,
          CAST(created_at AS TIMESTAMP) AS created_at
FROM STREAM stayiq.bronze.reviews
WHERE is_deleted = false OR is_deleted IS NULL;

-- ========== DIMENSIONS ==========
CREATE OR REFRESH STREAMING TABLE stayiq.silver.properties
COMMENT 'Properties with clean types'
AS SELECT property_id, host_id, destination_id, title, property_type,
          CAST(base_price AS DOUBLE) AS base_price,
          max_guests, bedrooms, bathrooms,
          CAST(created_at AS TIMESTAMP) AS created_at
FROM STREAM stayiq.bronze.properties;

CREATE OR REFRESH STREAMING TABLE stayiq.silver.destinations
COMMENT 'Destinations (city), country and state'
AS SELECT destination_id, destination, country, state_or_province
FROM STREAM stayiq.bronze.destinations;

CREATE OR REFRESH STREAMING TABLE stayiq.silver.users
COMMENT 'Users. email is PII: keep it in silver only'
AS SELECT user_id, name, email, country, user_type, is_business, company_name,
          CAST(created_at AS TIMESTAMP) AS created_at
FROM STREAM stayiq.bronze.users;

CREATE OR REFRESH STREAMING TABLE stayiq.silver.hosts
COMMENT 'Hosts. email and phone are PII'
AS SELECT host_id, name, email, phone, is_verified, is_active,
          CAST(rating AS DOUBLE) AS rating, country,
          CAST(joined_at AS TIMESTAMP) AS joined_at
FROM STREAM stayiq.bronze.hosts;

CREATE OR REFRESH STREAMING TABLE stayiq.silver.payments
COMMENT 'Payments with clean types'
AS SELECT payment_id, booking_id,
          CAST(amount AS DOUBLE) AS amount,
          payment_method, status,
          CAST(payment_date AS TIMESTAMP) AS payment_date
FROM STREAM stayiq.bronze.payments;

-- ========== EVENTS: flatten nested data ==========
CREATE OR REFRESH STREAMING TABLE stayiq.silver.clickstream
COMMENT 'One row per click event, metadata flattened'
AS SELECT user_id, property_id, event,
          CAST(`timestamp` AS TIMESTAMP) AS event_time,
          metadata.device   AS device,
          metadata.referrer AS referrer
FROM STREAM stayiq.bronze.clickstream;

CREATE OR REFRESH STREAMING TABLE stayiq.silver.support_messages
COMMENT 'One row per support message'
AS SELECT ticket_id, user_id, support_agent_id, ticket_created_at,
          m.sender, m.sentiment, m.message,
          CAST(m.`timestamp` AS TIMESTAMP) AS message_time
FROM (
  SELECT ticket_id, user_id, support_agent_id,
         CAST(created_at AS TIMESTAMP) AS ticket_created_at,
         explode(messages) AS m
  FROM STREAM stayiq.bronze.customer_support_logs
);