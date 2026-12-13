-- ========== DIMENSIONS ==========
CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.dim_property AS
SELECT p.property_id, p.title, p.property_type, p.base_price, p.host_id,
       d.destination, d.country
FROM stayiq.silver.properties p
LEFT JOIN stayiq.silver.destinations d ON p.destination_id = d.destination_id;

CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.dim_user AS
SELECT user_id, country, user_type, is_business, created_at     -- no name/email: PII stays in silver
FROM stayiq.silver.users;

-- ========== FACT ==========
CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.fact_bookings AS
SELECT b.booking_id, b.user_id, b.property_id, b.check_in, b.check_out, b.nights,
       b.guests_count, b.total_amount, b.status, b.created_at,
       p.destination, p.country,
       IF(lower(b.status) = 'cancelled', 1, 0) AS is_cancelled
FROM stayiq.silver.bookings b
LEFT JOIN stayiq.gold.dim_property p USING (property_id);

-- ========== AGGREGATES ==========
CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.daily_kpis AS
SELECT check_in AS stay_date,
       destination,
       COUNT(*)                                    AS bookings,
       SUM(is_cancelled)                           AS cancellations,
       SUM(IF(is_cancelled = 0, total_amount, 0))  AS revenue,
       AVG(total_amount / NULLIF(nights, 0))       AS avg_nightly_rate
FROM stayiq.gold.fact_bookings
GROUP BY ALL;

-- clickstream timestamps are all on one day, so the funnel is by segment, not by date
CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.funnel_by_segment AS
SELECT device, referrer,
       count_if(event = 'search') AS searches,
       count_if(event = 'filter') AS filters,
       count_if(event = 'view')   AS views,
       count_if(event = 'click')  AS clicks,
       count(DISTINCT user_id)    AS users
FROM stayiq.silver.clickstream
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.property_engagement AS
WITH c AS (
  SELECT property_id, count_if(event = 'view') AS views, count_if(event = 'click') AS clicks
  FROM stayiq.silver.clickstream GROUP BY ALL),
bk AS (
  SELECT property_id, count(*) AS bookings, sum(is_cancelled) AS cancellations
  FROM stayiq.gold.fact_bookings GROUP BY ALL)
SELECT p.property_id, p.title, p.destination, p.country,
       coalesce(c.views, 0) AS views, coalesce(c.clicks, 0) AS clicks,
       coalesce(bk.bookings, 0) AS bookings, coalesce(bk.cancellations, 0) AS cancellations
FROM stayiq.gold.dim_property p
LEFT JOIN c  USING (property_id)
LEFT JOIN bk USING (property_id);

CREATE OR REFRESH MATERIALIZED VIEW stayiq.gold.property_reviews AS
SELECT property_id, count(*) AS review_count, avg(rating) AS avg_rating,
       max(created_at) AS latest_review
FROM stayiq.silver.reviews
GROUP BY property_id;