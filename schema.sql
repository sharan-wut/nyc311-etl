-- schema.sql
-- Star schema for the NYC 311 + weather project.
-- The pipeline is a full refresh: dropping and recreating makes reruns
-- deterministic and prevents duplicate rows during development.

DROP TABLE IF EXISTS fact_requests CASCADE;
DROP TABLE IF EXISTS fact_weather_daily CASCADE;
DROP TABLE IF EXISTS dim_complaint_type CASCADE;
DROP TABLE IF EXISTS dim_borough CASCADE;
DROP TABLE IF EXISTS dim_agency CASCADE;

-- ---------------------------------------------------------------------------
-- Dimensions
-- ---------------------------------------------------------------------------
CREATE TABLE dim_agency (
    agency_id   INT PRIMARY KEY,
    agency_code TEXT,
    agency_name TEXT
);

CREATE TABLE dim_borough (
    borough_id   INT PRIMARY KEY,
    borough_name TEXT
);

CREATE TABLE dim_complaint_type (
    complaint_type_id INT PRIMARY KEY,
    complaint_type    TEXT,
    descriptor        TEXT
);

-- ---------------------------------------------------------------------------
-- Facts
-- ---------------------------------------------------------------------------
CREATE TABLE fact_requests (
    unique_key             BIGINT PRIMARY KEY,
    created_at             TIMESTAMP,
    closed_at              TIMESTAMP,
    agency_id              INT REFERENCES dim_agency(agency_id),
    borough_id             INT REFERENCES dim_borough(borough_id),
    complaint_type_id      INT REFERENCES dim_complaint_type(complaint_type_id),
    status                 TEXT,
    status_group           TEXT,
    open_data_channel_type TEXT,
    incident_zip           VARCHAR(5),
    latitude               DOUBLE PRECISION,
    longitude              DOUBLE PRECISION,
    resolution_hours       DOUBLE PRECISION,
    created_hour           INT,
    created_weekday        TEXT,
    is_weekend             BOOLEAN,
    sla_breach             BOOLEAN,
    is_outlier             BOOLEAN,
    created_date_only      DATE
);

CREATE TABLE fact_weather_daily (
    weather_date     DATE PRIMARY KEY,
    temp_max_c       DOUBLE PRECISION,
    temp_min_c       DOUBLE PRECISION,
    precipitation_mm DOUBLE PRECISION
);

-- These indexes support the date-range, borough, complaint-type, and agency
-- queries in queries.sql without scanning the entire fact table each time.
CREATE INDEX idx_fact_requests_created_date
    ON fact_requests(created_date_only);

CREATE INDEX idx_fact_requests_borough
    ON fact_requests(borough_id);

CREATE INDEX idx_fact_requests_complaint_type
    ON fact_requests(complaint_type_id);

CREATE INDEX idx_fact_requests_agency
    ON fact_requests(agency_id);
