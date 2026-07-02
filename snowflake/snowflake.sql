-- 1. Database create karna
CREATE DATABASE IF NOT EXISTS FMP_AIRFLOW_DATA;
USE DATABASE FMP_AIRFLOW_DATA;
USE SCHEMA PUBLIC;

-- 2. Storage Integration Setup (AWS Handshake)
-- Note: Iske baad DESC INTEGRATION chalana parta hai trust policy ke liye
CREATE OR REPLACE STORAGE INTEGRATION s3_fmp_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::account_id:role/snowflake_s3_integration_role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://fmp-airflow-bucket/stage_fmp/');

DESC INTEGRATION s3_fmp_integration;

-- 3. File Format & Stage Objects
CREATE OR REPLACE FILE FORMAT json_file_format
  TYPE = 'JSON'
  STRIP_OUTER_ARRAY = TRUE;

CREATE OR REPLACE STAGE fmp_s3_stage
  STORAGE_INTEGRATION = s3_fmp_integration
  URL = 's3://fmp-airflow-bucket/stage_fmp/'
  FILE_FORMAT = json_file_format;

-- Test integration connection
LIST @fmp_s3_stage;

-- 4. Staging / Raw Variant Table
CREATE OR REPLACE TABLE RAW_REVENUE_DATA (
    RAW_DATA VARIANT,
    LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5. Copy Data from S3 into Raw Table
COPY INTO RAW_REVENUE_DATA (RAW_DATA)
FROM @fmp_s3_stage
FILE_FORMAT = (FORMAT_NAME = json_file_format)
PATTERN = '.*\.json';

-- 6. Analytical Clean Reporting Table (Flattening)
CREATE OR REPLACE TABLE ANALYTICS_STOCK_REVENUE AS
SELECT 
    RAW_DATA:symbol::STRING AS STOCK_SYMBOL,
    RAW_DATA:date::DATE AS REPORTING_DATE,
    RAW_DATA:period::STRING AS PERIOD,
    RAW_DATA:revenue::NUMBER(18,2) AS TOTAL_REVENUE,
    RAW_DATA:revenueSegmentations AS REVENUE_SEGMENTS,
    LOAD_TIMESTAMP AS INGESTION_TIME
FROM RAW_REVENUE_DATA;

-- Verify Final Output
SELECT * FROM ANALYTICS_STOCK_REVENUE ORDER BY STOCK_SYMBOL, REPORTING_DATE DESC;