
-- 1. Create clean dataset
CREATE SCHEMA IF NOT EXISTS
  `sound-catalyst-516922-j2.h1b_clean`
OPTIONS(location = 'US');

-- 2. Create cleaned table
CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`
AS
SELECT
  source_row_id,

  NULLIF(UPPER(TRIM(case_status)), '') AS case_status,
  NULLIF(TRIM(employer_name), '') AS employer_name,
  NULLIF(TRIM(soc_name), '') AS soc_name,
  NULLIF(TRIM(job_title), '') AS job_title,

  NULLIF(UPPER(TRIM(full_time_position)), '')
    AS full_time_position,

  SAFE_CAST(prevailing_wage AS FLOAT64)
    AS prevailing_wage,

  SAFE_CAST(year AS INT64) AS year,

  NULLIF(TRIM(worksite), '') AS worksite,

  SAFE_CAST(
    NULLIF(UPPER(TRIM(lon)), 'NA')
    AS FLOAT64
  ) AS lon,

  SAFE_CAST(
    NULLIF(UPPER(TRIM(lat)), 'NA')
    AS FLOAT64
  ) AS lat

FROM
  `sound-catalyst-516922-j2.h1b_raw.h1b_petitions_raw`;
