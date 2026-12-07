
-- =====================================================
-- H1B VISA BIG DATA ANALYTICS
-- MILESTONE 5: ANALYTICS TABLES
-- =====================================================

CREATE SCHEMA IF NOT EXISTS
  `sound-catalyst-516922-j2.h1b_analytics`
OPTIONS(location = 'US');


-- 1. YEARLY SUMMARY
-- Tren jumlah petisi dan prevailing wage per tahun

CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_analytics.yearly_summary`
AS
SELECT
  year,
  COUNT(*) AS total_petitions,

  COUNTIF(case_status = 'CERTIFIED') AS certified_count,
  COUNTIF(case_status = 'CERTIFIED-WITHDRAWN')
    AS certified_withdrawn_count,
  COUNTIF(case_status = 'DENIED') AS denied_count,
  COUNTIF(case_status = 'WITHDRAWN') AS withdrawn_count,

  SAFE_DIVIDE(
    COUNTIF(case_status = 'CERTIFIED'),
    COUNT(*)
  ) AS certified_share,

  COUNTIF(
    prevailing_wage IS NOT NULL
    AND prevailing_wage > 0
  ) AS valid_wage_records,

  AVG(
    IF(prevailing_wage > 0, prevailing_wage, NULL)
  ) AS average_prevailing_wage,

  APPROX_QUANTILES(
    IF(prevailing_wage > 0, prevailing_wage, NULL),
    100
  )[OFFSET(50)] AS median_prevailing_wage

FROM
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`

WHERE year IS NOT NULL

GROUP BY year
ORDER BY year;


-- 2. STATUS BY YEAR
-- Distribusi seluruh status permohonan

CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_analytics.status_by_year`
AS
SELECT
  year,
  COALESCE(case_status, 'UNKNOWN') AS case_status,
  COUNT(*) AS petition_count

FROM
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`

WHERE year IS NOT NULL

GROUP BY year, case_status
ORDER BY year, petition_count DESC;


-- 3. TOP EMPLOYERS
-- 20 perusahaan dengan jumlah petisi terbanyak

CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_analytics.top_employers`
AS
SELECT
  employer_name,
  COUNT(*) AS total_petitions,

  COUNTIF(case_status = 'CERTIFIED') AS certified_count,
  COUNTIF(case_status = 'DENIED') AS denied_count,

  SAFE_DIVIDE(
    COUNTIF(case_status = 'CERTIFIED'),
    COUNT(*)
  ) AS certified_share

FROM
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`

WHERE employer_name IS NOT NULL

GROUP BY employer_name

ORDER BY total_petitions DESC

LIMIT 20;


-- 4. TOP JOB TITLES
-- 20 jabatan dengan jumlah petisi terbanyak

CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_analytics.top_job_titles`
AS
SELECT
  job_title,
  COUNT(*) AS total_petitions,

  COUNTIF(case_status = 'CERTIFIED') AS certified_count,
  COUNTIF(case_status = 'DENIED') AS denied_count

FROM
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`

WHERE job_title IS NOT NULL

GROUP BY job_title

ORDER BY total_petitions DESC

LIMIT 20;


-- 5. TOP WORKSITES
-- 15 lokasi kerja dengan jumlah petisi terbanyak

CREATE OR REPLACE TABLE
  `sound-catalyst-516922-j2.h1b_analytics.top_worksites`
AS
SELECT
  worksite,
  COUNT(*) AS total_petitions

FROM
  `sound-catalyst-516922-j2.h1b_clean.h1b_petitions_clean`

WHERE worksite IS NOT NULL

GROUP BY worksite

ORDER BY total_petitions DESC

LIMIT 15;
