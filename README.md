# Fisheries Data Pipeline on AWS

AWS Academy Data Engineering Capstone · December 2026 · Sezim Bolotkanova · Y97VP0

## Overview

I built a pipeline to turn three historical fisheries datasets into a single Athena table. The project tracks Fiji’s catch value across fishing areas and explores which catch groups make up the largest share by weight. The source data cover 1950–2018. Catch weights are in tonnes and landed values are in 2010 US dollars.

## Data sources

| Sea Around Us file | Coverage |
|---|---|
| `SAU-GLOBAL-1-v48-0.csv` | All high seas. This is the baseline for global totals. |
| `SAU-HighSeas-71-v48-0.csv` | Western Central Pacific high seas, with more detailed catch categories. |
| `SAU-EEZ-242-v48-0.csv` | Fiji’s exclusive economic zone (EEZ), including catch by Fiji and other fishing entities. |

The Pacific extract overlaps with the global file. I used the global file alone for all-high-seas totals and the Pacific extract for regional analysis.

## Pipeline

```mermaid
flowchart LR
    CSV["Sea Around Us CSVs"] --> IDE["Python in lab IDE"]
    IDE --> S3["Parquet files in S3"]
    S3 --> Glue["AWS Glue Data Catalog"]
    Glue --> Athena["Athena SQL"]
```

Athena reads the Parquet files in S3 using the schema discovered by Glue and writes query results to a separate S3 bucket.

### Lab setup and data preparation

1. I opened the lab IDE, inspected the existing `CapstoneGlueRole`, and created two S3 buckets in `us-east-1`: `data-source-21036` for the Parquet files and `query-results-21036` for Athena output.
2. I downloaded and inspected the three CSV headers. I converted the global and regional High Seas files to Parquet with pandas and uploaded them using AWS CLI in the IDE. The IDE’s default role lacked write access, so I used the temporary lab credentials provided in AWS Details.
3. I created the `fishdb` database and the on-demand `fishcrawler` in AWS Glue. Using `CapstoneGlueRole`, the crawler scanned the data bucket and created `fishdb.data_source_21036`. I configured Athena to save query results to the results bucket.
4. I backed up the Fiji EEZ CSV, aligned its two column names with the catalog schema, saved the updated CSV and its Parquet version, and uploaded the Parquet file. I reran the crawler to update the catalog table.

The upload commands used the lab credentials file. For example, the global file was uploaded with:

```bash
AWS_SHARED_CREDENTIALS_FILE="$HOME/.aws/capstone-credentials" \
aws s3 cp SAU-GLOBAL-1-v48-0.parquet s3://data-source-21036/ --region us-east-1
```

The two column mappings used for the EEZ conversion were:

```python
df = df.rename(columns={
    "fish_name": "common_name",
    "country": "fishing_entity"
}, errors="raise")
```

## Required Athena results

### Verify the data sources

The first `SELECT DISTINCT area_name` returned two values. `Pacific, Western Central` came from the regional file, and `NULL` came from the global file, which has no `area_name` column. After I uploaded the EEZ file and reran the crawler, the same query returned a third value, `Fiji`. This confirmed that Athena could read the new data through the same table.

| Before adding Fiji EEZ | After adding Fiji EEZ |
|---|---|
| ![Athena query returns two distinct area names](Screenshots/areas-before-eez.png) | ![Athena query returns three distinct area names, including Fiji](Screenshots/areas-after-eez.png) |

After the EEZ upload, I ran a column completeness query across the catalog table. It contained **615,444 rows**. Every row had a year, while `area_name`, `area_type`, `scientific_name`, and `common_name` were each populated in **53,769 rows**. The global high-seas file does not supply these columns. The `data_layer` and `uncertainty_score` columns had **27,049** and **8,268** populated values, respectively.

![Athena column completeness query showing total rows and non-null counts](Screenshots/column-completeness.png)

### Compare Fiji’s catch values

| Query | Years returned | Main result |
|---|---|---|
| Western Central Pacific | 2001–2018 | The annual value ranged from **$2,939,219.63** in 2007 to **$14,505,395.62** in 2009. |
| All high seas | 2001–2018 | The annual value ranged from **$61,889,373.46** in 2013 to **$73,655,171.82** in 2017. I saved this query as `fishdb.challenge`. |
| Open seas after the EEZ upload | 2001–2018 | The global filter still returned 18 annual values. The figure for 2007 was **$67,452,422.63**. |
| Fiji EEZ | 2001–2018 | With Fiji as both the catch area and the fishing entity, the annual value ranged from **$50,166,499.71** in 2013 to **$86,802,407.18** in 2007. |
| Combined EEZ and open seas | 2001–2018 | The combined value peaked at **$154,254,829.81** in 2007. |

For 2007, the two components added exactly: $67,452,422.63 + $86,802,407.18 = $154,254,829.81. I compared all 18 combined values against the EEZ export and the earlier all-high-seas export, which uses the same open-seas filter. Thirteen years matched exactly. Five differed by one cent, consistent with rounding the components separately.

Challenge view definition:

```sql
CREATE OR REPLACE VIEW fishdb.challenge AS
SELECT year, fishing_entity AS Country,
       CAST(CAST(SUM(landed_value) AS DOUBLE) AS DECIMAL(38,2))
           AS ValueAllHighSeasCatch
FROM fishdb.data_source_21036
WHERE area_name IS NULL AND fishing_entity = 'Fiji' AND year > 2000
GROUP BY year, fishing_entity;
```

### Explore the mackerel catch view

The `mackerelscatch` preview returned 10 rows. The view selects common names containing “Mackerels”, including the category “Mackerels, tunas, bonitos”.

| Year | Country with the largest group | Weight (tonnes) |
|---|---|---:|
| 2015 | USA | 859.53 |
| 2016 | USA | 757.94 |
| 2017 | Fiji | 649.72 |
| 2018 | USA | 836.46 |

The country query uses `MAX(TotalWeight)`, so each number is the weight of the largest group for that country and year. The China filter returned 16 rows across both areas from 2015–2018. China’s largest groups in the Western Central Pacific and Fiji’s EEZ both occurred in 2017, at **96.41** and **77.15 tonnes**, respectively.

![Athena preview of the mackerelscatch view showing year, area, country, and weight](Screenshots/mackerels-view.png)

## Three additional Athena queries

### 1. Western Central Pacific share of Fiji’s high-seas catch value

The share ranged from 4.36% in 2007 to 20.85% in 2009. The 2017 share was the second-highest at 18.91%. The numerator uses the regional file. The denominator uses the global high-seas file, which already covers the region.

![Athena results for the Western Central Pacific share by year](Screenshots/pacific-share.png)

```sql
WITH annual_value AS (
    SELECT year,
           SUM(CASE WHEN area_name = 'Pacific, Western Central'
                    THEN landed_value ELSE 0 END) AS pacific_value,
           SUM(CASE WHEN area_name IS NULL
                    THEN landed_value ELSE 0 END) AS all_high_seas_value
    FROM fishdb.data_source_21036
    WHERE fishing_entity = 'Fiji'
      AND year BETWEEN 2001 AND 2018
      AND (area_name = 'Pacific, Western Central' OR area_name IS NULL)
    GROUP BY year
)
SELECT year,
       ROUND(pacific_value, 2) AS pacific_value_usd,
       ROUND(all_high_seas_value, 2) AS all_high_seas_value_usd,
       ROUND(100.0 * pacific_value / NULLIF(all_high_seas_value, 0), 2)
           AS pacific_share_pct
FROM annual_value
ORDER BY year;
```

### 2. Five largest catch groups in Fiji’s EEZ, 2015–2018

Albacore and yellowfin tuna were the two largest groups by weight. The query includes all fishing entities in Fiji’s EEZ.

| Catch group | Total tonnes |
|---|---:|
| Albacore | 29,993.11 |
| Yellowfin tuna | 21,921.10 |
| Emperors, scavengers | 18,399.82 |
| Aquatic invertebrates | 11,218.12 |
| Clams | 9,183.53 |

![Athena results ranking the five largest catch groups in Fiji’s EEZ](Screenshots/eez-catch-groups.png)

```sql
SELECT common_name AS fish_group,
       CAST(SUM(tonnes) AS DECIMAL(18,2)) AS total_catch_tonnes
FROM fishdb.data_source_21036
WHERE area_name = 'Fiji'
  AND year BETWEEN 2015 AND 2018
  AND common_name IS NOT NULL
GROUP BY common_name
ORDER BY SUM(tonnes) DESC, common_name
LIMIT 5;
```

### 3. Fiji’s annual catch value per tonne by area

Fiji’s EEZ catch had a higher value per tonne in all 18 years. The EEZ figure ranged from $1,762.40 in 2002 to $2,526.29 in 2007. The global high-seas figure displayed as $1,466.00 every year. That constant describes the values in this dataset at the query’s reporting precision. Each figure is the ratio of total landed value to total catch weight within its year and area.

![Athena results comparing Fiji’s EEZ and high-seas catch value per tonne](Screenshots/value-per-tonne.png)

```sql
WITH annual_catch AS (
    SELECT year,
           SUM(CASE WHEN area_name = 'Fiji' THEN landed_value END) AS eez_value,
           SUM(CASE WHEN area_name = 'Fiji' THEN tonnes END) AS eez_tonnes,
           SUM(CASE WHEN area_name IS NULL THEN landed_value END) AS high_seas_value,
           SUM(CASE WHEN area_name IS NULL THEN tonnes END) AS high_seas_tonnes
    FROM fishdb.data_source_21036
    WHERE fishing_entity = 'Fiji'
      AND year BETWEEN 2001 AND 2018
      AND (area_name = 'Fiji' OR area_name IS NULL)
    GROUP BY year
)
SELECT year,
       CAST(eez_value / NULLIF(eez_tonnes, 0) AS DECIMAL(18,2))
           AS eez_usd_per_tonne,
       CAST(high_seas_value / NULLIF(high_seas_tonnes, 0) AS DECIMAL(18,2))
           AS high_seas_usd_per_tonne
FROM annual_catch
ORDER BY year;
```
