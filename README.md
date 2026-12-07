# AWS Data Engineering Capstone: Fisheries Analysis

## Project goal

I built a pipeline to catalog and query historical fisheries data from Sea Around Us. The lab used three CSVs covering 1950–2018: global high seas, the Western Central Pacific high seas, and Fiji’s exclusive economic zone (EEZ). Catch weights are in tonnes and landed values are in 2010 US dollars.

## Implementation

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

| Query | Result and interpretation |
|---|---|
| Distinct area names before EEZ upload | Two values appeared: `Pacific, Western Central` from the regional file and `NULL` from the global file, which has no `area_name` column. |
| Fiji catch value in the Western Central Pacific | All 18 years from 2001 through 2018 appeared. The value ranged from $2,939,219.63 in 2007 to $14,505,395.62 in 2009. |
| Challenge query and view | The annual global high-seas value ranged from $61,889,373.46 in 2013 to $73,655,171.82 in 2017. I saved the aggregation as `fishdb.challenge`. The filter `area_name IS NULL` selects the global records and avoids counting the separate Pacific extract again. |
| Distinct area names after EEZ upload | Athena returned the two previous values plus `Fiji`, confirming that the EEZ data was readable through the same catalog table. |
| Fiji open-seas catch after crawler rerun | The query returned 18 annual values. The figure for 2007 was $67,452,422.63. This query uses the same global filter as the challenge. |
| Fiji EEZ catch | The query selected Fiji as both the catch area and the fishing entity. Annual values ranged from $50,166,499.71 in 2013 to $86,802,407.18 in 2007. |
| Combined EEZ and open-seas catch | In 2007, the two components added exactly to $154,254,829.81. Using the earlier all-high-seas export with the same filter, I checked all 18 annual totals. Thirteen matched exactly and five differed by one cent, consistent with rounding the components separately. |
| `MackerelsCatch` view preview | The preview returned ten rows. One example was 859.53 tonnes for the USA in the Western Central Pacific in 2015. The view selects common names containing “Mackerels”, including the label “Mackerels, tunas, bonitos”. |
| Country comparison by year | The USA had the largest grouped weight in 2015 (859.53 tonnes), 2016 (757.94), and 2018 (836.46). Fiji led in 2017 (649.72). The lab query uses `MAX(TotalWeight)` to compare each country's largest group within each year. |
| China filter | The query returned 16 rows from 2015–2018 across the Western Central Pacific and Fiji’s EEZ. The largest grouped weight was 96.41 tonnes in the Western Central Pacific in 2017. China’s largest EEZ group was 77.15 tonnes in the same year. |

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

## Three additional Athena queries

### 1. Western Central Pacific share of Fiji’s high-seas catch value

The share ranged from 4.36% in 2007 to 20.85% in 2009. The 2017 share was the second-highest at 18.91%. The numerator uses the regional file. The denominator uses the global high-seas file, which already covers the region.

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

Albacore ranked first at 29,993.11 tonnes, followed by yellowfin tuna (21,921.10), emperors and scavengers (18,399.82), aquatic invertebrates (11,218.12), and clams (9,183.53). The query includes all fishing entities in Fiji’s EEZ.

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
