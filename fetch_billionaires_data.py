import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, year, current_date, abs as spark_abs, lit
from datetime import datetime

spark = SparkSession.builder.appName("billionaire-data").getOrCreate()

# Fetch CSV using pandas
url = "https://raw.githubusercontent.com/Darpanjiyani/Comprehensive-Analysis-of-Billionaire-s-Wealth/refs/heads/main/Billionaires%20Statistics%20Dataset.csv"
print("Fetching data from GitHub...")
pdf = pd.read_csv(url)

print(f"Data fetched successfully!")
print(f"Shape: {pdf.shape}")
print(f"Columns: {list(pdf.columns)}")

# Convert pandas DataFrame to Spark DataFrame
sdf = spark.createDataFrame(pdf)

# Write as Delta table to Unity Catalog
print("Creating Delta table...")
sdf.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("claudexdb.raw.billionaires_statistics")

print("Delta table 'claudexdb.raw.billionaires_statistics' created successfully!")
print(f"Table contains {sdf.count()} rows")

# Task 2: Data Quality Checks
print("\n" + "="*60)
print("TASK 2: PERFORMING DATA QUALITY CHECKS")
print("="*60)

raw_sdf = spark.table("claudexdb.raw.billionaires_statistics")

dq_checks = {}

# 1. Null value checks
print("\n1. Null Value Checks:")
critical_columns = ["rank", "personName", "finalWorth", "gender", "countryOfCitizenship"]
for col_name in critical_columns:
    null_count = raw_sdf.filter(col(col_name).isNull()).count()
    null_pct = (null_count / raw_sdf.count()) * 100
    dq_checks[f"null_{col_name}"] = {"count": null_count, "percentage": round(null_pct, 2)}
    print(f"   - {col_name}: {null_count} nulls ({null_pct:.2f}%)")

# 2. Duplicate person checks
print("\n2. Duplicate Checks:")
total_rows = raw_sdf.count()
unique_persons = raw_sdf.select("personName").distinct().count()
duplicate_persons = total_rows - unique_persons
dq_checks["duplicate_persons"] = {"count": duplicate_persons, "percentage": round((duplicate_persons/total_rows)*100, 2)}
print(f"   - Total rows: {total_rows}")
print(f"   - Unique persons: {unique_persons}")
print(f"   - Duplicate records: {duplicate_persons}")

# 3. Rank validation
print("\n3. Rank Validation:")
rank_nulls = raw_sdf.filter(col("rank").isNull()).count()
rank_duplicates = raw_sdf.groupBy("rank").count().filter(col("count") > 1).count()
dq_checks["rank_nulls"] = rank_nulls
dq_checks["rank_duplicates"] = rank_duplicates
print(f"   - Null ranks: {rank_nulls}")
print(f"   - Duplicate ranks: {rank_duplicates}")

# 4. Age validation (should be between 18 and 120)
print("\n4. Age Validation (expected: 18-120):")
invalid_ages = raw_sdf.filter((col("age").isNotNull()) & ((col("age") < 18) | (col("age") > 120))).count()
age_nulls = raw_sdf.filter(col("age").isNull()).count()
dq_checks["invalid_ages"] = invalid_ages
dq_checks["age_nulls"] = age_nulls
print(f"   - Invalid ages: {invalid_ages}")
print(f"   - Null ages: {age_nulls}")

# 5. Financial worth validation (should be positive)
print("\n5. Financial Worth Validation (expected: > 0):")
invalid_worth = raw_sdf.filter(col("finalWorth") <= 0).count()
dq_checks["invalid_worth"] = invalid_worth
print(f"   - Invalid worth values: {invalid_worth}")

# 6. Gender validation (should be M or F)
print("\n6. Gender Validation (expected: M or F):")
invalid_gender = raw_sdf.filter(~col("gender").isin(["M", "F"])).count()
gender_nulls = raw_sdf.filter(col("gender").isNull()).count()
dq_checks["invalid_gender"] = invalid_gender
dq_checks["gender_nulls"] = gender_nulls
print(f"   - Invalid gender values: {invalid_gender}")
print(f"   - Null genders: {gender_nulls}")

# 7. Status validation
print("\n7. Status Validation:")
valid_statuses = raw_sdf.select("status").distinct().collect()
status_values = [row['status'] for row in valid_statuses]
dq_checks["valid_statuses"] = status_values
print(f"   - Valid status values found: {status_values}")

# 8. Date format validation
print("\n8. Date Format Validation:")
date_nulls = raw_sdf.filter(col("date").isNull()).count()
unique_dates = raw_sdf.select("date").distinct().count()
dq_checks["date_nulls"] = date_nulls
dq_checks["unique_dates"] = unique_dates
print(f"   - Null dates: {date_nulls}")
print(f"   - Unique dates: {unique_dates}")

# 9. Consistency check: age vs birthYear
print("\n9. Age vs BirthYear Consistency:")
consistency_check = raw_sdf.filter(
    (col("age").isNotNull()) & (col("birthYear").isNotNull()) &
    (spark_abs(col("age") - (2023 - col("birthYear"))) > 2)
).count()
dq_checks["age_birthyear_mismatch"] = consistency_check
print(f"   - Records with age/birthYear mismatch (>2 years): {consistency_check}")

# 10. Geographic validation
print("\n10. Geographic Data Completeness:")
country_nulls = raw_sdf.filter(col("country").isNull()).count()
city_nulls = raw_sdf.filter(col("city").isNull()).count()
dq_checks["country_nulls"] = country_nulls
dq_checks["city_nulls"] = city_nulls
print(f"   - Null countries: {country_nulls}")
print(f"   - Null cities: {city_nulls}")

# Task 3: Create Enriched Table in ENR Schema
print("\n" + "="*60)
print("TASK 3: CREATING ENRICHED TABLE IN ENR SCHEMA")
print("="*60)

try:
    spark.sql("CREATE SCHEMA IF NOT EXISTS claudexdb.enr")
    print("\n✓ Schema 'claudexdb.enr' created/exists")
except Exception as e:
    print(f"\nWarning: Could not create schema: {e}")

# Create enriched table with quality indicators
enriched_sdf = raw_sdf.withColumn(
    "dq_has_age", when(col("age").isNotNull(), lit(1)).otherwise(lit(0))
).withColumn(
    "dq_valid_age", when((col("age") >= 18) & (col("age") <= 120), lit(1)).otherwise(lit(0))
).withColumn(
    "dq_valid_worth", when(col("finalWorth") > 0, lit(1)).otherwise(lit(0))
).withColumn(
    "dq_valid_gender", when(col("gender").isin(["M", "F"]), lit(1)).otherwise(lit(0))
).withColumn(
    "dq_has_country", when(col("country").isNotNull(), lit(1)).otherwise(lit(0))
).withColumn(
    "dq_quality_score", (
        col("dq_has_age") +
        col("dq_valid_age") +
        col("dq_valid_worth") +
        col("dq_valid_gender") +
        col("dq_has_country")
    )
).withColumn(
    "processed_date", lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
)

# Write enriched table
enriched_sdf.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("claudexdb.enr.billionaires_enriched")

enriched_count = enriched_sdf.count()
print(f"\n✓ Enriched table created: claudexdb.enr.billionaires_enriched ({enriched_count} rows)")

# Summary statistics
print("\n" + "="*60)
print("DATA QUALITY SUMMARY")
print("="*60)

quality_score_dist = enriched_sdf.groupBy("dq_quality_score").count().orderBy("dq_quality_score")
print("\nQuality Score Distribution (0-5):")
for row in quality_score_dist.collect():
    pct = (row['count'] / enriched_count) * 100
    print(f"   Score {int(row['dq_quality_score'])}: {row['count']} records ({pct:.1f}%)")

print("\nData Quality Checks Summary:")
print(f"   Total Records Processed: {enriched_count}")
print(f"   Invalid Records (Critical Nulls): {raw_sdf.filter(col('personName').isNull() | col('rank').isNull()).count()}")
print(f"   Records with Quality Score < 3: {enriched_sdf.filter(col('dq_quality_score') < 3).count()}")
print(f"   Records with Quality Score 5 (Perfect): {enriched_sdf.filter(col('dq_quality_score') == 5).count()}")

print("\n✓ Data quality checks completed successfully!")
