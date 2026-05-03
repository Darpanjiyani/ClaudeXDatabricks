# ClaudeXDatabricks - Billionaire Data Analysis Project

## Project Overview

This project demonstrates a complete end-to-end data engineering workflow on **Databricks** using **PySpark** and **Apache Spark SQL**. It fetches billionaire statistics data, performs comprehensive data quality checks, and creates enriched analytical tables in the Databricks Unity Catalog.

## Project Goals

1. **Data Ingestion**: Fetch billionaire statistics from a public GitHub repository
2. **Data Quality Assurance**: Perform 10+ data quality validation checks
3. **Data Enrichment**: Create quality indicators and scoring metrics
4. **Data Storage**: Store processed data in Databricks Unity Catalog (Delta Lake format)

## Technology Stack

- **Databricks**: Data platform and compute
- **Apache Spark / PySpark**: Distributed data processing
- **Delta Lake**: ACID-compliant data storage format
- **Unity Catalog**: Governance and metadata layer
- **Python**: Primary scripting language
- **Pandas**: Data manipulation and initial loading

## Project Structure

```
ClaudeXDatabricks/
├── fetch_billionaires_data.py      # Main data processing script
├── .databricks-resources.json        # Tracked Databricks resources
├── .mcp.json                         # MCP server configuration
├── .venv/                            # Python virtual environment
└── README.md                         # This file
```

## What Was Implemented

### 1. **Data Ingestion (Task 1)**

**Source**: Public GitHub CSV dataset
```
URL: https://raw.githubusercontent.com/Darpanjiyani/Comprehensive-Analysis-of-Billionaire-s-Wealth/refs/heads/main/Billionaires%20Statistics%20Dataset.csv
```

**Process**:
- Fetches CSV data using Pandas
- Converts Pandas DataFrame to Spark DataFrame
- Writes data as a Delta table in Unity Catalog: `claudexdb.raw.billionaires_statistics`

**Key Features**:
- Automatic schema inference
- Schema overwrite capability for schema evolution
- Captures total row count after ingestion

### 2. **Data Quality Checks (Task 2)**

Comprehensive validation across 10 dimensions:

| Check # | Validation | Purpose |
|---------|-----------|---------|
| 1 | Null Value Checks | Validates critical fields (rank, personName, finalWorth, gender, countryOfCitizenship) |
| 2 | Duplicate Detection | Identifies duplicate person records |
| 3 | Rank Validation | Ensures ranks are non-null and unique |
| 4 | Age Validation | Validates age range (18-120 years) |
| 5 | Financial Worth | Ensures all net worth values are positive |
| 6 | Gender Validation | Confirms values are "M" or "F" only |
| 7 | Status Validation | Identifies all valid status categories |
| 8 | Date Format | Checks date field completeness |
| 9 | Age/Birth Year Consistency | Validates age matches birth year (±2 years tolerance) |
| 10 | Geographic Completeness | Ensures country and city data presence |

**Output**: Detailed metrics printed during execution with counts and percentages

### 3. **Data Enrichment (Task 3)**

Creates enriched table in `claudexdb.enr.billionaires_enriched` with:

**Quality Indicators** (Boolean flags):
- `dq_has_age`: Age field is populated
- `dq_valid_age`: Age within acceptable range
- `dq_valid_worth`: Net worth is positive
- `dq_valid_gender`: Gender is M or F
- `dq_has_country`: Country information present

**Quality Score** (0-5):
- Aggregates all quality indicators into a single quality score
- 5 = Perfect record (all validations pass)
- 0 = All validations failed

**Additional Columns**:
- `processed_date`: Timestamp of processing

### 4. **Databricks Resources Created**

The project creates and manages the following Databricks resources:

#### Schemas
- **`claudexdb.raw`**: Raw data landing zone
  - Table: `billionaires_statistics` - Original ingested data

#### Schemas (continued)
- **`claudexdb.enr`**: Enriched data zone (auto-created)
  - Table: `billionaires_enriched` - Quality-scored data

#### Jobs
- **`billionaire-data-import-job`**: Primary data import job
- **`fetch_billionaires_data`**: Dedicated fetch and process job

## How to Run

### Prerequisites

1. **Databricks Workspace Access**: Configured Databricks account with appropriate permissions
2. **Python 3.8+**: With Pandas and PySpark installed
3. **Spark Cluster**: Running Databricks cluster with Spark
4. **Unity Catalog Access**: Permissions to create schemas and tables

### Execution Steps

1. **Setup Virtual Environment** (if needed):
   ```bash
   python -m venv .venv
   .venv\Scripts\activate
   pip install pandas pyspark
   ```

2. **Run the Script** on a Databricks Cluster:
   ```bash
   spark-submit fetch_billionaires_data.py
   ```
   
   Or from Databricks Notebooks:
   ```python
   %run ./fetch_billionaires_data.py
   ```

3. **Monitor Output**: Script provides detailed console output for each task

### Expected Execution Time
- Data fetch: ~30 seconds
- Quality checks: ~2-5 minutes (depending on data size)
- Table creation: ~1-2 minutes
- **Total**: ~5-10 minutes

## Output and Results

### Console Output
The script prints:
- Data fetch confirmation with shape and columns
- Delta table creation confirmation
- Detailed data quality metrics
- Quality score distribution
- Summary statistics

### Data Assets Created

**Raw Data Table** (`claudexdb.raw.billionaires_statistics`)
- Direct copy of GitHub CSV data
- Serves as source of truth for lineage

**Enriched Data Table** (`claudexdb.enr.billionaires_enriched`)
- Includes all original columns plus quality indicators
- Includes quality scores for analytical filtering
- Includes processing timestamp

## Data Quality Insights

The enriched table enables:

- **Filtering by Quality**: Use `dq_quality_score` to select high-confidence records
- **Issue Identification**: Find which validations are failing
- **Root Cause Analysis**: Individual `dq_*` flags show exact failures
- **Trend Analysis**: Track data quality improvements over time

### Example Queries

```sql
-- Find perfect records
SELECT * FROM claudexdb.enr.billionaires_enriched 
WHERE dq_quality_score = 5;

-- Find problematic records
SELECT * FROM claudexdb.enr.billionaires_enriched 
WHERE dq_quality_score < 3;

-- Quality score distribution
SELECT dq_quality_score, COUNT(*) as record_count
FROM claudexdb.enr.billionaires_enriched
GROUP BY dq_quality_score
ORDER BY dq_quality_score;
```

## Architecture Decisions

1. **Two-Layer Schema Design**: 
   - Raw layer preserves original data
   - Enriched layer adds analytical value

2. **Quality Flags vs Score**:
   - Individual flags enable granular analysis
   - Aggregate score simplifies filtering

3. **Delta Lake Format**:
   - ACID compliance for data integrity
   - Time-travel for data recovery
   - Efficient incremental updates

4. **Overwrite Mode**:
   - Idempotent execution
   - Safe re-runs without manual cleanup

## Databricks Integration

### MCP Server Configuration
- **Server**: Databricks MCP Server
- **Purpose**: Provides Claude Code integration with Databricks
- **Location**: `C:/Users/darpa/.ai-dev-kit/repo/databricks-mcp-server/run_server.py`

### Resource Tracking
- `.databricks-resources.json` tracks all created resources
- Enables reproducibility and resource cleanup

## Future Enhancements

Potential improvements to consider:

1. **Incremental Processing**: Change to MERGE operations for updates
2. **Monitoring**: Add data quality dashboards and alerting
3. **Data Lineage**: Implement Delta Lake lineage tracking
4. **Partitioning**: Add date-based partitioning for large datasets
5. **Performance**: Implement caching and optimization for larger volumes
6. **Error Handling**: Add try-catch with detailed error logging
7. **Parameterization**: Accept CSV URL and table names as arguments
8. **Testing**: Add unit tests for quality checks

## Data Privacy & Compliance

- Uses publicly available billionaire statistics data
- No sensitive personal information beyond public records
- Stored in secured Databricks workspace
- Subject to Databricks access controls and audit logs

## Support & Documentation

For additional information:
- **Databricks Documentation**: https://docs.databricks.com
- **PySpark Documentation**: https://spark.apache.org/docs/latest/api/python/
- **Delta Lake**: https://delta.io

## Project Status

✅ **Complete** - All three main tasks implemented:
- [x] Task 1: Data Ingestion from GitHub
- [x] Task 2: Comprehensive Data Quality Checks
- [x] Task 3: Enriched Table Creation with Quality Scoring

---

**Created**: 2026-05-03  
**Last Updated**: 2026-05-03  
**Project Type**: Data Engineering / Data Quality  
**Owner**: ClaudeXDatabricks Team
