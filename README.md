# Multi-Stock Financial Revenue Segmentation Data Pipeline

An end-to-end, production-grade cloud data engineering pipeline that orchestrates the extraction of multi-stock product revenue segmentation data from the Financial Modeling Prep (FMP) API, stages it securely as raw JSON in Amazon S3 via Apache Airflow, and automatically ingests and flattens it inside Snowflake Data Warehouse for downstream analytics.

---

## 🏗️ Architecture Overview

The pipeline leverages modern cloud data warehouse capabilities and containerized orchestration to automate the ingest-to-transform workflow:

1. **Orchestration (Apache Airflow):** Runs in a local containerized cluster via Docker Compose on an AWS EC2 instance. It triggers the Python-based execution loop daily.
2. **Extraction (FMP API):** The pipeline programmatically handles API requests for a dynamic list of high-profile stock tickers (`AAPL`, `TSLA`, `META`, `GOOGL`).
3. **Staging (Amazon S3):** Leverages `S3Hook` with robust error and validation checks to store the raw API multi-stock outputs securely in custom folder structures.
4. **Data Warehouse (Snowflake):** Connected seamlessly using an AWS IAM Role coupled with Snowflake Storage Integration to establish a highly secure network handshake without hardcoding secret keys.
5. **Transformation (Advanced SQL):** Ingests raw multi-level nested JSON data using Variant types and processes it using native semi-structured SQL functions (Flattening/Casting) into structured analytics-ready tables.

---

## ⚙️ Prerequisites

Before executing the steps, ensure you have:
* An active **AWS Account** with access to EC2, IAM, and S3.
* A **Snowflake Account** with standard `ACCOUNTADMIN` or database creation privileges.
* An API Key from **Financial Modeling Prep (FMP)**.
* **Docker** and **Docker Compose** configured on your deployment instance (or local machine).

---

## 🚀 Setup Instructions

### 1. AWS Infrastructure Setup

#### **Amazon S3:**
* Create an S3 Bucket named `fmp-airflow-bucket`.

#### **IAM Permissions & Custom Policy:**
* Create an IAM Policy named `snowflake_s3_read_policy` using the following JSON to restrict access specifically to our operational directory:
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:GetObjectVersion"],
            "Resource": "arn:aws:s3:::fmp-airflow-bucket/stage_fmp/*"
        },
        {
            "Effect": "Allow",
            "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
            "Resource": "arn:aws:s3:::fmp-airflow-bucket",
            "Condition": {
                "StringLike": { "s3:prefix": ["stage_fmp/*"] }
            }
        }
    ]
}


.
├── dags/
│   └── fmp_test_dag.py        # Python Airflow DAG executing multi-stock API extraction
├── docker-compose.yaml        # LocalExecutor production stack definition 
├── snowflake_setup.sql        # Integration, Stage, Variant Raw & Reporting tables build logic
├── commands.txt               # Documented terminal workflow guidelines for Docker management
└── README.md                  # Comprehensive technical documentation