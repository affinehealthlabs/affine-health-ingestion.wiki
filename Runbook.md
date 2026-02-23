## Contents

- [Overview](#overview)
    - [Project Purpose](#project-purpose)
    - [Pipeline Architecture](#pipeline-architecture)
    - [Execution Model](#execution-model)
    - [Schema Structure](#schema-structure)
- [Session Variable Configuration](#session-variable-configuration)
    - [Master Configuration Block](#master-configuration-block)
    - [Variable Reference](#variable-reference)
- [Step 0: Database Setup (DDL Creation)](#step-0-database-setup-ddl-creation)
- [Step 1: Data Ingestion & Quality Assurance](#step-1-data-ingestion--quality-assurance)
    - [1.1 Ingestion Prerequisites](#11-ingestion-prerequisites)
    - [Phase A: Data Ingestion](#phase-a-data-ingestion)
    - [Stage Views: Stage-to-Bronze Bridge](#stage-views-stage-to-bronze-bridge)
    - [Phase B: Ingestion Profiling & Quality Assurance](#phase-b-ingestion-profiling--quality-assurance)
- [Step 2: Post-Ingestion Pipelines](#step-2-post-ingestion-pipelines)
    - [2.1 Enrollment Pipeline](#21-enrollment-pipeline)
    - [2.2 CMS Returns Pipeline](#22-cms-returns-pipeline)
    - [2.3 Provider Pipeline](#23-provider-pipeline)
    - [2.4 Medical Claims Pipeline](#24-medical-claims-pipeline)
    - [2.5 RX Claims Pipeline](#25-rx-claims-pipeline)
    - [2.6 Pipeline Execution Summary](#26-pipeline-execution-summary)
- [Appendix A: Quick Reference](#appendix-a-quick-reference)
- [Document History](#document-history)

---

## Overview

### Project Purpose

**A Solution-Agnostic Framework**

This runbook provides a solution-agnostic framework for data ingestion pipelines using the [Affine Health Ingestion](Installation-Guide). It processes healthcare and enterprise data through automated stored procedure pipelines to support accurate data processing, quality assurance, and analytics.

### Pipeline Architecture

The pipeline follows a medallion architecture pattern with data flowing through progressive refinement stages:

**Stage (raw landing) → Bronze (cleansed) → Silver (business logic) → Gold (analytics)**

### Execution Model

- All transformations are executed via stored procedures
- No direct SQL for data manipulation
- Automated profiling after each major step
- Modular pipelines can run independently or in sequence

### Schema Structure

Schemas are dynamically named based on your SOLUTION variable:

| Schema Pattern | Purpose |
|----------------|---------|
| `$SOLUTION \|\| '_STAGE'` | Raw ingested data from Affine App |
| `$SOLUTION \|\| '_BRONZE'` | Structured raw data with metadata |
| `$SOLUTION \|\| '_SILVER'` | Cleansed, conformed, business-ready data |
| `$SOLUTION \|\| '_GOLD'` | Scoring results and analytics |
| `$SOLUTION \|\| '_PROFILE'` | Data profiling metadata and results |
| `$SOLUTION \|\| '_REF'` | Reference data and lookups |

---

## Session Variable Configuration

> **IMPORTANT:** Run this configuration block FIRST at the start of every session. All subsequent commands reference these variables.

### Master Configuration Block

```sql
-- =================================================================
-- MASTER CONFIGURATION - SET THESE VALUES FOR YOUR ENVIRONMENT
-- =================================================================
-- Run this block at the start of every session
-- All subsequent commands reference these variables
-- =================================================================

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 1: Set your solution context                               │
-- └─────────────────────────────────────────────────────────────────┘
SET SOLUTION = 'RADI';           -- << CHANGE THIS (e.g., RADI, EDW, CLAIMS)
SET CLIENT   = 'BCBSXX';         -- << CHANGE THIS (e.g., BCBSXX, ACME, CLIENT1)

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 2: Derived schema names (auto-generated)                   │
-- └─────────────────────────────────────────────────────────────────┘
SET STAGE_SCHEMA   = $SOLUTION || '_STAGE';
SET BRONZE_SCHEMA  = $SOLUTION || '_BRONZE';
SET SILVER_SCHEMA  = $SOLUTION || '_SILVER';
SET GOLD_SCHEMA    = $SOLUTION || '_GOLD';
SET REF_SCHEMA     = $SOLUTION || '_REF';
SET PROFILE_SCHEMA = $SOLUTION || '_PROFILE';

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 3: Stage and target configuration                          │
-- └─────────────────────────────────────────────────────────────────┘
SET stageName    = '@' || $STAGE_SCHEMA || '.INBOUND_STAGE';
SET targetSchema = 'PROJ_' || $CLIENT || '_DB.' || $STAGE_SCHEMA;

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 4: Affine metadata references (required for ingestion)     │
-- └─────────────────────────────────────────────────────────────────┘
SET fileLogRef = (
    SELECT SYSTEM$REFERENCE(
        'table',
        'affine.ingestion_meta.file_processing_log',
        'session',
        'select',
        'insert',
        'update'
    )
);

SET schemaRef = (
    SELECT SYSTEM$REFERENCE(
        'table',
        'affine.ingestion_meta.schema_registry',
        'session',
        'select'
    )
);

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 5: Validate configuration                                  │
-- └─────────────────────────────────────────────────────────────────┘
SELECT
    $SOLUTION      AS solution,
    $CLIENT        AS client,
    $STAGE_SCHEMA  AS stage_schema,
    $BRONZE_SCHEMA AS bronze_schema,
    $stageName     AS stage_name,
    $targetSchema  AS target_schema;

-- Validate Affine references work
SELECT TOP 1 name, status, status_desc FROM IDENTIFIER($fileLogRef);
SELECT TOP 1 * FROM IDENTIFIER($schemaRef);
```

### Variable Reference

| Variable | Description | Example Value |
|----------|-------------|---------------|
| `$SOLUTION` | Solution/project identifier | RADI |
| `$CLIENT` | Client identifier | BCBSXX |
| `$STAGE_SCHEMA` | Stage schema name | RADI_STAGE |
| `$BRONZE_SCHEMA` | Bronze schema name | RADI_BRONZE |
| `$SILVER_SCHEMA` | Silver schema name | RADI_SILVER |
| `$GOLD_SCHEMA` | Gold schema name | RADI_GOLD |
| `$REF_SCHEMA` | Reference schema name | RADI_REF |
| `$PROFILE_SCHEMA` | Profile schema name | RADI_PROFILE |
| `$stageName` | Full stage path | @RADI_STAGE.INBOUND_STAGE |
| `$targetSchema` | Full target schema path | PROJ_BCBSXX_DB.RADI_STAGE |
| `$fileLogRef` | Affine file log reference | (system reference) |
| `$schemaRef` | Affine schema registry reference | (system reference) |

---

## Step 0: Database Setup (DDL Creation)

### Overview

Before any data can be ingested or processed, all database schemas and tables must be created. This step uses the session variables to create properly named schemas.

### Prerequisites

- Database instance provisioned (Snowflake, Databricks, or compatible platform)
- Appropriate permissions to create schemas and tables
- Session variables configured (see Master Configuration Block)

### Create Schemas

```sql
-- =================================================================
-- CREATE SCHEMAS (Using Session Variables)
-- =================================================================
-- Ensure Master Configuration Block has been run first!
-- =================================================================

CREATE SCHEMA IF NOT EXISTS IDENTIFIER($STAGE_SCHEMA);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($BRONZE_SCHEMA);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($SILVER_SCHEMA);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($GOLD_SCHEMA);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($REF_SCHEMA);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($PROFILE_SCHEMA);

-- Verify schemas created
SHOW SCHEMAS LIKE $SOLUTION || '%';
```

### Validation After DDL Creation

```sql
-- Verify table counts by schema
SELECT
    table_schema,
    COUNT(*) AS table_count
FROM information_schema.tables
WHERE table_schema LIKE $SOLUTION || '%'
GROUP BY table_schema
ORDER BY table_schema;
```

### Troubleshooting

#### Issue: Permission Denied

```sql
-- Grant schema creation permissions
GRANT CREATE SCHEMA ON DATABASE <database_name> TO ROLE <your_role>;
```

#### Issue: Schema Already Exists - Reset

```sql
-- Drop and recreate if needed (CAUTION: Data loss)
DROP SCHEMA IF EXISTS IDENTIFIER($STAGE_SCHEMA) CASCADE;
DROP SCHEMA IF EXISTS IDENTIFIER($BRONZE_SCHEMA) CASCADE;
DROP SCHEMA IF EXISTS IDENTIFIER($SILVER_SCHEMA) CASCADE;
DROP SCHEMA IF EXISTS IDENTIFIER($GOLD_SCHEMA) CASCADE;
DROP SCHEMA IF EXISTS IDENTIFIER($REF_SCHEMA) CASCADE;
DROP SCHEMA IF EXISTS IDENTIFIER($PROFILE_SCHEMA) CASCADE;

-- Then re-run DDL script
```

---

## Step 1: Data Ingestion & Quality Assurance

### 1.1 Ingestion Prerequisites

#### 1.1.1 File Organization Requirements

> **CRITICAL:** All source files must be organized in Snowflake stages using the following standardized structure:

```
\{CLIENT}\{SOLUTION}\{SOURCE}\{FORMAT}\files.*
```

**Path Components:**
- **client:** Client identifier (matches $CLIENT variable)
- **solution:** Solution/project name (matches $SOLUTION variable)
- **source:** Data source or system (e.g., CMS_RETURN, EDW, ENROLLMENT)
- **format:** File format or transaction type (e.g., MAO-004, X12, CSV)
- **files.*:** Actual data files

#### 1.1.2 File Structure Examples

Using `$CLIENT = 'BCBSXX'` and `$SOLUTION = 'RADI'`:

**CMS Return Files (Fixed-Width):**
```
\BCBSXX\RADI\CMS_RESPONSE\MMR\mmr_files.txt
\BCBSXX\RADI\CMS_RESPONSE\MAO-004\mao004_files.txt
\BCBSXX\RADI\CMS_RESPONSE\MAO-002\mao002_files.txt
\BCBSXX\RADI\CMS_RESPONSE\MOR\mor_files.txt
```

**X12 EDI Files:**
```
\BCBSXX\RADI\CMS_SUBMISSION\X12\x12_837_files.txt
\BCBSXX\RADI\834_ENROLLMENT\X12\x12_834_files.txt
\BCBSXX\RADI\CMS_RESPONSE\X12\x12_999_files.txt
```

**EDW Files (CSV/Text Delimited):**
```
\BCBSXX\RADI\EDW\CSV\medical_claim.txt
\BCBSXX\RADI\EDW\CSV\rx_claim.txt
\BCBSXX\RADI\EDW\CSV\provider.txt
```

#### 1.1.3 Fixed-Width File Requirements

> **IMPORTANT:** For fixed-width files, the last path component must match the schema file_type column in affine.ingestion_meta.schema_registry.

| File Path Pattern | Schema File_Type in Registry |
|-------------------|------------------------------|
| `\$CLIENT\$SOLUTION\CMS_RETURN\MAO_004\` | MAO_004 |
| `\$CLIENT\$SOLUTION\CMS_RETURN\MAO_002\` | MAO_002 |
| `\$CLIENT\$SOLUTION\CMS_RETURN\MOR_RX\` | MOR_RX |
| `\$CLIENT\$SOLUTION\CMS_RETURN\MOR_HCC\` | MOR_HCC |
| `\$CLIENT\$SOLUTION\CMS_RETURN\MMR\` | MMR |

#### 1.1.4 Verification Queries

```sql
-- Check if schema exists in registry
SELECT client_id,
    name,
    description,
    file_type,
    version,
    created_at
FROM affine.ingestion_meta.schema_registry
WHERE file_type IN ('MAO_004', 'MAO_002', 'MOR_HCC', 'MOR_RX', 'MMR')
ORDER BY name;

-- List files in stage (using session variables)
LIST @IDENTIFIER($stageName) PATTERN='.*' || $CLIENT || '/' || $SOLUTION || '/.*';

-- Verify stage exists
SHOW STAGES LIKE '%' || $SOLUTION || '%';
```

#### 1.1.5 Pre-Ingestion Checklist

- [ ] Master Configuration Block has been run
- [ ] Files are uploaded to the correct stage location
- [ ] File structure follows `\client\solution\source\format\` pattern
- [ ] Fixed-width schemas exist in schema_registry
- [ ] Last path component matches schema name (fixed-width only)
- [ ] File permissions are set correctly
- [ ] Stage exists and is accessible

#### 1.1.6 Common Path Issues and Resolutions

| Issue | Symptom | Resolution |
|-------|---------|------------|
| Schema not found | Error: Schema 'MAO-004' not found | Verify last path component matches schema name exactly |
| Wrong delimiter | Files parse incorrectly | Ensure CSV files are in /CSV/ path, X12 in /X12/ path |
| Case mismatch | Schema lookup fails | Schema names are case-sensitive; verify exact match |
| Missing subdirectory | Files not found | Ensure all path components are present |
| Extra subdirectories | Parser confusion | Remove extra nested folders; follow exact structure |

---

## Phase A: Data Ingestion

> **IMPORTANT:** Ensure the Master Configuration Block has been run before executing any ingestion commands.

### 1A.1 Set Active Schema

```sql
-- Set the active schema for this session
USE SCHEMA IDENTIFIER($STAGE_SCHEMA);
```

### 1A.2 Text Delimited Files Ingestion

Used for: Enrollment, Provider, Medical Claims, RX Claims, and similar structured data files.

#### 1A.2.1 Enrollment Data Ingestion

```sql
-- =================================================================
-- ENROLLMENT DATA INGESTION
-- =================================================================
SELECT 'Ingesting Enrollment Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_text_delimited(
    $stageName || '/enrollment/',
    $targetSchema || '.raw_enrollment',
    $fileLogRef,
    '|',                                     -- Delimiter (pipe)
    'true'                                   -- Has header row
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_ENROLLMENT';
SELECT
    COUNT(*) AS records_loaded,
    COUNT(DISTINCT member_id) AS unique_members,
    MAX(load_date) AS last_load_date
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'Enrollment Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.2.2 Provider Data Ingestion

```sql
-- =================================================================
-- PROVIDER DATA INGESTION
-- =================================================================
SELECT 'Ingesting Provider Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_text_delimited(
    $stageName || '/provider/',
    $targetSchema || '.raw_provider',
    $fileLogRef,
    '',                                      -- Auto-detect delimiter
    ''                                       -- Auto-detect header
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_PROVIDER';
SELECT
    COUNT(*) AS records_loaded,
    COUNT(DISTINCT npi) AS unique_npis
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'Provider Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.2.3 Medical Claims Data Ingestion

```sql
-- =================================================================
-- MEDICAL CLAIMS DATA INGESTION
-- =================================================================
SELECT 'Ingesting Medical Claims Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_text_delimited(
    $stageName || '/medical_claims/',
    $targetSchema || '.raw_medical_claim',
    $fileLogRef,
    '|',                                     -- Delimiter (pipe)
    'true'                                   -- Has header row
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_MEDICAL_CLAIM';
SELECT
    COUNT(*) AS claims_loaded,
    COUNT(DISTINCT claim_id) AS unique_claims
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'Medical Claims Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.2.4 RX Claims Data Ingestion

```sql
-- =================================================================
-- RX CLAIMS DATA INGESTION
-- =================================================================
SELECT 'Ingesting RX Claims Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_text_delimited(
    $stageName || '/rx_claims/',
    $targetSchema || '.raw_rx_claims',
    $fileLogRef,
    '|',                                     -- Delimiter (pipe)
    'true'                                   -- Has header row
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_RX_CLAIMS';
SELECT
    COUNT(*) AS claims_loaded,
    COUNT(DISTINCT claim_id) AS unique_claims
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'RX Claims Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.2.5 MMR Data Ingestion (Text Delimited)

```sql
-- =================================================================
-- MMR ENROLLMENT DATA INGESTION (Delimited Format)
-- =================================================================
SELECT 'Ingesting MMR Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_text_delimited(
    $stageName || '/mmr/',
    $targetSchema || '.raw_mmr',
    $fileLogRef,
    '',                                      -- Auto-detect delimiter
    'true'                                   -- Has header row
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_MMR';
SELECT
    COUNT(*) AS records_loaded
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'MMR Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

### 1A.3 X12 EDI Files Ingestion

Used for: 837 Professional and Institutional Claims, 834 Enrollment, 999 Acknowledgments, 277CA Responses.

> **IMPORTANT:** X12 files are ingested with a single call per transaction type. The Affine parser automatically routes records to appropriate tables based on segment indicators.

#### 1A.3.1 X12 837 Claims Ingestion (Professional & Institutional)

```sql
-- =================================================================
-- X12 837 CLAIMS INGESTION (Professional & Institutional)
-- =================================================================
-- One call ingests BOTH 837P and 837I claim types
-- Parser auto-routes based on claim type indicators
-- =================================================================

SELECT 'Ingesting X12 837 Claims...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_x12_files(
    $stageName || '/x12_837/',
    $targetSchema,
    $fileLogRef
);

-- Verify 837P Professional claims
SET verify_table = $targetSchema || '.X12_837P';
SELECT
    '837P Professional' AS claim_type,
    COUNT(*) AS records_loaded
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

-- Verify 837I Institutional claims
SET verify_table = $targetSchema || '.X12_837I';
SELECT
    '837I Institutional' AS claim_type,
    COUNT(*) AS records_loaded
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT '837 Claims Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.3.2 X12 834 Enrollment & Maintenance

```sql
-- =================================================================
-- X12 834 ENROLLMENT & MAINTENANCE
-- =================================================================
SELECT 'Ingesting X12 834 Enrollment...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_x12_files(
    $stageName || '/x12_834/',
    $targetSchema,
    $fileLogRef
);

-- Verify 834 Enrollment
SET verify_table = $targetSchema || '.X12_834';
SELECT
    '834 Enrollment' AS transaction_type,
    COUNT(*) AS records_loaded
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT '834 Enrollment Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.3.3 X12 999 & 277CA Response Files

```sql
-- =================================================================
-- X12 999 CLAIM ACKNOWLEDGEMENT
-- =================================================================
CALL affine.ingestion.parse_x12_files(
    $stageName || '/x12_999/',
    $targetSchema,
    $fileLogRef
);

SET verify_table = $targetSchema || '.X12_999';
SELECT '999 Acknowledgement' AS type, COUNT(*) AS records
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

-- =================================================================
-- X12 277CA CLAIM RESPONSE
-- =================================================================
CALL affine.ingestion.parse_x12_files(
    $stageName || '/x12_277CA/',
    $targetSchema,
    $fileLogRef
);

SET verify_table = $targetSchema || '.X12_277CA';
SELECT '277CA Response' AS type, COUNT(*) AS records
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;
```

### 1A.4 Fixed-Width Files Ingestion (CMS Returns)

Used for: MAO-004, MAO-002, MOR, MMR (CMS return files) and other fixed-position formatted files.

> **IMPORTANT:** Fixed-width ingestion requires `$schemaRef` parameter. Ensure the schema exists in affine.ingestion_meta.schema_registry.

#### 1A.4.1 MAO-004 Ingestion (Header, Detail, Trailer)

```sql
-- =================================================================
-- MAO-004 INGESTION (CMS Claim-Level Returns)
-- =================================================================
-- Multi-record type file: Header (H), Detail (D), Trailer (T)
-- Parser auto-routes to appropriate tables
-- =================================================================

SELECT 'Ingesting MAO-004...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_fixed_width_files(
    $stageName || '/mao_004/',
    $targetSchema,
    $fileLogRef,
    $schemaRef                               -- Required for fixed-width
);

-- Quick verification
SET verify_table = $targetSchema || '.MAO_004_HEADER';
SELECT 'Header' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT 'Detail' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($targetSchema || '.MAO_004_DETAIL')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT 'Trailer' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($targetSchema || '.MAO_004_TRAILER')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'MAO-004 Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.4.2 MAO-002 Ingestion (Header, Detail, Trailer)

```sql
-- =================================================================
-- MAO-002 INGESTION (CMS Diagnosis-Level Returns)
-- =================================================================
SELECT 'Ingesting MAO-002...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_fixed_width_files(
    $stageName || '/mao_002/',
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- Quick verification
SELECT 'Header' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($targetSchema || '.MAO_002_HEADER')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT 'Detail' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($targetSchema || '.MAO_002_DETAIL')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT 'Trailer' AS record_type, COUNT(*) AS records_loaded
FROM IDENTIFIER($targetSchema || '.MAO_002_TRAILER')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'MAO-002 Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.4.3 MOR Data Ingestion

```sql
-- =================================================================
-- MOR INGESTION (Medicare Operations Report)
-- =================================================================
SELECT 'Ingesting MOR Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_fixed_width_files(
    $stageName || '/mor/',
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- Quick verification
SET verify_table = $targetSchema || '.MOR';
SELECT
    COUNT(*) AS records_loaded,
    COUNT(DISTINCT member_id) AS unique_members
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'MOR Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### 1A.4.4 MMR Data Ingestion (Fixed-Width)

```sql
-- =================================================================
-- MMR INGESTION (Medicare Monthly Membership Report - Fixed-Width)
-- =================================================================
SELECT 'Ingesting MMR Data...' AS step, CURRENT_TIMESTAMP AS start_time;

CALL affine.ingestion.parse_fixed_width_files(
    $stageName || '/mmr_2022_2023/',        -- Adjust path for year range
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- Quick verification
SET verify_table = $targetSchema || '.RAW_MMR';
SELECT
    COUNT(*) AS records_loaded,
    COUNT(DISTINCT member_id) AS unique_members
FROM IDENTIFIER($verify_table)
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;

SELECT 'MMR Ingestion Complete' AS status, CURRENT_TIMESTAMP AS end_time;
```

#### MOR HCC Model Views Reference

| View Name | Model Version | Population |
|-----------|---------------|------------|
| VW_MOR_DETAIL_HCC_V24_J_NON_PACE_NON_ESRD | V24 | Non-PACE, Non-ESRD |
| VW_MOR_DETAIL_HCC_V24_L_NON_PACE_ESRD | V24 | Non-PACE, ESRD |
| VW_MOR_DETAIL_HCC_V28_M_NON_PACE_NON_ESRD | V28 | Non-PACE, Non-ESRD |
| VW_MOR_DETAIL_RX_V6 | RxHCC V6 | Prescription Drug |
| VW_MOR_DETAIL_RX_V7 | RxHCC V7 | Prescription Drug |

---

## Stage Views: Stage-to-Bronze Bridge

### Overview

Stage Views serve as a transformation bridge between the raw STAGE tables and the cleansed BRONZE tables. These views provide a standardized interface for data transformation, allowing for column mapping, data type conversion, and basic cleansing logic before data moves to the Bronze layer.

The views are deployed in the STAGE schema and are referenced by the Stage-to-Bronze transformation procedures.

### View Categories

Stage Views are divided into two categories based on whether they require client-specific modifications:

### Standardized Views (Do Not Modify)

These views follow CMS or X12 standard formats and should NOT be modified. They are maintained centrally and work across all client implementations:

| View Name | Source Table | Description |
|-----------|--------------|-------------|
| VW_X12_837P_MED_CLAIM | X12_837P | X12 837 Professional claims - standard X12 format |
| VW_X12_837I_MED_CLAIM | X12_837I | X12 837 Institutional claims - standard X12 format |
| VW_X12_834_ENROLLMENT | X12_834 | X12 834 Enrollment transactions - standard X12 format |
| VW_X12_999 | X12_999 | X12 999 Acknowledgment responses - standard X12 format |
| VW_X12_277CA | X12_277CA | X12 277CA Claim responses - standard X12 format |
| VW_MAO_004_HEADER | MAO_004_HEADER | CMS MAO-004 header records - CMS standard format |
| VW_MAO_004_DETAIL | MAO_004_DETAIL | CMS MAO-004 detail records - CMS standard format |
| VW_MAO_004_TRAILER | MAO_004_TRAILER | CMS MAO-004 trailer records - CMS standard format |
| VW_MAO_002_HEADER | MAO_002_HEADER | CMS MAO-002 header records - CMS standard format |
| VW_MAO_002_DETAIL | MAO_002_DETAIL | CMS MAO-002 detail records - CMS standard format |
| VW_MAO_002_TRAILER | MAO_002_TRAILER | CMS MAO-002 trailer records - CMS standard format |
| VW_MMR_ENROLLMENT | RAW_MMR | CMS MMR enrollment data - CMS standard format |
| VW_MOR_DETAIL_HCC_V24_J_NON_PACE_NON_ESRD | MOR | MOR HCC V24 Model J - CMS standard format |
| VW_MOR_DETAIL_HCC_V24_L_NON_PACE_ESRD | MOR | MOR HCC V24 Model L (ESRD) - CMS standard format |
| VW_MOR_DETAIL_HCC_V28_M_NON_PACE_NON_ESRD | MOR | MOR HCC V28 Model M - CMS standard format |
| VW_MOR_DETAIL_RX_V6 | MOR | MOR RxHCC V6 Model - CMS standard format |
| VW_MOR_DETAIL_RX_V7 | MOR | MOR RxHCC V7 Model - CMS standard format |

### Client-Specific Views (Modify Before Execution)

> **CRITICAL:** These views MUST be reviewed and modified to match your client's specific source data structure before executing the Stage-to-Bronze transformation. Column mappings, data types, and transformation logic may vary by client.

| View Name | Source Table | Description | Modification Required |
|-----------|--------------|-------------|----------------------|
| VW_ENROLLMENT | RAW_ENROLLMENT | Member enrollment data | Map client-specific columns to standard enrollment schema |
| VW_EDW_MEDICAL_CLAIMS | RAW_MEDICAL_CLAIM | Medical claims from EDW | Map client claim columns, diagnosis/procedure arrays |
| VW_RX_CLAIMS | RAW_RX_CLAIMS | Pharmacy claims | Map NDC, quantity, days supply, pharmacy identifiers |
| VW_PROVIDER | RAW_PROVIDER | Provider master data | Map NPI, taxonomy, address fields to standard schema |

### View Modification Workflow

Follow this workflow when implementing Stage Views for a new client:

#### Step 1: Identify Source Column Structure

```sql
-- Review the raw table structure for each client-specific table
DESCRIBE TABLE IDENTIFIER($targetSchema || '.RAW_ENROLLMENT');
DESCRIBE TABLE IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM');
DESCRIBE TABLE IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS');
DESCRIBE TABLE IDENTIFIER($targetSchema || '.RAW_PROVIDER');

-- Sample data to understand content
SELECT * FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT') LIMIT 100;
SELECT * FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM') LIMIT 100;
```

#### Step 2: Map Columns to Standard Schema

For each client-specific view, map source columns to the expected Bronze table structure. Document any transformations needed:

- Column renaming (e.g., MBR_ID → member_id)
- Data type conversions (e.g., string dates to DATE type)
- Code translations (e.g., gender codes M/F → MALE/FEMALE)
- Null handling and default values
- Derived columns (e.g., age calculated from DOB)

#### Step 3: Update View Definition

Modify the view SQL to implement your column mappings. Example structure:

```sql
-- =================================================================
-- VW_ENROLLMENT - Client-Specific Implementation
-- =================================================================
-- Client: $CLIENT
-- Last Modified: YYYY-MM-DD
-- Modified By: [Your Name]
-- =================================================================

CREATE OR REPLACE VIEW IDENTIFIER($STAGE_SCHEMA || '.VW_ENROLLMENT') AS
SELECT
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Member Identification - MAP YOUR COLUMNS HERE               │
    -- └─────────────────────────────────────────────────────────────┘
    MBR_ID                      AS member_id,           -- << Map your member ID column
    MBR_ALT_ID                  AS alternate_member_id, -- << Map alternate ID if exists
    
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Demographics - MAP YOUR COLUMNS HERE                        │
    -- └─────────────────────────────────────────────────────────────┘
    TRY_TO_DATE(DOB, 'YYYYMMDD') AS date_of_birth,      -- << Adjust date format
    CASE UPPER(GENDER_CD)
        WHEN 'M' THEN 'MALE'
        WHEN 'F' THEN 'FEMALE'
        ELSE 'UNKNOWN'
    END                         AS gender,              -- << Adjust gender codes
    
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Coverage Dates - MAP YOUR COLUMNS HERE                      │
    -- └─────────────────────────────────────────────────────────────┘
    TRY_TO_DATE(EFF_DT, 'YYYYMMDD')  AS effective_date, -- << Adjust date format
    TRY_TO_DATE(TERM_DT, 'YYYYMMDD') AS termination_date,
    
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Plan Information - MAP YOUR COLUMNS HERE                    │
    -- └─────────────────────────────────────────────────────────────┘
    PLAN_ID                     AS plan_id,
    CONTRACT_ID                 AS contract_id,
    PBP_ID                      AS pbp_id,
    
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Metadata (Do Not Modify)                                    │
    -- └─────────────────────────────────────────────────────────────┘
    load_date,
    file_name,
    'EDW' AS source_system

FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT');
```

#### Step 4: Deploy and Validate Views

```sql
-- =================================================================
-- DEPLOY CLIENT-SPECIFIC VIEWS
-- =================================================================
-- Execute the modified view SQL files in order:
-- 1. vw_enrollment.sql
-- 2. vw_edw_medical_claims.sql
-- 3. vw_rx_claims.sql
-- 4. vw_provider.sql
-- =================================================================

-- Validate views were created successfully
SHOW VIEWS IN SCHEMA IDENTIFIER($STAGE_SCHEMA);

-- Validate record counts match source tables
SELECT 'RAW_ENROLLMENT' AS source, COUNT(*) AS cnt
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
UNION ALL
SELECT 'VW_ENROLLMENT' AS source, COUNT(*) AS cnt
FROM IDENTIFIER($STAGE_SCHEMA || '.VW_ENROLLMENT');

-- Validate no data loss in transformations
SELECT 'VW_ENROLLMENT Validation' AS check_name,
    COUNT(*) AS total_records,
    COUNT(member_id) AS valid_member_id,
    COUNT(date_of_birth) AS valid_dob,
    COUNT(effective_date) AS valid_eff_date,
    SUM(CASE WHEN date_of_birth = '1970-01-01' THEN 1 ELSE 0 END) AS suspect_dob_1970
FROM IDENTIFIER($STAGE_SCHEMA || '.VW_ENROLLMENT');
```

### Complete View Inventory

The following table lists all Stage Views with their modification requirements:

| View Name | Category | Modify? |
|-----------|----------|---------|
| vw_enrollment.sql | Client-Specific | **YES - Required** |
| vw_edw_medical_claims.sql | Client-Specific | **YES - Required** |
| vw_rx_claims.sql | Client-Specific | **YES - Required** |
| vw_provider.sql | Client-Specific | **YES - Required** |
| vw_x12_837p_med_claim.sql | Standardized (X12) | NO |
| vw_x12_837i_med_claim.sql | Standardized (X12) | NO |
| vw_x12_834_enrollment.sql | Standardized (X12) | NO |
| vw_x12_999.sql | Standardized (X12) | NO |
| VW_X12_277CA.sql | Standardized (X12) | NO |
| vw_mao_004_header.sql | Standardized (CMS) | NO |
| vw_mao_004_detail.sql | Standardized (CMS) | NO |
| vw_mao_004_trailer.sql | Standardized (CMS) | NO |
| vw_mao_002_header.sql | Standardized (CMS) | NO |
| vw_mao_002_detail.sql | Standardized (CMS) | NO |
| vw_mao_002_trailer.sql | Standardized (CMS) | NO |
| vw_mmr_enrollment.sql | Standardized (CMS) | NO |
| vw_mor_detail_hcc_v24_j_non_pace_non_esrd.sql | Standardized (CMS) | NO |
| vw_mor_detail_hcc_v24_l_non_pace_esrd.sql | Standardized (CMS) | NO |
| vw_mor_detail_hcc_v28_m_non_pace_non_esrd.sql | Standardized (CMS) | NO |
| vw_mor_detail_rx_v6.sql | Standardized (CMS) | NO |
| vw_mor_detail_rx_v7.sql | Standardized (CMS) | NO |

> **Legend:** Yellow = Client-specific (requires modification), Green = Standardized (do not modify)

### Pre-Bronze Checklist

Before executing Stage-to-Bronze transformations, verify:

- [ ] All 4 client-specific views have been modified for your client's data structure
- [ ] View record counts match source table counts
- [ ] No unexpected NULL values in key fields
- [ ] Date fields parse correctly (no 1970-01-01 artifacts)
- [ ] All views compile without errors
- [ ] Sample data review confirms correct column mappings

---

## Phase B: Ingestion Profiling & Quality Assurance

After ingestion completes, perform comprehensive profiling and quality checks to ensure data integrity before proceeding to transformation pipelines.

> **IMPORTANT:** All QA queries use session variables. Ensure Master Configuration Block has been run.

### 1B.1 Data Volume Validation

Validate record counts and check for expected volumes:

```sql
-- =================================================================
-- DATA VOLUME VALIDATION
-- =================================================================

SELECT 'Running Data Volume Validation...' AS step;

SELECT
    'Enrollment' AS dataset,
    META:source_file.name AS source_file_name,
    COUNT(*) AS records_ingested,
    MAX(CAST(META:source_file.processed_at AS DATE)) AS last_load_date,
    COUNT(DISTINCT META:source_file.name) AS files_processed
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
GROUP BY META:source_file.name

UNION ALL

SELECT
    'Provider' AS dataset,
    META:source_file.name AS source_file_name,
    COUNT(*) AS records_ingested,
    MAX(CAST(META:source_file.processed_at AS DATE)) AS last_load_date,
    COUNT(DISTINCT META:source_file.name) AS files_processed
FROM IDENTIFIER($targetSchema || '.RAW_PROVIDER')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
GROUP BY META:source_file.name

UNION ALL

SELECT
    'Medical Claims' AS dataset,
    META:source_file.name AS source_file_name,
    COUNT(*) AS records_ingested,
    MAX(CAST(META:source_file.processed_at AS DATE)) AS last_load_date,
    COUNT(DISTINCT META:source_file.name) AS files_processed
FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
GROUP BY META:source_file.name

UNION ALL

SELECT
    'RX Claims' AS dataset,
    META:source_file.name AS source_file_name,
    COUNT(*) AS records_ingested,
    MAX(CAST(META:source_file.processed_at AS DATE)) AS last_load_date,
    COUNT(DISTINCT META:source_file.name) AS files_processed
FROM IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
GROUP BY META:source_file.name

ORDER BY dataset;
```

**Review Criteria:**
- All datasets show records > 0
- Load dates are CURRENT_DATE
- File counts match expected
- Unique key counts are reasonable

### 1B.2 NULL Key Detection

Check for missing critical identifiers:

```sql
-- =================================================================
-- NULL KEY DETECTION
-- =================================================================

SELECT 'Checking for NULL Keys...' AS step;

SELECT
    'Enrollment - NULL member_id' AS issue,
    COUNT(*) AS record_count,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS percentage
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
WHERE member_id IS NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'Provider - NULL provider_id' AS issue,
    COUNT(*) AS record_count,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS percentage
FROM IDENTIFIER($targetSchema || '.RAW_PROVIDER')
WHERE provider_id IS NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'Medical Claims - NULL claim_id' AS issue,
    COUNT(*) AS record_count,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS percentage
FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM')
WHERE claim_id IS NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'RX Claims - NULL claim_id' AS issue,
    COUNT(*) AS record_count,
    ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS percentage
FROM IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS')
WHERE claim_id IS NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;
```

**Review Criteria:**
- NULL keys should be 0 or very low percentage (<1%)
- High NULL percentages (>5%) require investigation
- >5% NULL keys = critical issue, do not proceed

### 1B.3 Date Parsing Validation

Check for invalid date formats:

```sql
-- =================================================================
-- DATE PARSING VALIDATION
-- =================================================================

SELECT 'Validating Date Fields...' AS step;

SELECT
    'Enrollment - Invalid effective_date' AS issue,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
WHERE TRY_TO_DATE(effective_date) IS NULL
  AND effective_date IS NOT NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'Enrollment - Invalid date_of_birth' AS issue,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
WHERE TRY_TO_DATE(date_of_birth) IS NULL
  AND date_of_birth IS NOT NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'Medical Claims - Invalid service_date' AS issue,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM')
WHERE TRY_TO_DATE(service_date) IS NULL
  AND service_date IS NOT NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'RX Claims - Invalid fill_date' AS issue,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS')
WHERE TRY_TO_DATE(fill_date) IS NULL
  AND fill_date IS NOT NULL
  AND CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;
```

**Review Criteria:**
- Invalid dates should be 0
- Small counts may be acceptable (review with business)
- Large counts indicate file format issues

### 1B.4 Duplicate Detection

Check for duplicate records:

```sql
-- =================================================================
-- DUPLICATE DETECTION
-- =================================================================

SELECT 'Checking for Duplicates...' AS step;

-- Enrollment duplicates
SELECT
    'Enrollment - Duplicate member_id + effective_date' AS issue,
    COUNT(*) AS duplicate_count
FROM (
    SELECT member_id, effective_date, COUNT(*) AS cnt
    FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
    WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
    GROUP BY member_id, effective_date
    HAVING COUNT(*) > 1
)

UNION ALL

-- Provider duplicates
SELECT
    'Provider - Duplicate npi' AS issue,
    COUNT(*) AS duplicate_count
FROM (
    SELECT npi, COUNT(*) AS cnt
    FROM IDENTIFIER($targetSchema || '.RAW_PROVIDER')
    WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
      AND npi IS NOT NULL
    GROUP BY npi
    HAVING COUNT(*) > 1
)

UNION ALL

-- Medical claims duplicates
SELECT
    'Medical Claims - Duplicate claim_id' AS issue,
    COUNT(*) AS duplicate_count
FROM (
    SELECT claim_id, COUNT(*) AS cnt
    FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM')
    WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
    GROUP BY claim_id
    HAVING COUNT(*) > 1
)

UNION ALL

-- RX claims duplicates
SELECT
    'RX Claims - Duplicate claim_id' AS issue,
    COUNT(*) AS duplicate_count
FROM (
    SELECT claim_id, COUNT(*) AS cnt
    FROM IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS')
    WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE
    GROUP BY claim_id
    HAVING COUNT(*) > 1
);
```

**Review Criteria:**
- Duplicates should be 0 ideally
- Small duplicate counts may be legitimate (same-day corrections)
- High duplicate counts indicate file reprocessing issues

### 1B.5 Data Range Validation

Validate data falls within expected ranges:

```sql
-- =================================================================
-- DATA RANGE VALIDATION
-- =================================================================

SELECT 'Validating Data Ranges...' AS step;

SELECT
    'Enrollment' AS dataset,
    MIN(TRY_TO_DATE(effective_date)) AS earliest_effective,
    MAX(TRY_TO_DATE(effective_date)) AS latest_effective,
    MIN(TRY_TO_DATE(date_of_birth)) AS earliest_dob,
    MAX(TRY_TO_DATE(date_of_birth)) AS latest_dob,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_ENROLLMENT')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'Medical Claims' AS dataset,
    MIN(TRY_TO_DATE(service_date)) AS earliest_service,
    MAX(TRY_TO_DATE(service_date)) AS latest_service,
    NULL AS earliest_dob,
    NULL AS latest_dob,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_MEDICAL_CLAIM')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE

UNION ALL

SELECT
    'RX Claims' AS dataset,
    MIN(TRY_TO_DATE(fill_date)) AS earliest_fill,
    MAX(TRY_TO_DATE(fill_date)) AS latest_fill,
    NULL AS earliest_dob,
    NULL AS latest_dob,
    COUNT(*) AS record_count
FROM IDENTIFIER($targetSchema || '.RAW_RX_CLAIMS')
WHERE CAST(META:source_file.processed_at AS DATE) >= CURRENT_DATE;
```

**Review Criteria:**
- Date ranges should be reasonable
- Future dates may indicate data issues
- Very old dates (>100 years) may indicate parsing issues
- Most dates in 1970 indicate Snowflake default wrong date conversions

#### 1B.5.1 Date Troubleshooting

**Numeric Value as Epoch Seconds**

```sql
-- Problem: A numeric 0 becomes 1970-01-01
SELECT TO_DATE(0);  -- Returns 1970-01-01

-- Fix: Check for zero/null before converting
SELECT CASE
    WHEN numeric_date_col = 0 OR numeric_date_col IS NULL THEN NULL
    ELSE TO_DATE(TO_CHAR(numeric_date_col), 'YYYYMMDD')
END AS date_column
```

**Empty Strings or Invalid Values**

```sql
-- Problem
SELECT TO_DATE('', 'YYYYMMDD');  -- Returns 1970-01-01 or error

-- Fix: Use TRY_TO_DATE (returns NULL on failure)
SELECT TRY_TO_DATE(date_column, 'YYYYMMDD') AS date_column
```

**Double Conversion Issue**

```sql
-- Problem: Converting already-formatted dates
TO_DATE(TO_VARCHAR(SERVICE_FROM_DATE), 'YYYYMMDD')
-- If already '2025-01-13', parsing with 'YYYYMMDD' fails

-- Fix: Match format to actual string format
TRY_TO_DATE(SERVICE_FROM_DATE)  -- Auto-detect
-- or
TRY_TO_DATE(TO_VARCHAR(SERVICE_FROM_DATE), 'YYYY-MM-DD')
```

**Quick Diagnostic Query**

```sql
SELECT
    date_column,
    TYPEOF(date_column) AS data_type,
    TRY_TO_DATE(date_column) AS auto_parsed,
    TRY_TO_DATE(TO_VARCHAR(date_column), 'YYYYMMDD') AS yyyymmdd_parsed
FROM your_table
WHERE TRY_TO_DATE(date_column) = '1970-01-01'
   OR date_column IS NULL
   OR date_column = 0
   OR date_column = ''
LIMIT 20;
```

### 1B.6 File Processing Log Review

Check Affine processing log for errors:

```sql
-- =================================================================
-- FILE PROCESSING LOG REVIEW
-- =================================================================

SELECT 'Reviewing File Processing Log...' AS step;

-- Summary of file processing status
SELECT
    status,
    COUNT(*) AS file_count,
    MIN(created_time) AS first_file_time,
    MAX(created_time) AS last_file_time
FROM IDENTIFIER($fileLogRef)
WHERE created_time >= DATEADD(day, -1, CURRENT_TIMESTAMP)
GROUP BY status
ORDER BY status;

-- Failed files detail
SELECT
    name AS file_name,
    status,
    status_desc,
    created_time,
    updated_time
FROM IDENTIFIER($fileLogRef)
WHERE status = 'FAILED'
  AND created_time >= DATEADD(day, -1, CURRENT_TIMESTAMP)
ORDER BY created_time DESC;
```

**Review Criteria:**
- Status = 'COMPLETED' for all files
- Status = 'PROCESSING' may indicate long-running jobs
- Status = 'FAILED' requires investigation

### 1B.7 Trailer Record Validation

Validate trailer record counts match detail records (for MAO files):

```sql
-- =================================================================
-- MAO-004 TRAILER VALIDATION
-- =================================================================

WITH mao_004_detail AS (
    SELECT
        meta:source_file.name::STRING AS source_file,
        TO_DATE(meta:source_file.processed_at::STRING) AS process_date,
        MEDICARE_ADVANTAGE_CONTRACT_ID AS CONTRACT_ID,
        COUNT(*) AS detail_claim_count
    FROM IDENTIFIER($targetSchema || '.MAO_004_DETAIL')
    GROUP BY 1, 2, 3
),
mao_004_trailer AS (
    SELECT
        meta:source_file.name::STRING AS source_file,
        TO_DATE(meta:source_file.processed_at::STRING) AS process_date,
        MEDICARE_ADVANTAGE_CONTRACT_ID AS CONTRACT_ID,
        TOTAL_NUMBER_OF_RECORDS AS trailer_record_count
    FROM IDENTIFIER($targetSchema || '.MAO_004_TRAILER')
)
SELECT
    'MAO-004' AS file_type,
    d.source_file,
    d.contract_id,
    d.process_date,
    d.detail_claim_count,
    t.trailer_record_count,
    CASE
        WHEN d.detail_claim_count = TRY_TO_NUMBER(t.trailer_record_count)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS validation_status
FROM mao_004_detail d
INNER JOIN mao_004_trailer t
    ON d.source_file = t.source_file
    AND d.process_date = t.process_date
    AND d.contract_id = t.contract_id
WHERE d.process_date >= CURRENT_DATE;
```

**Review Criteria:**
- validation_status = 'PASS' for all submissions
- validation_status = 'FAIL' indicates file corruption or parsing issues

---

## Step 2: Post-Ingestion Pipelines

After successful ingestion and QA validation, execute the post-ingestion pipelines to transform data from Stage to Bronze and Silver layers.

### 2.1 Enrollment Pipeline

**Purpose:** Consolidate enrollment from multiple sources, create member dimensions, and generate entitlement fact table for scoring.

#### Pipeline Flow

```
MMR + EDW_ENROLLMENT + X12-834 → BRONZE.ENROLLMENT → DIM_MEMBER_CANON + MEMBER_CROSSWALK → FACT_MEMBER_MONTHS → VW_MEMBER (scoring)
```

#### Step 1: Load Bronze Enrollment (3 Sources)

```sql
-- =================================================================
-- ENROLLMENT PIPELINE - LOAD BRONZE FROM MULTIPLE SOURCES
-- =================================================================

-- Load from Medicare Monthly Report (most current source)
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_MMR')();

-- Load from Enterprise Data Warehouse
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_EDW_ENROLLMENT')();

-- Load from X12-834 Enrollment Transactions
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_834')();
```

**Result:** `$BRONZE_SCHEMA.ENROLLMENT` table populated with consolidated enrollment data

#### Step 2: Profile Bronze Enrollment

```sql
-- =================================================================
-- PROFILE BRONZE ENROLLMENT
-- =================================================================
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'ENROLLMENT'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'ENROLLMENT', NULL, 20
);
```

**Profiling Validates:**
- Enrollment completeness across sources
- Member ID uniqueness
- Date range validity
- Product/benefit distributions

---

### 2.2 CMS Returns Pipeline

**Purpose:** Process CMS return files (MAO-004, MAO-002) and Medicare Operations Report (MOR) data.

#### Pipeline Flow

```
MAO-004 + MAO-002 + MOR (STAGE) → BRONZE.mao_004_detail, BRONZE.mao_002_detail, BRONZE.mor → Used in Encounter Pipeline and GOLD reporting
```

#### Pipeline Execution

```sql
-- ============================================================================
-- CMS RETURNS PIPELINE - COMPLETE EXECUTION
-- ============================================================================

-- -------------------------------------------------------
-- MAO-004 PROCESSING (CMS Accepted/Rejected Claims)
-- -------------------------------------------------------
-- Merges MAO-004 detail records from Stage to Bronze
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MAO_004_DETAIL')();

-- Profile MAO-004 Detail
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MAO_004_DETAIL'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MAO_004_DETAIL', NULL, 20
);

-- -------------------------------------------------------
-- MAO-002 PROCESSING (CMS Accepted/Rejected Diagnosis)
-- -------------------------------------------------------
-- Merges MAO-002 detail records from Stage to Bronze
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MAO_002_DETAIL')();

-- Profile MAO-002 Detail
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MAO_002_DETAIL'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MAO_002_DETAIL', NULL, 20
);
```

#### MOR Processing (Medicare Operations Report)

Process MOR HCC views for different model versions and populations. Each view represents a specific HCC model and population segment.

```sql
-- ============================================================================
-- MOR PROCESSING - ALL HCC MODEL VERSIONS
-- ============================================================================

-- V24 Model - J Population (Non-PACE, Non-ESRD)
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V24_J_NON_PACE_NON_ESRD'
);

-- V24 Model - L Population (Non-PACE, ESRD)
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V24_L_NON_PACE_ESRD'
);

-- V28 Model - M Population (Non-PACE, Non-ESRD)
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V28_M_NON_PACE_NON_ESRD'
);

-- RxHCC Model - V6
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_RX_V6'
);

-- RxHCC Model - V7
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_RX_V7'
);

-- Profile MOR
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MOR'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MOR', NULL, 20
);
```

#### MOR HCC Model Views Reference

| View Name | Model | Population | ESRD Status |
|-----------|-------|------------|-------------|
| VW_MOR_DETAIL_HCC_V24_J_NON_PACE_NON_ESRD | V24 | Non-PACE | Non-ESRD |
| VW_MOR_DETAIL_HCC_V24_L_NON_PACE_ESRD | V24 | Non-PACE | ESRD |
| VW_MOR_DETAIL_HCC_V28_M_NON_PACE_NON_ESRD | V28 | Non-PACE | Non-ESRD |
| VW_MOR_DETAIL_RX_V6 | RxHCC V6 | Rx Drug | N/A |
| VW_MOR_DETAIL_RX_V7 | RxHCC V7 | Rx Drug | N/A |

**Model Versions:**
- **V24:** CMS-HCC Risk Adjustment Model Version 24
- **V28:** CMS-HCC Risk Adjustment Model Version 28 (most current)
- **RxHCC V6/V7:** Prescription Drug Hierarchical Condition Category models

**Population Segments:**
- **PACE:** Program of All-Inclusive Care for the Elderly
- **ESRD:** End-Stage Renal Disease
- **Non-PACE, Non-ESRD:** Standard Medicare Advantage population

**Key Functions:**
- **MAO-004:** Claim-level CMS acceptance/rejection status with return reasons
- **MAO-002:** Diagnosis-level CMS acceptance/rejection status
- **MOR:** Medicare Operations Report data with HCC assignments by model version
- **SP_MERGE_MOR_HCC_VIEW:** Processes MOR data for specific HCC model/population combinations

**Result:** `$BRONZE_SCHEMA.MAO_004_DETAIL`, `$BRONZE_SCHEMA.MAO_002_DETAIL`, `$BRONZE_SCHEMA.MOR` populated

#### Success Criteria

- [ ] MAO-004 DETAIL loaded with claim acceptance/rejection status
- [ ] MAO-002 DETAIL loaded with diagnosis acceptance/rejection status
- [ ] MOR data loaded for all 5 HCC model views
- [ ] CMS return reasons captured
- [ ] Model version assignments validated
- [ ] Profiling validation passed

---

### 2.3 Provider Pipeline

**Purpose:** Create provider dimensions and crosswalk from NPPES NPI data and internal provider records.

#### Pipeline Flow

```
PROVIDER + NPPES_NPI (STAGE) → BRONZE.provider, BRONZE.ref_provider_master → DIM_PROVIDER + PROVIDER_CROSSWALK
```

#### Pipeline Execution

```sql
-- ============================================================================
-- PROVIDER PIPELINE - COMPLETE EXECUTION
-- ============================================================================

-- STEP 1: Load Bronze Provider
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_PROVIDER')();

-- STEP 2: Load Bronze Provider Master (NPPES)
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_REF_PROVIDER_MASTER')();

-- STEP 3: Profile Bronze Provider
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'PROVIDER'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'PROVIDER', NULL, 50
);
```

**Result:** `$BRONZE_SCHEMA.PROVIDER` and `$BRONZE_SCHEMA.REF_PROVIDER_MASTER` populated

#### Success Criteria

- [ ] Bronze Provider loaded from internal source
- [ ] NPPES Provider Master loaded
- [ ] NPI validation completed
- [ ] Provider taxonomy codes captured
- [ ] Profiling validation passed

---

### 2.4 Medical Claims Pipeline

**Purpose:** Process medical claims data from internal sources and X12-837 transactions (Professional and Institutional).

#### Pipeline Flow

```
MEDICAL_CLAIMS + X12-837P + X12-837I (STAGE) → BRONZE.MEDICAL_CLAIMS (consolidated) → Used in Encounter Pipeline
```

#### Pipeline Execution

```sql
-- ============================================================================
-- MEDICAL CLAIMS PIPELINE - COMPLETE EXECUTION
-- ============================================================================

-- STEP 1: Load Medical Claims from Internal Source
-- Loads claims from internal medical claims system
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS')();

-- STEP 2: Load X12-837P (Professional Claims)
-- Loads claims from X12-837 Professional claim transactions
-- Source: Physician, outpatient, and non-institutional services
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS_FROM_837')(
    $STAGE_SCHEMA || '.VW_X12_837P_MED_CLAIM'
);

-- STEP 3: Load X12-837I (Institutional Claims)
-- Loads claims from X12-837 Institutional claim transactions
-- Source: Hospital, facility, and institutional services
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS_FROM_837')(
    $STAGE_SCHEMA || '.VW_X12_837I_MED_CLAIM'
);

-- STEP 4: Profile Bronze Medical Claims
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MEDICAL_CLAIMS'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MEDICAL_CLAIMS', NULL, 20
);
```

#### X12-837 Transaction Types

| Transaction | View Name | Claim Type | Service Provider |
|-------------|-----------|------------|------------------|
| 837P | VW_X12_837P_MED_CLAIM | Professional | Physicians, practitioners, outpatient |
| 837I | VW_X12_837I_MED_CLAIM | Institutional | Hospitals, facilities, inpatient |

**Claim Source Priority:**
1. Internal Medical Claims - Primary claims system
2. X12-837P - Professional/outpatient claims from trading partners
3. X12-837I - Institutional/inpatient claims from trading partners

**Key Functions:**
- `SP_LOAD_MEDICAL_CLAIMS()`: Loads claims from internal system
- `SP_LOAD_MEDICAL_CLAIMS_FROM_837(view_name)`: Parameterized procedure that loads X12-837 claims from specified view; accepts 837P or 837I view as parameter; standardizes both professional and institutional claim formats; merges into consolidated BRONZE.MEDICAL_CLAIMS table

**Result:** `$BRONZE_SCHEMA.MEDICAL_CLAIMS` - Consolidated medical claims from all 3 sources

**Profiling Validates:**
- Claims loaded from all 3 sources
- Claim ID uniqueness
- Member and provider linkages
- Diagnosis and procedure code distributions
- Service date ranges
- Claim status and adjudication flags

#### Success Criteria

- [ ] Bronze MEDICAL_CLAIMS loaded from internal source
- [ ] 837P claims (professional) loaded and merged
- [ ] 837I claims (institutional) loaded and merged
- [ ] All claims standardized to common structure
- [ ] Member keys and provider keys linked
- [ ] Diagnosis codes captured (ICD-10-CM)
- [ ] Procedure codes captured (CPT/HCPCS)
- [ ] Profiling validation passed
- [ ] Ready for encounter generation

---

### 2.5 RX Claims Pipeline

**Purpose:** Process pharmacy/prescription drug claims (RX-Claims).

#### Pipeline Flow

```
RX_CLAIMS (STAGE) → BRONZE.rx_claims → SILVER.rx_claim
```

#### Pipeline Execution

```sql
-- ============================================================================
-- RX CLAIMS PIPELINE - COMPLETE EXECUTION
-- ============================================================================

-- STEP 1: Load Bronze RX Claims
CALL IDENTIFIER($BRONZE_SCHEMA || '.SP_LOAD_RX_CLAIMS')();

-- STEP 2: Profile Bronze RX Claims
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'RX_CLAIMS'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'RX_CLAIMS', NULL, 50
);

-- STEP 3: Transform to Silver RX Claims
-- Enriches with NDC drug reference data
-- Standardizes pharmacy and prescriber information
CALL IDENTIFIER($SILVER_SCHEMA || '.SP_LOAD_RX_CLAIM')();

-- STEP 4: Profile Silver RX Claims
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $SILVER_SCHEMA, 'RX_CLAIM'
);
CALL IDENTIFIER($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $SILVER_SCHEMA, 'RX_CLAIM', NULL, 20
);
```

**Result:** `$SILVER_SCHEMA.RX_CLAIM` - Pharmacy claims with NDC enrichment

#### Success Criteria

- [ ] Bronze RX claims loaded
- [ ] Silver RX claims enriched with NDC data
- [ ] Pharmacy and prescriber information standardized
- [ ] Member and provider keys linked
- [ ] Profiling validation passed

---

### 2.6 Pipeline Execution Summary

Complete execution order for all post-ingestion pipelines:

| Order | Pipeline | Key Procedures | Output Tables |
|-------|----------|----------------|---------------|
| 1 | Enrollment | SP_LOAD_ENROLLMENT_FROM_* | BRONZE.ENROLLMENT |
| 2 | CMS Returns | SP_MERGE_MAO_*, SP_MERGE_MOR_HCC_VIEW | BRONZE.MAO_004/002_DETAIL, MOR |
| 3 | Provider | SP_LOAD_PROVIDER, SP_LOAD_REF_PROVIDER_MASTER | BRONZE.PROVIDER, REF_PROVIDER_MASTER |
| 4 | Medical Claims | SP_LOAD_MEDICAL_CLAIMS, SP_LOAD_MEDICAL_CLAIMS_FROM_837 | BRONZE.MEDICAL_CLAIMS |
| 5 | RX Claims | SP_LOAD_RX_CLAIMS, SP_LOAD_RX_CLAIM | BRONZE.RX_CLAIMS, SILVER.RX_CLAIM |

#### Post-Pipeline Validation

```sql
-- =================================================================
-- VALIDATE ALL BRONZE TABLES POPULATED
-- =================================================================
SELECT 'ENROLLMENT' AS table_name, COUNT(*) AS row_count
FROM IDENTIFIER($BRONZE_SCHEMA || '.ENROLLMENT')
UNION ALL
SELECT 'MAO_004_DETAIL', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.MAO_004_DETAIL')
UNION ALL
SELECT 'MAO_002_DETAIL', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.MAO_002_DETAIL')
UNION ALL
SELECT 'MOR', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.MOR')
UNION ALL
SELECT 'PROVIDER', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.PROVIDER')
UNION ALL
SELECT 'MEDICAL_CLAIMS', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.MEDICAL_CLAIMS')
UNION ALL
SELECT 'RX_CLAIMS', COUNT(*)
FROM IDENTIFIER($BRONZE_SCHEMA || '.RX_CLAIMS')
ORDER BY table_name;
```

#### Step 2 Completion Checklist

- [ ] Enrollment Pipeline completed - BRONZE.ENROLLMENT populated
- [ ] CMS Returns Pipeline completed - MAO-004, MAO-002, MOR populated
- [ ] Provider Pipeline completed - PROVIDER tables populated
- [ ] Medical Claims Pipeline completed - MEDICAL_CLAIMS populated
- [ ] RX Claims Pipeline completed - RX_CLAIMS and SILVER.RX_CLAIM populated
- [ ] All Bronze tables profiled successfully
- [ ] Data quality scores acceptable (>80%)

**If all checks pass:** → Proceed to Step 3: Encounter Generation and Risk Scoring

---

## Appendix A: Quick Reference

### Ingestion Procedure Reference

| File Type | Procedure | Schema Ref Required |
|-----------|-----------|---------------------|
| Text Delimited | `affine.ingestion.parse_text_delimited()` | No |
| X12 EDI | `affine.ingestion.parse_x12_files()` | No |
| Fixed-Width | `affine.ingestion.parse_fixed_width_files()` | Yes ($schemaRef) |

### Common Delimiter Settings

| File Type | Delimiter Parameter | Header Parameter |
|-----------|---------------------|------------------|
| Pipe-delimited (\|) | `'|'` | `'true'` |
| Comma-delimited (CSV) | `','` | `'true'` |
| Tab-delimited (TSV) | `'\t'` | `'true'` |
| Auto-detect | `''` (empty string) | `''` (empty string) |

### Status Codes

| Status | Meaning | Action |
|--------|---------|--------|
| COMPLETED | File processed successfully | No action required |
| PROCESSING | File currently being processed | Wait for completion |
| FAILED | File processing failed | Review status_desc for error |
| PENDING | File queued for processing | Wait for processing to start |

### Validation Thresholds

| Metric | Acceptable | Warning | Critical |
|--------|------------|---------|----------|
| NULL key percentage | 0% | 1-5% | >5% |
| Invalid date count | 0 | <100 | >100 |
| Duplicate percentage | 0% | 0.1-1% | >1% |
| Trailer mismatch | 0 | Any | - |

---

## Document History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2025 | Data Engineering | Initial solution-agnostic version |
| 2.0 | 2025 | Data Engineering | Added session variable configuration |
