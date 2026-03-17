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
    - [Create Schemas](#create-schemas)
    - [Setup External Stage](#setup-external-stage)
    - [Validation After DDL Creation](#validation-after-ddl-creation)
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
-- master configuration - set these values for your environment
-- =================================================================
-- run this block at the start of every session
-- all subsequent commands reference these variables
-- =================================================================

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 1: Set your solution context                               │
-- └─────────────────────────────────────────────────────────────────┘
set SOLUTION = 'RADI';           -- << change this (e.g., RADI, EDW, CLAIMS)
set CLIENT   = 'BCBSXX';         -- << change this (e.g., BCBSXX, ACME, CLIENT1)

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 2: Derived schema names (auto-generated)                   │
-- └─────────────────────────────────────────────────────────────────┘
set STAGE_SCHEMA   = $SOLUTION || '_STAGE';
set BRONZE_SCHEMA  = $SOLUTION || '_BRONZE';
set SILVER_SCHEMA  = $SOLUTION || '_SILVER';
set GOLD_SCHEMA    = $SOLUTION || '_GOLD';
set REF_SCHEMA     = $SOLUTION || '_REF';
set PROFILE_SCHEMA = $SOLUTION || '_PROFILE';

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 3: Stage and target configuration                          │
-- └─────────────────────────────────────────────────────────────────┘
set stageName    = '@' || $STAGE_SCHEMA || '.INBOUND_STAGE';
set targetSchema = 'PROJ_' || $CLIENT || '_DB.' || $STAGE_SCHEMA;

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 4: Affine metadata references (required for ingestion)     │
-- └─────────────────────────────────────────────────────────────────┘
set fileLogRef = (
    select system$reference(
        'table',
        'affine.ingestion_meta.file_processing_log',
        'session',
        'select',
        'insert',
        'update'
    )
);

set schemaRef = (
    select system$reference(
        'table',
        'affine.ingestion_meta.schema_registry',
        'session',
        'select'
    )
);

-- ┌─────────────────────────────────────────────────────────────────┐
-- │ STEP 5: Validate configuration                                  │
-- └─────────────────────────────────────────────────────────────────┘
select
    $SOLUTION      as solution,
    $CLIENT        as client,
    $STAGE_SCHEMA  as stage_schema,
    $BRONZE_SCHEMA as bronze_schema,
    $stageName     as stage_name,
    $targetSchema  as target_schema;

-- validate Affine references work
select top 1 name, status, status_desc from identifier($fileLogRef);
select top 1 * from identifier($schemaRef);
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

Before any data can be ingested or processed, all database schemas and tables must be created. This step uses the session variables to create properly named schemas and verify that an external stage is in place.

### Prerequisites

- Database instance provisioned (Snowflake, Databricks, or compatible platform)
- Appropriate permissions to create schemas and tables
- Session variables configured (see Master Configuration Block)

### Create Schemas

```sql
-- =================================================================
-- create schemas (using session variables)
-- =================================================================
-- ensure master configuration block has been run first!
-- =================================================================

create schema if not exists identifier($STAGE_SCHEMA);
create schema if not exists identifier($BRONZE_SCHEMA);
create schema if not exists identifier($SILVER_SCHEMA);
create schema if not exists identifier($GOLD_SCHEMA);
create schema if not exists identifier($REF_SCHEMA);
create schema if not exists identifier($PROFILE_SCHEMA);

-- verify schemas created
show schemas like $SOLUTION || '%';
```

### Setup External Stage

After the schemas are created, an external stage named `INBOUND_STAGE` must exist in `$STAGE_SCHEMA` before ingestion can run. Check whether one already exists, and create it if not.

#### Check If Stage Exists

```sql
-- list all stages in the stage schema
show stages in schema identifier($STAGE_SCHEMA);
```

If `INBOUND_STAGE` appears in the results, skip the rest of this section. If not, follow the steps below for your cloud provider.

#### Create External Stage

Follow the [Installation Guide — Appendix A](Installation-Guide#appendix-a-configuring-your-own-external-stage) for cloud-specific instructions (S3, Azure, GCS) to create a storage integration and stage named `INBOUND_STAGE` in `$STAGE_SCHEMA`.

#### Confirm Stage Variable

After creating your stage, confirm that the `$stageName` session variable matches your stage location:

```sql
-- confirm stageName points to the stage
select $stageName;

-- if needed, reset the variable
set stageName = '@' || $STAGE_SCHEMA || '.INBOUND_STAGE';

-- verify stage is accessible and list contents
show stages in schema identifier($STAGE_SCHEMA);
```

### Validation After DDL Creation

```sql
-- verify table counts by schema
select
    table_schema,
    count(*) as table_count
from information_schema.tables
where table_schema like $SOLUTION || '%'
group by table_schema
order by table_schema;
```

### Troubleshooting

#### Issue: Permission Denied

```sql
-- grant schema creation permissions
grant create schema on database <database_name> to role <your_role>;
```

#### Issue: Schema Already Exists - Reset

```sql
-- drop and recreate if needed (caution: data loss)
drop schema if exists identifier($STAGE_SCHEMA) cascade;
drop schema if exists identifier($BRONZE_SCHEMA) cascade;
drop schema if exists identifier($SILVER_SCHEMA) cascade;
drop schema if exists identifier($GOLD_SCHEMA) cascade;
drop schema if exists identifier($REF_SCHEMA) cascade;
drop schema if exists identifier($PROFILE_SCHEMA) cascade;

-- then re-run create schemas block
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
- **format:** File format or transaction type (e.g., MAO_004, X12, CSV)
- **files.*:** Actual data files

#### 1.1.2 File Structure Examples

Using `$CLIENT = 'BCBSXX'` and `$SOLUTION = 'RADI'`:

**CMS Return Files (Fixed-Width):**
```
\BCBSXX\RADI\CMS_RESPONSE\MMR\mmr_files.txt
\BCBSXX\RADI\CMS_RESPONSE\MAO_004\mao004_files.txt
\BCBSXX\RADI\CMS_RESPONSE\MAO_002\mao002_files.txt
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
-- check if schema exists in registry
select client_id,
    name,
    description,
    file_type,
    version,
    created_at
from affine.ingestion_meta.schema_registry
where file_type in ('MAO_004', 'MAO_002', 'MOR_HCC', 'MOR_RX', 'MMR')
order by name;

-- list files in stage (using session variables)
list @identifier($stageName) pattern='.*' || $CLIENT || '/' || $SOLUTION || '/.*';

-- verify stage exists
show stages like '%' || $SOLUTION || '%';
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
-- set the active schema for this session
use schema identifier($STAGE_SCHEMA);
```

### 1A.2 Text Delimited Files Ingestion

Used for: Enrollment, Provider, Medical Claims, RX Claims, and similar structured data files.

#### 1A.2.1 Enrollment Data Ingestion

```sql
-- =================================================================
-- enrollment data ingestion
-- =================================================================
select 'Ingesting Enrollment Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_text_delimited(
    $stageName || '/enrollment/',
    $targetSchema || '.raw_enrollment',
    $fileLogRef,
    '|',                                     -- delimiter (pipe)
    'true'                                   -- has header row
);

-- quick verification
set verify_table = $targetSchema || '.RAW_ENROLLMENT';
select
    count(*) as records_loaded,
    count(distinct member_id) as unique_members,
    max(load_date) as last_load_date
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'Enrollment Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.2.2 Provider Data Ingestion

```sql
-- =================================================================
-- provider data ingestion
-- =================================================================
select 'Ingesting Provider Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_text_delimited(
    $stageName || '/provider/',
    $targetSchema || '.raw_provider',
    $fileLogRef,
    '',                                      -- auto-detect delimiter
    ''                                       -- auto-detect header
);

-- quick verification
set verify_table = $targetSchema || '.RAW_PROVIDER';
select
    count(*) as records_loaded,
    count(distinct npi) as unique_npis
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'Provider Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.2.3 Medical Claims Data Ingestion

```sql
-- =================================================================
-- medical claims data ingestion
-- =================================================================
select 'Ingesting Medical Claims Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_text_delimited(
    $stageName || '/medical_claims/',
    $targetSchema || '.raw_medical_claim',
    $fileLogRef,
    '|',                                     -- delimiter (pipe)
    'true'                                   -- has header row
);

-- quick verification
set verify_table = $targetSchema || '.RAW_MEDICAL_CLAIM';
select
    count(*) as claims_loaded,
    count(distinct claim_id) as unique_claims
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'Medical Claims Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.2.4 RX Claims Data Ingestion

```sql
-- =================================================================
-- rx claims data ingestion
-- =================================================================
select 'Ingesting RX Claims Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_text_delimited(
    $stageName || '/rx_claims/',
    $targetSchema || '.raw_rx_claims',
    $fileLogRef,
    '|',                                     -- delimiter (pipe)
    'true'                                   -- has header row
);

-- quick verification
set verify_table = $targetSchema || '.RAW_RX_CLAIMS';
select
    count(*) as claims_loaded,
    count(distinct claim_id) as unique_claims
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'RX Claims Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.2.5 MMR Data Ingestion (Text Delimited)

```sql
-- =================================================================
-- mmr enrollment data ingestion (delimited format)
-- =================================================================
select 'Ingesting MMR Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_text_delimited(
    $stageName || '/mmr/',
    $targetSchema || '.raw_mmr',
    $fileLogRef,
    '',                                      -- auto-detect delimiter
    'true'                                   -- has header row
);

-- quick verification
set verify_table = $targetSchema || '.RAW_MMR';
select
    count(*) as records_loaded
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'MMR Ingestion Complete' as status, current_timestamp as end_time;
```

### 1A.3 X12 EDI Files Ingestion

Used for: 837 Professional and Institutional Claims, 834 Enrollment, 999 Acknowledgments, 277CA Responses.

> **IMPORTANT:** X12 files are ingested with a single call per transaction type. The Affine parser automatically routes records to appropriate tables based on segment indicators.

#### 1A.3.1 X12 837 Claims Ingestion (Professional & Institutional)

```sql
-- =================================================================
-- x12 837 claims ingestion (professional & institutional)
-- =================================================================
-- one call ingests both 837P and 837I claim types
-- parser auto-routes based on claim type indicators
-- =================================================================

select 'Ingesting X12 837 Claims...' as step, current_timestamp as start_time;

call affine.ingestion.parse_x12_files(
    $stageName || '/x12_837/',
    $targetSchema,
    $fileLogRef
);

-- verify 837P professional claims
set verify_table = $targetSchema || '.X12_837P';
select
    '837P Professional' as claim_type,
    count(*) as records_loaded
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

-- verify 837I institutional claims
set verify_table = $targetSchema || '.X12_837I';
select
    '837I Institutional' as claim_type,
    count(*) as records_loaded
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select '837 Claims Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.3.2 X12 834 Enrollment & Maintenance

```sql
-- =================================================================
-- x12 834 enrollment & maintenance
-- =================================================================
select 'Ingesting X12 834 Enrollment...' as step, current_timestamp as start_time;

call affine.ingestion.parse_x12_files(
    $stageName || '/x12_834/',
    $targetSchema,
    $fileLogRef
);

-- verify 834 enrollment
set verify_table = $targetSchema || '.X12_834';
select
    '834 Enrollment' as transaction_type,
    count(*) as records_loaded
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select '834 Enrollment Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.3.3 X12 999 & 277CA Response Files

```sql
-- =================================================================
-- x12 999 claim acknowledgement
-- =================================================================
call affine.ingestion.parse_x12_files(
    $stageName || '/x12_999/',
    $targetSchema,
    $fileLogRef
);

set verify_table = $targetSchema || '.X12_999';
select '999 Acknowledgement' as type, count(*) as records
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

-- =================================================================
-- x12 277CA claim response
-- =================================================================
call affine.ingestion.parse_x12_files(
    $stageName || '/x12_277CA/',
    $targetSchema,
    $fileLogRef
);

set verify_table = $targetSchema || '.X12_277CA';
select '277CA Response' as type, count(*) as records
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;
```

### 1A.4 Fixed-Width Files Ingestion (CMS Returns)

Used for: MAO-004, MAO-002, MOR, MMR (CMS return files) and other fixed-position formatted files.

> **IMPORTANT:** Fixed-width ingestion requires `$schemaRef` parameter. Ensure the schema exists in affine.ingestion_meta.schema_registry.

#### 1A.4.1 MAO-004 Ingestion (Header, Detail, Trailer)

```sql
-- =================================================================
-- mao-004 ingestion (cms claim-level returns)
-- =================================================================
-- multi-record type file: header (H), detail (D), trailer (T)
-- parser auto-routes to appropriate tables
-- =================================================================

select 'Ingesting MAO-004...' as step, current_timestamp as start_time;

call affine.ingestion.parse_fixed_width_files(
    $stageName || '/mao_004/',
    $targetSchema,
    $fileLogRef,
    $schemaRef                               -- required for fixed-width
);

-- quick verification
set verify_table = $targetSchema || '.MAO_004_HEADER';
select 'Header' as record_type, count(*) as records_loaded
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date

union all

select 'Detail' as record_type, count(*) as records_loaded
from identifier($targetSchema || '.MAO_004_DETAIL')
where cast(META:source_file.processed_at as date) >= current_date

union all

select 'Trailer' as record_type, count(*) as records_loaded
from identifier($targetSchema || '.MAO_004_TRAILER')
where cast(META:source_file.processed_at as date) >= current_date;

select 'MAO-004 Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.4.2 MAO-002 Ingestion (Header, Detail, Trailer)

```sql
-- =================================================================
-- mao-002 ingestion (cms diagnosis-level returns)
-- =================================================================
select 'Ingesting MAO-002...' as step, current_timestamp as start_time;

call affine.ingestion.parse_fixed_width_files(
    $stageName || '/mao_002/',
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- quick verification
select 'Header' as record_type, count(*) as records_loaded
from identifier($targetSchema || '.MAO_002_HEADER')
where cast(META:source_file.processed_at as date) >= current_date

union all

select 'Detail' as record_type, count(*) as records_loaded
from identifier($targetSchema || '.MAO_002_DETAIL')
where cast(META:source_file.processed_at as date) >= current_date

union all

select 'Trailer' as record_type, count(*) as records_loaded
from identifier($targetSchema || '.MAO_002_TRAILER')
where cast(META:source_file.processed_at as date) >= current_date;

select 'MAO-002 Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.4.3 MOR Data Ingestion

```sql
-- =================================================================
-- mor ingestion (medicare operations report)
-- =================================================================
select 'Ingesting MOR Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_fixed_width_files(
    $stageName || '/mor/',
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- quick verification
set verify_table = $targetSchema || '.MOR';
select
    count(*) as records_loaded,
    count(distinct member_id) as unique_members
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'MOR Ingestion Complete' as status, current_timestamp as end_time;
```

#### 1A.4.4 MMR Data Ingestion (Fixed-Width)

```sql
-- =================================================================
-- mmr ingestion (medicare monthly membership report - fixed-width)
-- =================================================================
select 'Ingesting MMR Data...' as step, current_timestamp as start_time;

call affine.ingestion.parse_fixed_width_files(
    $stageName || '/mmr_2022_2023/',        -- adjust path for year range
    $targetSchema,
    $fileLogRef,
    $schemaRef
);

-- quick verification
set verify_table = $targetSchema || '.RAW_MMR';
select
    count(*) as records_loaded,
    count(distinct member_id) as unique_members
from identifier($verify_table)
where cast(META:source_file.processed_at as date) >= current_date;

select 'MMR Ingestion Complete' as status, current_timestamp as end_time;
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
-- review the raw table structure for each client-specific table
describe table identifier($targetSchema || '.RAW_ENROLLMENT');
describe table identifier($targetSchema || '.RAW_MEDICAL_CLAIM');
describe table identifier($targetSchema || '.RAW_RX_CLAIMS');
describe table identifier($targetSchema || '.RAW_PROVIDER');

-- sample data to understand content
select * from identifier($targetSchema || '.RAW_ENROLLMENT') limit 100;
select * from identifier($targetSchema || '.RAW_MEDICAL_CLAIM') limit 100;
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
-- VW_ENROLLMENT - client-specific implementation
-- =================================================================
-- Client: $CLIENT
-- Last Modified: YYYY-MM-DD
-- Modified By: [Your Name]
-- =================================================================

create or replace view identifier($STAGE_SCHEMA || '.VW_ENROLLMENT') as
select
    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Member Identification - MAP YOUR COLUMNS HERE               │
    -- └─────────────────────────────────────────────────────────────┘
    MBR_ID                      as member_id,           -- << map your member ID column
    MBR_ALT_ID                  as alternate_member_id, -- << map alternate ID if exists

    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Demographics - MAP YOUR COLUMNS HERE                        │
    -- └─────────────────────────────────────────────────────────────┘
    try_to_date(DOB, 'YYYYMMDD') as date_of_birth,      -- << adjust date format
    case upper(GENDER_CD)
        when 'M' then 'MALE'
        when 'F' then 'FEMALE'
        else 'UNKNOWN'
    end                         as gender,              -- << adjust gender codes

    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Coverage Dates - MAP YOUR COLUMNS HERE                      │
    -- └─────────────────────────────────────────────────────────────┘
    try_to_date(EFF_DT, 'YYYYMMDD')  as effective_date, -- << adjust date format
    try_to_date(TERM_DT, 'YYYYMMDD') as termination_date,

    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Plan Information - MAP YOUR COLUMNS HERE                    │
    -- └─────────────────────────────────────────────────────────────┘
    PLAN_ID                     as plan_id,
    CONTRACT_ID                 as contract_id,
    PBP_ID                      as pbp_id,

    -- ┌─────────────────────────────────────────────────────────────┐
    -- │ Metadata (Do Not Modify)                                    │
    -- └─────────────────────────────────────────────────────────────┘
    load_date,
    file_name,
    'EDW' as source_system

from identifier($targetSchema || '.RAW_ENROLLMENT');
```

#### Step 4: Deploy and Validate Views

```sql
-- =================================================================
-- deploy client-specific views
-- =================================================================
-- execute the modified view SQL files in order:
-- 1. vw_enrollment.sql
-- 2. vw_edw_medical_claims.sql
-- 3. vw_rx_claims.sql
-- 4. vw_provider.sql
-- =================================================================

-- validate views were created successfully
show views in schema identifier($STAGE_SCHEMA);

-- validate record counts match source tables
select 'RAW_ENROLLMENT' as source, count(*) as cnt
from identifier($targetSchema || '.RAW_ENROLLMENT')
union all
select 'VW_ENROLLMENT' as source, count(*) as cnt
from identifier($STAGE_SCHEMA || '.VW_ENROLLMENT');

-- validate no data loss in transformations
select 'VW_ENROLLMENT Validation' as check_name,
    count(*) as total_records,
    count(member_id) as valid_member_id,
    count(date_of_birth) as valid_dob,
    count(effective_date) as valid_eff_date,
    sum(case when date_of_birth = '1970-01-01' then 1 else 0 end) as suspect_dob_1970
from identifier($STAGE_SCHEMA || '.VW_ENROLLMENT');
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
-- data volume validation
-- =================================================================

select 'Running Data Volume Validation...' as step;

select
    'Enrollment' as dataset,
    META:source_file.name as source_file_name,
    count(*) as records_ingested,
    max(cast(META:source_file.processed_at as date)) as last_load_date,
    count(distinct META:source_file.name) as files_processed
from identifier($targetSchema || '.RAW_ENROLLMENT')
where cast(META:source_file.processed_at as date) >= current_date
group by META:source_file.name

union all

select
    'Provider' as dataset,
    META:source_file.name as source_file_name,
    count(*) as records_ingested,
    max(cast(META:source_file.processed_at as date)) as last_load_date,
    count(distinct META:source_file.name) as files_processed
from identifier($targetSchema || '.RAW_PROVIDER')
where cast(META:source_file.processed_at as date) >= current_date
group by META:source_file.name

union all

select
    'Medical Claims' as dataset,
    META:source_file.name as source_file_name,
    count(*) as records_ingested,
    max(cast(META:source_file.processed_at as date)) as last_load_date,
    count(distinct META:source_file.name) as files_processed
from identifier($targetSchema || '.RAW_MEDICAL_CLAIM')
where cast(META:source_file.processed_at as date) >= current_date
group by META:source_file.name

union all

select
    'RX Claims' as dataset,
    META:source_file.name as source_file_name,
    count(*) as records_ingested,
    max(cast(META:source_file.processed_at as date)) as last_load_date,
    count(distinct META:source_file.name) as files_processed
from identifier($targetSchema || '.RAW_RX_CLAIMS')
where cast(META:source_file.processed_at as date) >= current_date
group by META:source_file.name

order by dataset;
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
-- null key detection
-- =================================================================

select 'Checking for NULL Keys...' as step;

select
    'Enrollment - NULL member_id' as issue,
    count(*) as record_count,
    round(count(*) * 100.0 / nullif(sum(count(*)) over (), 0), 2) as percentage
from identifier($targetSchema || '.RAW_ENROLLMENT')
where member_id is null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'Provider - NULL provider_id' as issue,
    count(*) as record_count,
    round(count(*) * 100.0 / nullif(sum(count(*)) over (), 0), 2) as percentage
from identifier($targetSchema || '.RAW_PROVIDER')
where provider_id is null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'Medical Claims - NULL claim_id' as issue,
    count(*) as record_count,
    round(count(*) * 100.0 / nullif(sum(count(*)) over (), 0), 2) as percentage
from identifier($targetSchema || '.RAW_MEDICAL_CLAIM')
where claim_id is null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'RX Claims - NULL claim_id' as issue,
    count(*) as record_count,
    round(count(*) * 100.0 / nullif(sum(count(*)) over (), 0), 2) as percentage
from identifier($targetSchema || '.RAW_RX_CLAIMS')
where claim_id is null
  and cast(META:source_file.processed_at as date) >= current_date;
```

**Review Criteria:**
- NULL keys should be 0 or very low percentage (<1%)
- High NULL percentages (>5%) require investigation
- >5% NULL keys = critical issue, do not proceed

### 1B.3 Date Parsing Validation

Check for invalid date formats:

```sql
-- =================================================================
-- date parsing validation
-- =================================================================

select 'Validating Date Fields...' as step;

select
    'Enrollment - Invalid effective_date' as issue,
    count(*) as record_count
from identifier($targetSchema || '.RAW_ENROLLMENT')
where try_to_date(effective_date) is null
  and effective_date is not null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'Enrollment - Invalid date_of_birth' as issue,
    count(*) as record_count
from identifier($targetSchema || '.RAW_ENROLLMENT')
where try_to_date(date_of_birth) is null
  and date_of_birth is not null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'Medical Claims - Invalid service_date' as issue,
    count(*) as record_count
from identifier($targetSchema || '.RAW_MEDICAL_CLAIM')
where try_to_date(service_date) is null
  and service_date is not null
  and cast(META:source_file.processed_at as date) >= current_date

union all

select
    'RX Claims - Invalid fill_date' as issue,
    count(*) as record_count
from identifier($targetSchema || '.RAW_RX_CLAIMS')
where try_to_date(fill_date) is null
  and fill_date is not null
  and cast(META:source_file.processed_at as date) >= current_date;
```

**Review Criteria:**
- Invalid dates should be 0
- Small counts may be acceptable (review with business)
- Large counts indicate file format issues

### 1B.4 Duplicate Detection

Check for duplicate records:

```sql
-- =================================================================
-- duplicate detection
-- =================================================================

select 'Checking for Duplicates...' as step;

-- enrollment duplicates
select
    'Enrollment - Duplicate member_id + effective_date' as issue,
    count(*) as duplicate_count
from (
    select member_id, effective_date, count(*) as cnt
    from identifier($targetSchema || '.RAW_ENROLLMENT')
    where cast(META:source_file.processed_at as date) >= current_date
    group by member_id, effective_date
    having count(*) > 1
)

union all

-- provider duplicates
select
    'Provider - Duplicate npi' as issue,
    count(*) as duplicate_count
from (
    select npi, count(*) as cnt
    from identifier($targetSchema || '.RAW_PROVIDER')
    where cast(META:source_file.processed_at as date) >= current_date
      and npi is not null
    group by npi
    having count(*) > 1
)

union all

-- medical claims duplicates
select
    'Medical Claims - Duplicate claim_id' as issue,
    count(*) as duplicate_count
from (
    select claim_id, count(*) as cnt
    from identifier($targetSchema || '.RAW_MEDICAL_CLAIM')
    where cast(META:source_file.processed_at as date) >= current_date
    group by claim_id
    having count(*) > 1
)

union all

-- rx claims duplicates
select
    'RX Claims - Duplicate claim_id' as issue,
    count(*) as duplicate_count
from (
    select claim_id, count(*) as cnt
    from identifier($targetSchema || '.RAW_RX_CLAIMS')
    where cast(META:source_file.processed_at as date) >= current_date
    group by claim_id
    having count(*) > 1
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
-- data range validation
-- =================================================================

select 'Validating Data Ranges...' as step;

select
    'Enrollment' as dataset,
    min(try_to_date(effective_date)) as earliest_effective,
    max(try_to_date(effective_date)) as latest_effective,
    min(try_to_date(date_of_birth)) as earliest_dob,
    max(try_to_date(date_of_birth)) as latest_dob,
    count(*) as record_count
from identifier($targetSchema || '.RAW_ENROLLMENT')
where cast(META:source_file.processed_at as date) >= current_date

union all

select
    'Medical Claims' as dataset,
    min(try_to_date(service_date)) as earliest_service,
    max(try_to_date(service_date)) as latest_service,
    null as earliest_dob,
    null as latest_dob,
    count(*) as record_count
from identifier($targetSchema || '.RAW_MEDICAL_CLAIM')
where cast(META:source_file.processed_at as date) >= current_date

union all

select
    'RX Claims' as dataset,
    min(try_to_date(fill_date)) as earliest_fill,
    max(try_to_date(fill_date)) as latest_fill,
    null as earliest_dob,
    null as latest_dob,
    count(*) as record_count
from identifier($targetSchema || '.RAW_RX_CLAIMS')
where cast(META:source_file.processed_at as date) >= current_date;
```

**Review Criteria:**
- Date ranges should be reasonable
- Future dates may indicate data issues
- Very old dates (>100 years) may indicate parsing issues
- Most dates in 1970 indicate Snowflake default wrong date conversions

#### 1B.5.1 Date Troubleshooting

**Numeric Value as Epoch Seconds**

```sql
-- problem: a numeric 0 becomes 1970-01-01
select to_date(0);  -- returns 1970-01-01

-- fix: check for zero/null before converting
select case
    when numeric_date_col = 0 or numeric_date_col is null then null
    else to_date(to_char(numeric_date_col), 'YYYYMMDD')
end as date_column
```

**Empty Strings or Invalid Values**

```sql
-- problem
select to_date('', 'YYYYMMDD');  -- returns 1970-01-01 or error

-- fix: use try_to_date (returns null on failure)
select try_to_date(date_column, 'YYYYMMDD') as date_column
```

**Double Conversion Issue**

```sql
-- problem: converting already-formatted dates
to_date(to_varchar(SERVICE_FROM_DATE), 'YYYYMMDD')
-- if already '2025-01-13', parsing with 'YYYYMMDD' fails

-- fix: match format to actual string format
try_to_date(SERVICE_FROM_DATE)  -- auto-detect
-- or
try_to_date(to_varchar(SERVICE_FROM_DATE), 'YYYY-MM-DD')
```

**Quick Diagnostic Query**

```sql
select
    date_column,
    typeof(date_column) as data_type,
    try_to_date(date_column) as auto_parsed,
    try_to_date(to_varchar(date_column), 'YYYYMMDD') as yyyymmdd_parsed
from your_table
where try_to_date(date_column) = '1970-01-01'
   or date_column is null
   or date_column = 0
   or date_column = ''
limit 20;
```

### 1B.6 File Processing Log Review

Check Affine processing log for errors:

```sql
-- =================================================================
-- file processing log review
-- =================================================================

select 'Reviewing File Processing Log...' as step;

-- summary of file processing status
select
    status,
    count(*) as file_count,
    min(created_time) as first_file_time,
    max(created_time) as last_file_time
from identifier($fileLogRef)
where created_time >= dateadd(day, -1, current_timestamp)
group by status
order by status;

-- failed files detail
select
    name as file_name,
    status,
    status_desc,
    created_time,
    updated_time
from identifier($fileLogRef)
where status = 'FAILED'
  and created_time >= dateadd(day, -1, current_timestamp)
order by created_time desc;
```

**Review Criteria:**
- Status = 'COMPLETED' for all files
- Status = 'PROCESSING' may indicate long-running jobs
- Status = 'FAILED' requires investigation

### 1B.7 Trailer Record Validation

Validate trailer record counts match detail records (for MAO files):

```sql
-- =================================================================
-- mao-004 trailer validation
-- =================================================================

with mao_004_detail as (
    select
        meta:source_file.name::string as source_file,
        to_date(meta:source_file.processed_at::string) as process_date,
        MEDICARE_ADVANTAGE_CONTRACT_ID as CONTRACT_ID,
        count(*) as detail_claim_count
    from identifier($targetSchema || '.MAO_004_DETAIL')
    group by 1, 2, 3
),
mao_004_trailer as (
    select
        meta:source_file.name::string as source_file,
        to_date(meta:source_file.processed_at::string) as process_date,
        MEDICARE_ADVANTAGE_CONTRACT_ID as CONTRACT_ID,
        TOTAL_NUMBER_OF_RECORDS as trailer_record_count
    from identifier($targetSchema || '.MAO_004_TRAILER')
)
select
    'MAO-004' as file_type,
    d.source_file,
    d.contract_id,
    d.process_date,
    d.detail_claim_count,
    t.trailer_record_count,
    case
        when d.detail_claim_count = try_to_number(t.trailer_record_count)
        then 'PASS'
        else 'FAIL'
    end as validation_status
from mao_004_detail d
inner join mao_004_trailer t
    on d.source_file = t.source_file
    and d.process_date = t.process_date
    and d.contract_id = t.contract_id
where d.process_date >= current_date;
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
-- enrollment pipeline - load bronze from multiple sources
-- =================================================================

-- load from Medicare Monthly Report (most current source)
call identifier($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_MMR')();

-- load from Enterprise Data Warehouse
call identifier($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_EDW_ENROLLMENT')();

-- load from X12-834 Enrollment Transactions
call identifier($BRONZE_SCHEMA || '.SP_LOAD_ENROLLMENT_FROM_834')();
```

**Result:** `$BRONZE_SCHEMA.ENROLLMENT` table populated with consolidated enrollment data

#### Step 2: Profile Bronze Enrollment

```sql
-- =================================================================
-- profile bronze enrollment
-- =================================================================
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'ENROLLMENT'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'ENROLLMENT', null, 20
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
-- cms returns pipeline - complete execution
-- ============================================================================

-- -------------------------------------------------------
-- MAO-004 PROCESSING (CMS Accepted/Rejected Claims)
-- -------------------------------------------------------
-- merges MAO-004 detail records from Stage to Bronze
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MAO_004_DETAIL')();

-- profile MAO-004 Detail
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MAO_004_DETAIL'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MAO_004_DETAIL', null, 20
);

-- -------------------------------------------------------
-- MAO-002 PROCESSING (CMS Accepted/Rejected Diagnosis)
-- -------------------------------------------------------
-- merges MAO-002 detail records from Stage to Bronze
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MAO_002_DETAIL')();

-- profile MAO-002 Detail
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MAO_002_DETAIL'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MAO_002_DETAIL', null, 20
);
```

#### MOR Processing (Medicare Operations Report)

Process MOR HCC views for different model versions and populations. Each view represents a specific HCC model and population segment.

```sql
-- ============================================================================
-- mor processing - all hcc model versions
-- ============================================================================

-- V24 Model - J Population (Non-PACE, Non-ESRD)
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V24_J_NON_PACE_NON_ESRD'
);

-- V24 Model - L Population (Non-PACE, ESRD)
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V24_L_NON_PACE_ESRD'
);

-- V28 Model - M Population (Non-PACE, Non-ESRD)
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_HCC_V28_M_NON_PACE_NON_ESRD'
);

-- RxHCC Model - V6
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_RX_V6'
);

-- RxHCC Model - V7
call identifier($BRONZE_SCHEMA || '.SP_MERGE_MOR_HCC_VIEW')(
    $STAGE_SCHEMA || '.VW_MOR_DETAIL_RX_V7'
);

-- profile MOR
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MOR'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MOR', null, 20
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
-- provider pipeline - complete execution
-- ============================================================================

-- step 1: load Bronze Provider
call identifier($BRONZE_SCHEMA || '.SP_LOAD_PROVIDER')();

-- step 2: load Bronze Provider Master (NPPES)
call identifier($BRONZE_SCHEMA || '.SP_LOAD_REF_PROVIDER_MASTER')();

-- step 3: profile Bronze Provider
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'PROVIDER'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'PROVIDER', null, 50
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
-- medical claims pipeline - complete execution
-- ============================================================================

-- step 1: load Medical Claims from Internal Source
-- loads claims from internal medical claims system
call identifier($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS')();

-- step 2: load X12-837P (Professional Claims)
-- loads claims from X12-837 Professional claim transactions
-- source: physician, outpatient, and non-institutional services
call identifier($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS_FROM_837')(
    $STAGE_SCHEMA || '.VW_X12_837P_MED_CLAIM'
);

-- step 3: load X12-837I (Institutional Claims)
-- loads claims from X12-837 Institutional claim transactions
-- source: hospital, facility, and institutional services
call identifier($BRONZE_SCHEMA || '.SP_LOAD_MEDICAL_CLAIMS_FROM_837')(
    $STAGE_SCHEMA || '.VW_X12_837I_MED_CLAIM'
);

-- step 4: profile Bronze Medical Claims
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'MEDICAL_CLAIMS'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'MEDICAL_CLAIMS', null, 20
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
-- rx claims pipeline - complete execution
-- ============================================================================

-- step 1: load Bronze RX Claims
call identifier($BRONZE_SCHEMA || '.SP_LOAD_RX_CLAIMS')();

-- step 2: profile Bronze RX Claims
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $BRONZE_SCHEMA, 'RX_CLAIMS'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $BRONZE_SCHEMA, 'RX_CLAIMS', null, 50
);

-- step 3: transform to Silver RX Claims
-- enriches with NDC drug reference data
-- standardizes pharmacy and prescriber information
call identifier($SILVER_SCHEMA || '.SP_LOAD_RX_CLAIM')();

-- step 4: profile Silver RX Claims
call identifier($PROFILE_SCHEMA || '.SP_INITIALIZE_TABLE_PROFILING')(
    $SILVER_SCHEMA, 'RX_CLAIM'
);
call identifier($PROFILE_SCHEMA || '.SP_PROFILE_TABLE_COMPLETE')(
    $SILVER_SCHEMA, 'RX_CLAIM', null, 20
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
-- validate all bronze tables populated
-- =================================================================
select 'ENROLLMENT' as table_name, count(*) as row_count
from identifier($BRONZE_SCHEMA || '.ENROLLMENT')
union all
select 'MAO_004_DETAIL', count(*)
from identifier($BRONZE_SCHEMA || '.MAO_004_DETAIL')
union all
select 'MAO_002_DETAIL', count(*)
from identifier($BRONZE_SCHEMA || '.MAO_002_DETAIL')
union all
select 'MOR', count(*)
from identifier($BRONZE_SCHEMA || '.MOR')
union all
select 'PROVIDER', count(*)
from identifier($BRONZE_SCHEMA || '.PROVIDER')
union all
select 'MEDICAL_CLAIMS', count(*)
from identifier($BRONZE_SCHEMA || '.MEDICAL_CLAIMS')
union all
select 'RX_CLAIMS', count(*)
from identifier($BRONZE_SCHEMA || '.RX_CLAIMS')
order by table_name;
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
| 2.1 | 2025 | Data Engineering | Lowercase SQL syntax; added external stage setup |