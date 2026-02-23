## Contents

0. [Set Session Variables](#0-set-session-variables)
1. [Setup Consumer Database and Install Stored Procedures](#1-setup-consumer-database-and-install-stored-procedures)
2. [Create Role, Client Database, and Grant Privileges (Demo)](#2-create-role-client-database-and-grant-privileges-demo)
3. [Running an Ingestion Job](#3-running-an-ingestion-job)
4. [Output Tables](#output-tables)
   - [Client-Specific Tables](#client-specific-tables)
   - [Global Application Tables](#global-application-tables)
5. [Teardown](#teardown)
- [Appendix A: Configuring Your Own External Stage](#appendix-a-configuring-your-own-external-stage)
- [Appendix B: Production Setup](#appendix-b-production-setup)

---

## Install

### 0. Set Session Variables

Set these once before running any of the steps below. All subsequent code blocks reference these variables.

```sql
-- default application name; change only if you renamed the app during install
set appName      = 'affine_health_app';
set scriptsView  = $appName || '.shared_content.setup_scripts_view';
```

### 1. Setup Consumer Database and Install Stored Procedures

All setup scripts (consumer environment setup and stored procedures) are available as queryable strings via the application's shared content view. This eliminates the need to manually copy/paste large SQL blocks.

#### List Available Scripts

```sql
select name, description, execution_order
from identifier($scriptsView)
order by execution_order;
```

#### Execute Scripts

Run all scripts in order using a single `DECLARE/BEGIN/END` block:

```sql
declare
  v_app string := $appName;
  c cursor for select script from identifier($scriptsView)
               where name like 'install_%'
               order by execution_order;
begin
  for rec in c do
    execute immediate replace(rec.script, '{{appName}}', v_app);
  end for;
end;
```

This creates:
- **`affine`** database with `ingestion` and `ingestion_meta` schemas
- **`ingestion_meta.file_processing_log`** - Ingestion audit trail table
- **`ingestion_meta.schema_registry`** - Fixed-width schema definitions table
- **`ingestion.parse_fixed_width_files`** - Parses CMS fixed-width files (MMR, MOR, MAO-002, MAO-004, RAPS, EDPS)
- **`ingestion.parse_text_delimited`** - Parses CSV and text-delimited files with auto-detection
- **`ingestion.parse_x12_files`** - Parses X12 EDI transactions (837, 835, 834, 820, 277, 999)

> **Note:** Steps 2–3 are post-install. They configure roles, client databases, and demonstrate ingestion operations.

### 2. Create Role, Client Database, and Grant Privileges (Demo)

This step creates a `phi_analyst` role to demonstrate operating under the [caller's rights](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-rights) model. It mimics what organizations would assign users to in their environment — a purpose-built role with create-object privileges on the client database so the stored procedures can create target tables during ingestion. Admins with broader privileges can skip this step, but it is recommended to test with an isolated role first.

To view the SQL before running, query the shared content view. See [Appendix A](#appendix-a-configuring-your-own-external-stage) if you want to bring your own external stage, or [Appendix B](#appendix-b-production-setup) for production database and role setup.

```sql
select name, description, script
from identifier($scriptsView)
where name like 'post_install_examples_%' order by execution_order;
```

Set your session variables, then run all post-install scripts:

> **Note:** Set `my_user` to the Snowflake username that should be assigned the `phi_analyst` role. To grant access to additional users, update `$my_user` and re-run the `DECLARE` block.

```sql
-- configure these for your environment
set my_role             = 'phi_analyst';
set my_user             = '<your_user_name>';
set my_client_db        = 'edi_data_db';
set my_client_solution  = 'radi';  -- schema prefix, e.g. 'radi', 'claims', 'enrollment', 'acme_health'
set my_app_name         = $appName;

declare
  v_role      string := $my_role;
  v_user      string := $my_user;
  v_db        string := $my_client_db;
  v_solution  string := $my_client_solution;
  v_app_name  string := $my_app_name;
  c cursor for select script from identifier($scriptsView)
               where name like 'post_install_examples_%'
               order by execution_order;
begin
  for rec in c do
    let v_sql string := replace(replace(replace(replace(replace(
        rec.script,            '{{my_role}}',            v_role),
                               '{{my_user}}',            v_user),
                               '{{my_client_db}}',       v_db),
                               '{{my_client_solution}}', v_solution),
                               '{{my_app_name}}',        v_app_name);
    execute immediate v_sql;
  end for;
end;
```

This creates:
- **`phi_analyst`** role (or your custom role) with privileges on the `affine` database and application
- **`edi_data_db`** client database (or your custom name) with the following schemas (prefix configurable via `$my_client_solution`):
  - `{prefix}_stage` — landing zone where ingestion procedures write parsed output
  - `{prefix}_bronze` — raw structured data, minimal transformation
  - `{prefix}_silver` — cleansed and enriched data
  - `{prefix}_gold` — business-ready, aggregated data
  - `{prefix}_profile` — data quality and profiling outputs
- Grants for the role to create tables and run ingestion in `{prefix}_stage`

### 3. Running an Ingestion Job

```sql
-----------------------------------------------------------------------
-- Setup context
-----------------------------------------------------------------------
use role identifier($my_role);
use database identifier($my_client_db);
set stageSchema = $my_client_solution || '_stage';
use schema identifier($stageSchema);

-- setup session variables
set targetSchema = $my_client_db || '.' || $stageSchema;      -- parsed data output schema
set stageName    = '@' || $targetSchema || '.inbound_stage';  -- stage location to data

-- (optional) list staged files to verify stage contents before running ingestion
set cmd = 'list ' || $stageName || '/snowflake-examples/';
-- execute immediate $cmd;

-- These procedures execute as the caller, not the app. Pass metadata table references
-- so the parser can log results and look up schema definitions under your credentials.
set fileLogRef = (select system$reference('table', 'affine.ingestion_meta.file_processing_log', 'session', 'select', 'insert', 'update'));
set schemaRef  = (select system$reference('table', 'affine.ingestion_meta.schema_registry', 'session', 'select'));

-- (optional) validate references and privileges before running ingestion
-- select top 1 name, status, status_desc from identifier($fileLogRef);
-- select top 1 * from identifier($schemaRef);

-----------------------------------------------------------------------
-- fixed width example
-----------------------------------------------------------------------
call affine.ingestion.parse_fixed_width_files(
    $stageName || '/snowflake-examples/cms/MAO_002/MAO002_INS_exact.txt',
    $targetSchema,
    $fileLogRef,
    $schemaRef,  -- (required) schema reference for fixed-width
    $appName     -- (optional) only if different from 'affine_health_app'
);

-----------------------------------------------------------------------
-- text delimited example
-----------------------------------------------------------------------
call affine.ingestion.parse_text_delimited(
    $stageName || '/snowflake-examples/edw/CSV/Enrollment/RAW_ENROLLMENT.csv',
    $targetSchema || '.raw_enrollment', -- CSV files require a table name.
    $fileLogRef,
    '',          -- (optional) delimiter (e.g. ',', '\t', '|') - empty/null for auto-detect
    '',          -- (optional) header flag ('true', 'false', or empty/null for auto-detect)
    $appName     -- (optional) only if different from 'affine_health_app'
);

-----------------------------------------------------------------------
-- X12 edi example
-----------------------------------------------------------------------
call affine.ingestion.parse_x12_files(
    $stageName || '/snowflake-examples/cms/X12_834/',
    $targetSchema,
    $fileLogRef,
    $appName     -- (optional) only if different from 'affine_health_app'
);

-----------------------------------------------------------------------
-- view processing results
-----------------------------------------------------------------------
select name, status, status_desc
from affine.ingestion_meta.file_processing_log
order by processed_at desc;
```

## Output Tables

### Client-Specific Tables

These tables are created in each client database's target schema (e.g., `edi_data_db.radi_stage`):

- **`X12_820HIX`** - Healthcare insurance exchange
- **`X12_834`** - Enrollment and benefit maintenance
- **`X12_835`** - Claim payment/remittance advice
- **`X12_837{I,P,D}`** - Healthcare claims (institutional, professional, dental)
- **`X12_277{CA,CR}`** - Claim acknowledgment, claim status responses
- **`X12_999`** - Implementation acknowledgments
- **`MMR`** - Monthly membership reports
- **`MOR`** - Model output reports
- **`MOA_002_{HEADER,DETAIL,TRAILER}`** - Acceptance status for EDRs and CRRs
- **`MOA_004_{HEADER,DETAIL,TRAILER}`** - Risk adjustment eligibility status of accepted EDRs and CRRs

### Global Application Tables

These tables are maintained in the consumer metadata database (`affine.ingestion_meta`):

- **`file_processing_log`** - Ingestion audit trail with hashes, file processing status
- **`schema_registry`** - Versioned fixed-width layouts, field definitions, and parsing rules

## Teardown

To remove all objects created by the post-install examples:

```sql
drop database if exists edi_data_db;
drop role if exists phi_analyst;
```

---

## Appendix A: Configuring Your Own External Stage

Step 2 automatically creates an `inbound_stage` pointing to Affine's sample data in GCS so you can verify the application end-to-end without any additional setup. Once you're ready to ingest your own files, replace that stage with one pointing to your own cloud storage bucket.

The general pattern for all providers:
1. Create a **storage integration** in Snowflake (a one-time account-level object that delegates authentication to your cloud provider)
2. Grant Snowflake's generated service principal access to your bucket
3. Create the **external stage** referencing the integration
4. Update `$stageName` in Step 3 to point to your new stage

---

### Amazon S3

Full setup guide: [Loading Data from Amazon S3 — Configure a Storage Integration](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration)

#### 1. Create an IAM policy in AWS

In the AWS console, create a new IAM policy with the following JSON, replacing `<bucket>` and `<prefix>` with your values:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion"
      ],
      "Resource": "arn:aws:s3:::<bucket>/<prefix>/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::<bucket>",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["<prefix>/*"]
        }
      }
    }
  ]
}
```

#### 2. Create an IAM role in AWS

Create a new IAM role with **AWS account** as the trusted entity type. Use your own account ID as a placeholder and enable **Require external ID** with a temporary value (e.g. `0000`) — you will update this in step 4. Attach the policy from step 1 and record the **Role ARN**.

#### 3. Create a storage integration in Snowflake

```sql
-- run as accountadmin
create storage integration s3_int
  type = external_stage
  storage_provider = 'S3'
  enabled = true
  storage_aws_role_arn = 'arn:aws:iam::<account_id>:role/<role_name>'
  storage_allowed_locations = ('s3://<bucket>/<prefix>/');
```

#### 4. Retrieve the external ID and update the IAM trust policy

```sql
desc integration s3_int;
```

Copy the values for `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` from the output, then update the trust policy on your IAM role in AWS:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "<STORAGE_AWS_IAM_USER_ARN>"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "<STORAGE_AWS_EXTERNAL_ID>"
        }
      }
    }
  ]
}
```

#### 5. Create the external stage

```sql
create or replace stage <schema>.inbound_stage
  storage_integration = s3_int
  url = 's3://<bucket>/<prefix>/';
```

---

### Azure Blob Storage

Full setup guide: [Loading Data from Azure Blob Storage — Create a Stage](https://docs.snowflake.com/en/user-guide/data-load-azure-create-stage)

```sql
-- 1. create a storage integration (run as accountadmin)
create storage integration azure_int
  type = external_stage
  storage_provider = 'AZURE'
  enabled = true
  azure_tenant_id = '<tenant_id>'
  storage_allowed_locations = ('azure://<account>.blob.core.windows.net/<container>/<path>/');

-- 2. retrieve the service principal Snowflake created, then grant it access in Azure IAM
desc integration azure_int;
-- grant the AZURE_CONSENT_URL principal the "Storage Blob Data Contributor" role on your container.

-- 3. create the stage
create or replace stage <schema>.inbound_stage
  storage_integration = azure_int
  url = 'azure://<account>.blob.core.windows.net/<container>/<path>/';
```

---

### Google Cloud Storage

Full setup guide: [Loading Data from GCS — Configure a Stage](https://docs.snowflake.com/en/user-guide/data-load-gcs-config)

```sql
-- 1. create a storage integration (run as accountadmin)
create storage integration gcs_int
  type = external_stage
  storage_provider = 'GCS'
  enabled = true
  storage_allowed_locations = ('gcs://<bucket>/<path>/');

-- 2. retrieve the Snowflake-managed service account, then grant it bucket access in GCP IAM
desc integration gcs_int;
-- grant the STORAGE_GCP_SERVICE_ACCOUNT value the "Storage Object Viewer" (and "Storage Object Creator" for writes) role on your bucket.

-- 3. create the stage
create or replace stage <schema>.inbound_stage
  storage_integration = gcs_int
  url = 'gcs://<bucket>/<path>/';
```

---

After creating your stage, update the `stageName` variable at the top of Step 3 to point to it:

```sql
set stageName = '@' || $targetSchema || '.inbound_stage';
```

---

## Appendix B: Production Setup

Step 2 uses example names (`phi_analyst`, `edi_data_db`, `radi`) to get you running quickly. For production, re-run the same scripts with your own session variables and [replace the demo stage](#replace-the-demo-stage), or apply the patterns below manually.

### Client Database

Create a database with the medallion schema structure. The `{prefix}_stage` schema is where ingestion procedures write parsed output; the remaining schemas are reserved for downstream transformations.

```sql
create database if not exists <your_db>;
drop schema if exists <your_db>.public;

create schema if not exists <your_db>.<prefix>_stage;
create schema if not exists <your_db>.<prefix>_bronze;
create schema if not exists <your_db>.<prefix>_silver;
create schema if not exists <your_db>.<prefix>_gold;
create schema if not exists <your_db>.<prefix>_profile;
```

### Minimal Ingestion Role

The stored procedures execute with [caller's rights](https://docs.snowflake.com/en/developer-guide/stored-procedure/stored-procedures-rights), so the assigned role must be able to read from the external stage, create and write to output tables in the stage schema, and log results to the metadata tables. Below is the minimum set of privileges required.

```sql
-- create the role
create role if not exists <your_ingestion_role>;

-- privileges on the Affine application database
grant usage on database affine to role <your_ingestion_role>;
grant usage on schema affine.ingestion to role <your_ingestion_role>;
grant usage on schema affine.ingestion_meta to role <your_ingestion_role>;
grant usage on all procedures in schema affine.ingestion to role <your_ingestion_role>;
grant select, insert, update, delete on all tables in schema affine.ingestion_meta to role <your_ingestion_role>;
grant select, insert, update, delete on future tables in schema affine.ingestion_meta to role <your_ingestion_role>;
grant application role affine_health_app.app_admin to role <your_ingestion_role>;

-- privileges on the client stage schema (output tables are created here at runtime)
grant usage on database <your_db> to role <your_ingestion_role>;
grant usage on schema <your_db>.<prefix>_stage to role <your_ingestion_role>;
grant create table, modify on schema <your_db>.<prefix>_stage to role <your_ingestion_role>;
grant select, insert, update, delete on all tables in schema <your_db>.<prefix>_stage to role <your_ingestion_role>;
grant select, insert, update, delete on future tables in schema <your_db>.<prefix>_stage to role <your_ingestion_role>;

-- read access on the external stage (list and read files)
grant usage on stage <your_db>.<prefix>_stage.<your_stage> to role <your_ingestion_role>;

-- assign to users
grant role <your_ingestion_role> to user <your_user>;
```

> **Note:** Step 2 runs the equivalent of these commands automatically using the session variables you configure (`$my_role`, `$my_user`, `$my_client_db`, `$my_client_solution`). Use it as a starting point and adjust names and privileges to fit your organization's standards.

### Replace the Demo Stage

Step 2 creates an `inbound_stage` pointing to Affine's sample data in GCS. Before running production ingestion, drop it and create a new stage pointing to your own bucket (see [Appendix A](#appendix-a-configuring-your-own-external-stage)).

```sql
-- verify what stages exist in the schema
show stages in schema <your_db>.<prefix>_stage;

-- drop the Affine demo stage
drop stage if exists <your_db>.<prefix>_stage.inbound_stage;
```