1. [What Is the Affine Health Ingestion?](#what-is-affine-health-ingestion)
2. [Business Needs](#business-needs)
3. [Capabilities](#capabilities)
4. [Supported File Types](#supported-file-types)
5. [Getting Started](#getting-started)

## What Is Affine Health Ingestion?

The Affine Health Ingestion is a **Snowflake Native Application** for enterprise-grade healthcare data ingestion. It provides deterministic, idempotent pipelines for parsing and cataloging X12 EDI transactions, CMS fixed-width files, and text-delimited data directly within your Snowflake environment.

## Business Needs

Get a visual representation of your ingestion health. Pick the abstraction level you want for insights: database/schema/client views, tag datasets in a **medallion architecture** (bronze/silver/gold*), or drill down into **column-level parsing metrics** for X12 and fixed-width files.

- Prevent duplicate ingestion with content-hash deduplication and a full receipt audit trail
- Enforce consistent parsing using a global schema registry for fixed-width layouts
- Improve data quality with format/length checks, control totals, and reject handling
- Accelerate multi-client onboarding with isolated workspaces and reusable parsing specs
- Strengthen compliance with lineage, PHI-aware access controls, and durable ingestion logs
- Enable downstream analytics to move faster with clean, consistent bronze-layer outputs
- Reduce internal costs by avoiding reprocessing, curbing uncontrolled growth, and standardizing pipelines

_* Bronze-to-silver-to-gold transformations are offered as consumer-side run-books; this app itself remains ingestion-only._

## Capabilities

- **External Stages** - Landing zone integration with S3, Azure, and GCP
- **File Catalog & Hash Registry** - SHA-256 content hashing, receipt timestamps, and source tracking
- **Schema Registry** - Versioned fixed-width layouts, field definitions, and parsing rules
- **Ingestion Logs & Metrics** - Run history, parse/error rates, and processing status
- **Stored Procedures** - Parsers for X12, fixed-width, and text-delimited files

## Supported File Types

**X12 EDI Transactions**
- X12 277 - Claim Acknowledgment / Claim Status Response
- X12 820 - Health Insurance Exchange Related Payments / Payment Orders
- X12 834 - Enrollment/benefit maintenance
- X12 835 - Claim payment/advice
- X12 837 - Health care claim (Professional / Institutional / Dental)
- X12 999 - Implementation acknowledgment

**CMS Fixed-Width Files**
- MMR - Monthly Membership Report (enrollment/eligibility)
- MOR - Model Output Report (risk model outputs)
- MOA-002 - Acceptance status for submitted EDRs and CRRs
- MOA-004 - Risk adjustment eligibility status of accepted EDRs and CRRs
- RAPS - Risk Adjustment Processing System
- EDPS - Encounter Data Processing System

**Text-Delimited Files**
- CSV files with configurable or auto-detected delimiters

---

## Getting Started

To begin using the Affine Health Ingestion:

1. **[Installation Guide](Installation-Guide)** — Set up and configure the application in your Snowflake environment
2. **[Runbook (day-to-day)](Runbook)** — Operational procedures and day-to-day usage
