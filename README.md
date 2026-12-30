# cdc-triage

Operational triage and human-gated remediation workbench for real-time CDC/ETL pipelines (`PostgreSQL`, `MongoDB`, `SQL Server`, and SaaS REST APIs into `Snowflake`, `BigQuery`, `Apache Iceberg`, and `Redshift`).

## Architecture Overview
- **Vercel Layer (Augment + Connect):** Vercel AI SDK (`Output.object` + read-only diagnostic tools), Vercel AI Gateway (Bedrock-first routing, automatic failover, FinOps cost tracking), Vercel Workflows (`"use workflow"`, `"use step"`, `RetryableError`, `defineHook` human approval), Fluid Compute (active CPU billing), and Dynamic Few-Shot In-Context Learning (ICL) with prompt caching.
- **AWS Layer (Stays Put):** EKS CDC/ETL workers, RDS/Kafka state, customer warehouse credentials, and all raw customer PII rows remain inside `us-east-1`. Crossed via Vercel Secure Compute in production.

## Local Setup
```bash
cp .env.example .env.local
npm install
npm run dev
```
