# cdc-triage

Operational triage and human-gated remediation workbench for real-time CDC/ETL pipelines (`PostgreSQL`, `SQL Server`, `MongoDB`, and SaaS REST APIs into `Snowflake`, `BigQuery`, `Apache Iceberg`, and `Redshift`).

- **Live Demo:** https://cdc-triage.vercel.app
- **Architecture & Rollout Design:** [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md)

Demonstrates **Augment + Connect** with **Vercel AI Cloud** alongside an existing AWS data platform while keeping all data planes, warehouse secrets, and raw customer PII inside `us-east-1`.

## Architecture Overview

- **Vercel Layer (Augment + Connect):**
  - **Vercel AI SDK** — strictly read-only diagnostic tools (`getPipelineHealth`, `fetchRecentLogs`, `probeDestinationSchema`), `stepCountIs(5)` loop bounds, schema-validated `Output.object()` structured diagnosis, and a frozen prompt-cached system prefix (`STATIC_SYSTEM_PROMPT` + `TOOL_ORDER`).
  - **Vercel AI Gateway** — unified multi-model endpoint with AWS Bedrock-first routing (`order: ["bedrock", "anthropic"]`), automatic sequential failover, prompt-cache telemetry, and per-run FinOps cost attribution.
  - **Vercel Workflows** — durable multi-step triage (`"use workflow"`, `"use step"`, `RetryableError`), zero-CPU human approval pause (`defineHook` / `resumeHook`), and closed-loop ICL operator feedback (`recordOperatorFeedbackStep`).
  - **Fluid Compute** — active CPU billing during concurrent AWS metadata probes and LLM waits.
  - **Dynamic Few-Shot ICL** — curated incident bank (`misleading_ticket`, `healthy_pipeline`, `prompt_injection`, `undocumented_quirk` guardrails) plus immediate closed-loop operator corrections without fine-tuning.
- **AWS Layer (Stays on AWS `us-east-1`):**
  - EKS CDC/ETL workers, RDS/Kafka/S3 checkpoints, Secrets Manager warehouse credentials, and all raw customer PII rows (`X-PII-Rows-Exposed: 0`).
  - Control Plane enforces constant-time Bearer auth (`401`), human-approval audit gating (`403`), and `Idempotency-Key` retry deduplication. Crossed via **Vercel Secure Compute** (AWS VPC peering + static egress IPs) in production.

## Quick Start

```bash
cp .env.example .env.local
npm install
npm run dev
```

Set `AI_GATEWAY_API_KEY` in `.env.local` (or Vercel Environment Variables) to execute live LLM structured output and failover through Vercel AI Gateway. Without an API key, the app runs a clearly labeled deterministic fallback trace while still executing live AWS boundary HTTP calls, dynamic ICL retrieval, and durable Vercel Workflow hooks.

## Verification & Evals

```bash
# TypeScript static check
npm run typecheck

# Unit, runtime AWS boundary (401/403/503/Idempotency-Key), security hygiene & ICL tests
npm test

# 4-tier architecture, safety, ICL retrieval & Zero-Shot vs. Few-Shot benchmark
npm run eval

# Full live E2E rubric against a deployed Vercel URL
EVAL_BASE_URL=https://<your-vercel-url> npm run eval
```

## Full Architecture & Rollout Artifact

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) for the complete customer-ready design covering problem statement, Mermaid current/target diagrams, explicit AWS boundary rationale, Vercel primitive trade-offs, rollout/canary/rollback plan, technical & business KPIs, known limitations, and AI validation methodology.
