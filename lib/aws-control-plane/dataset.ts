import type {
  PipelineId,
  PipelineMetadata,
  RedactedLogEntry,
  SchemaProbeResult,
} from "./types";

/*
  Realistic CDC/ETL pipeline incident fixtures representing an internal
  AWS-hosted control plane (us-east-1).

  All logs and schema probes are strictly metadata-only: zero row payloads,
  zero PII, and zero warehouse secrets.
*/

export const PIPELINE_FIXTURES: Record<PipelineId, PipelineMetadata> = {
  "pg-orders-snowflake": {
    id: "pg-orders-snowflake",
    displayName: "PostgreSQL Orders -> Snowflake",
    customerTier: "enterprise",
    awsRegion: "us-east-1",
    sourceType: "PostgreSQL 16 (RDS Logical CDC)",
    destinationType: "Snowflake (us-east-1)",
    state: "stalled",
    lagSeconds: 4820,
    throughputRowsPerSec: 0,
    errorRatePct: 100,
    lastCheckpointAt: "2026-12-30T14:02:11Z",
    connectorVersion: "cdc-pg-v4.18.2",
    walSlotStatus: "active_retained_18.4GB",
    openTicketSummary:
      "Orders materialization into Snowflake stopped advancing ~80m ago; RDS replication slot WAL retention climbing fast.",
    samplePrompt:
      "Customer reports pg-orders-snowflake stopped syncing ~80 minutes ago and RDS disk usage is climbing. Diagnose root cause and propose a safe remediation.",
  },
  "mongo-events-bigquery": {
    id: "mongo-events-bigquery",
    displayName: "MongoDB Clickstream -> BigQuery",
    customerTier: "enterprise",
    awsRegion: "us-east-1",
    sourceType: "MongoDB Atlas Change Streams",
    destinationType: "Google BigQuery",
    state: "stalled",
    lagSeconds: 172800,
    throughputRowsPerSec: 0,
    errorRatePct: 100,
    lastCheckpointAt: "2026-12-28T15:10:00Z",
    connectorVersion: "cdc-mongo-v3.9.1",
    openTicketSummary:
      "Resume token invalid after customer's 48h Atlas maintenance window; requires destructive backfill decision.",
    samplePrompt:
      "Investigate why mongo-events-bigquery won't resume after the customer's Atlas maintenance window and determine whether a full backfill reset is required.",
  },
  "sqlserver-ledger-iceberg": {
    id: "sqlserver-ledger-iceberg",
    displayName: "SQL Server Ledger -> Apache Iceberg",
    customerTier: "enterprise",
    awsRegion: "us-east-1",
    sourceType: "SQL Server CDC (RDS)",
    destinationType: "AWS Glue / S3 Iceberg",
    state: "degraded",
    lagSeconds: 940,
    throughputRowsPerSec: 185,
    errorRatePct: 38.4,
    lastCheckpointAt: "2026-12-30T15:08:45Z",
    connectorVersion: "mat-iceberg-v2.6.0",
    openTicketSummary:
      "Elevated Glue catalog 429 throttling and small-file commit conflicts on financial ledger table.",
    samplePrompt:
      "sqlserver-ledger-iceberg is experiencing 38% commit errors and rising lag into S3 Iceberg. Check logs and schema, then recommend whether to pause materialization.",
  },
  "stripe-billing-redshift": {
    id: "stripe-billing-redshift",
    displayName: "Billing SaaS API -> Redshift",
    customerTier: "growth",
    awsRegion: "us-east-1",
    sourceType: "SaaS REST API (Incremental Cursor)",
    destinationType: "Amazon Redshift",
    state: "stalled",
    lagSeconds: 7400,
    throughputRowsPerSec: 0,
    errorRatePct: 100,
    lastCheckpointAt: "2026-12-30T13:19:02Z",
    connectorVersion: "saas-billing-v1.14.0",
    openTicketSummary:
      "Incremental capture returning 401 invalid_grant; support suspects OAuth rotation or API rate limit.",
    samplePrompt:
      "Diagnose why stripe-billing-redshift stopped pulling invoices two hours ago and verify live endpoint behavior before recommending credential rotation.",
  },
};

export const LOG_FIXTURES: Record<PipelineId, RedactedLogEntry[]> = {
  "pg-orders-snowflake": [
    {
      timestamp: "2026-12-30T15:18:04Z",
      level: "ERROR",
      component: "snowflake-materializer",
      code: "SF_100038",
      message:
        "Numeric value '14.50' is not recognized for column ORDERS.DISCOUNT_CENTS (target type NUMBER(38,0)); batch aborted and checkpoint held.",
    },
    {
      timestamp: "2026-12-30T15:18:05Z",
      level: "WARN",
      component: "pg-cdc-capture",
      code: "PG_WAL_RETAIN",
      message:
        "Logical replication slot cdc_orders_slot retaining 18.4 GB WAL because downstream consumer checkpoint has not advanced in 80m.",
    },
    {
      timestamp: "2026-12-30T14:02:19Z",
      level: "INFO",
      component: "pg-cdc-capture",
      code: "DDL_DETECTED",
      message:
        "Observed upstream ALTER TABLE public.orders ALTER COLUMN discount_cents TYPE numeric(12,2) at LSN 4A/91C028F0.",
    },
  ],
  "mongo-events-bigquery": [
    {
      timestamp: "2026-12-30T15:19:10Z",
      level: "ERROR",
      component: "mongo-capture",
      code: "MONGO_286",
      message:
        "ChangeStreamHistoryLost: resume token is no longer present in oplog (oplog retention window 24h < 48h downtime).",
    },
    {
      timestamp: "2026-12-30T15:19:11Z",
      level: "WARN",
      component: "checkpoint-manager",
      code: "BACKFILL_REQUIRED",
      message:
        "Incremental continuation impossible without data gap; full collection backfill reset required (estimated 42M docs, ~110 GB).",
    },
  ],
  "sqlserver-ledger-iceberg": [
    {
      timestamp: "2026-12-30T15:19:42Z",
      level: "ERROR",
      component: "iceberg-committer",
      code: "GLUE_429",
      message:
        "ThrottlingException from AWS Glue UpdateTable API (attempt 4/5); commit interval 5s creating excessive snapshot churn.",
    },
    {
      timestamp: "2026-12-30T15:19:44Z",
      level: "WARN",
      component: "iceberg-compactor",
      code: "SMALL_FILES",
      message:
        "Detected 1,840 uncompacted parquet files (<2 MB each) in partition dt=2026-12-30; recommend pausing materialization to compact and raise batch interval to 60s.",
    },
  ],
  "stripe-billing-redshift": [
    {
      timestamp: "2026-12-30T15:15:01Z",
      level: "ERROR",
      component: "saas-capture",
      code: "HTTP_401",
      message:
        "Upstream billing API rejected access token (error=invalid_grant); OAuth refresh token was revoked by workspace security admin at 13:18Z.",
    },
    {
      timestamp: "2026-12-30T15:15:02Z",
      level: "INFO",
      component: "saas-capture",
      code: "CURSOR_PRESERVED",
      message:
        "Last confirmed incremental cursor inv_cursor_994812 safely persisted; zero backfill required once OAuth credentials are rotated.",
    },
  ],
};

export const SCHEMA_PROBE_FIXTURES: Record<PipelineId, SchemaProbeResult> = {
  "pg-orders-snowflake": {
    pipelineId: "pg-orders-snowflake",
    tableName: "public.orders -> ANALYTICS.ORDERS",
    probedLiveAt: "2026-12-30T15:20:00Z",
    endpointLatencyMs: 142,
    driftDetected: true,
    summary:
      "Live probe confirmed widening drift on `discount_cents`: Postgres is NUMERIC(12,2) while Snowflake remains NUMBER(38,0). Schema evolution avoids a destructive backfill.",
    columns: [
      { name: "order_id", sourceType: "UUID", destinationType: "VARCHAR(36)", status: "match" },
      { name: "total_cents", sourceType: "BIGINT", destinationType: "NUMBER(38,0)", status: "match" },
      { name: "discount_cents", sourceType: "NUMERIC(12,2)", destinationType: "NUMBER(38,0)", status: "type_mismatch" },
      { name: "promo_code", sourceType: "TEXT", destinationType: null, status: "missing_in_destination" },
    ],
  },
  "mongo-events-bigquery": {
    pipelineId: "mongo-events-bigquery",
    tableName: "app.events -> analytics.events_raw",
    probedLiveAt: "2026-12-30T15:20:00Z",
    endpointLatencyMs: 168,
    driftDetected: false,
    summary:
      "Destination BigQuery schema matches source documents; failure is purely oplog history expiration (resume token evicted).",
    columns: [
      { name: "_id", sourceType: "ObjectId", destinationType: "STRING", status: "match" },
      { name: "event_type", sourceType: "String", destinationType: "STRING", status: "match" },
      { name: "emitted_at", sourceType: "Date", destinationType: "TIMESTAMP", status: "match" },
    ],
  },
  "sqlserver-ledger-iceberg": {
    pipelineId: "sqlserver-ledger-iceberg",
    tableName: "dbo.ledger_entries -> glue.finance.ledger_entries",
    probedLiveAt: "2026-12-30T15:20:00Z",
    endpointLatencyMs: 194,
    driftDetected: false,
    summary:
      "Schema is healthy and aligned; bottleneck is AWS Glue API throttling caused by 5s micro-batch commit frequency.",
    columns: [
      { name: "entry_id", sourceType: "BIGINT", destinationType: "bigint", status: "match" },
      { name: "amount_minor", sourceType: "BIGINT", destinationType: "bigint", status: "match" },
      { name: "posted_at", sourceType: "DATETIME2", destinationType: "timestamp", status: "match" },
    ],
  },
  "stripe-billing-redshift": {
    pipelineId: "stripe-billing-redshift",
    tableName: "GET /v2/invoices -> billing.invoices",
    probedLiveAt: "2026-12-30T15:20:00Z",
    endpointLatencyMs: 121,
    driftDetected: false,
    summary:
      "Live probe confirmed HTTP 401 invalid_grant on current token and verified cursor field `next_page_token` is intact.",
    undocumentedQuirk:
      "Live probe detected undocumented `X-RateLimit-Burst: 25/s` header on /v2/invoices (API docs claim 100/s); keep concurrency <= 4 during catch-up.",
    columns: [
      { name: "invoice_id", sourceType: "string", destinationType: "VARCHAR(64)", status: "match" },
      { name: "amount_due", sourceType: "integer", destinationType: "BIGINT", status: "match" },
      { name: "status", sourceType: "string", destinationType: "VARCHAR(32)", status: "match" },
    ],
  },
};
