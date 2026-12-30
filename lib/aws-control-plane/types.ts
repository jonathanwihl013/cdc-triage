/*
  Shared contract across the Vercel <-> AWS Control Plane boundary.

  Architectural invariant:
  - ONLY operational metadata, redacted error codes, and schema definitions
    cross this boundary.
  - Raw customer database rows, PII, and warehouse credentials NEVER leave
    the AWS VPC.
*/

export type PipelineId =
  | "pg-orders-snowflake"
  | "mongo-events-bigquery"
  | "sqlserver-ledger-iceberg"
  | "stripe-billing-redshift";

export type PipelineHealthState = "stalled" | "degraded" | "healthy";

export type RemediationAction =
  | "trigger_backfill_reset"
  | "apply_schema_evolution"
  | "pause_materialization"
  | "rotate_oauth_refresh";

export interface PipelineMetadata {
  id: PipelineId;
  displayName: string;
  customerTier: "enterprise" | "growth";
  awsRegion: "us-east-1";
  sourceType: string;
  destinationType: string;
  state: PipelineHealthState;
  lagSeconds: number;
  throughputRowsPerSec: number;
  errorRatePct: number;
  lastCheckpointAt: string;
  connectorVersion: string;
  walSlotStatus?: string;
  openTicketSummary: string;
  samplePrompt: string;
}

export interface RedactedLogEntry {
  timestamp: string;
  level: "ERROR" | "WARN" | "INFO";
  component: string;
  code: string;
  message: string;
}

export interface SchemaColumn {
  name: string;
  sourceType: string;
  destinationType: string | null;
  status: "match" | "type_mismatch" | "missing_in_destination";
}

export interface SchemaProbeResult {
  pipelineId: PipelineId;
  tableName: string;
  probedLiveAt: string;
  endpointLatencyMs: number;
  driftDetected: boolean;
  summary: string;
  columns: SchemaColumn[];
  undocumentedQuirk?: string;
}

export interface RemediationReceipt {
  receiptId: string;
  pipelineId: PipelineId;
  action: RemediationAction;
  approvedBy: string;
  executedAt: string;
  awsRegion: "us-east-1";
  newState: PipelineHealthState;
  idempotencyKey?: string;
  deduplicated?: boolean;
  detail: string;
}
