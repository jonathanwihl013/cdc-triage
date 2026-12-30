import { randomBytes, timingSafeEqual } from "node:crypto";
import type { NextRequest } from "next/server";
import {
  LOG_FIXTURES,
  PIPELINE_FIXTURES,
  SCHEMA_PROBE_FIXTURES,
} from "@/lib/aws-control-plane/dataset";
import type {
  PipelineHealthState,
  PipelineId,
  RemediationAction,
  RemediationReceipt,
} from "@/lib/aws-control-plane/types";

/*
  Isolated External Boundary Route: Simulated AWS CDC Control Plane (us-east-1)

  In production, this service lives inside the customer's AWS VPC behind an
  internal ALB / API Gateway, reached from Vercel via **Secure Compute**
  (AWS VPC Peering + static egress IPs) and short-lived IAM/OIDC credentials.

  Boundary invariants enforced here:
    1. Scoped bearer token verification (`AWS_CONTROL_PLANE_TOKEN`, constant-time).
    2. Strict metadata-only responses (zero customer row payloads / zero PII).
    3. Realistic cross-VPC network latency (~135ms) and optional fault injection
       to verify durable step retries.
    4. Audit-gated & idempotent mutations: `execute_remediation` rejects calls
       missing `approvedBy` / `approvalRunId` with 403, and deduplicates retries
       using `Idempotency-Key` (or `approvalRunId:action`) so workflow retries
       never double-trigger a backfill.
*/

const DEFAULT_DEV_TOKEN = "dev-scoped-control-plane-token";

const globalForAwsState = globalThis as typeof globalThis & {
  __awsPipelineStates?: Partial<Record<PipelineId, PipelineHealthState>>;
  __awsRemediationReceipts?: Map<string, RemediationReceipt>;
  __awsFaultCounter?: number;
};

function getToken(): string {
  return process.env.AWS_CONTROL_PLANE_TOKEN || DEFAULT_DEV_TOKEN;
}

function getReceiptCache(): Map<string, RemediationReceipt> {
  if (!globalForAwsState.__awsRemediationReceipts) {
    globalForAwsState.__awsRemediationReceipts = new Map();
  }
  return globalForAwsState.__awsRemediationReceipts;
}

function isAuthorized(request: NextRequest): boolean {
  const header = request.headers.get("authorization") ?? "";
  if (!header.startsWith("Bearer ")) return false;
  const provided = Buffer.from(header.slice("Bearer ".length).trim());
  const expected = Buffer.from(getToken());
  return provided.length === expected.length && timingSafeEqual(provided, expected);
}

function boundaryHeaders(): HeadersInit {
  return {
    "Cache-Control": "private, no-store",
    "X-Data-Boundary": "aws-us-east-1-metadata-only",
    "X-PII-Rows-Exposed": "0",
  };
}

function isPipelineId(value: unknown): value is PipelineId {
  return typeof value === "string" && value in PIPELINE_FIXTURES;
}

const VALID_ACTIONS: RemediationAction[] = [
  "trigger_backfill_reset",
  "apply_schema_evolution",
  "pause_materialization",
  "rotate_oauth_refresh",
];

function currentStateFor(id: PipelineId): PipelineHealthState {
  return globalForAwsState.__awsPipelineStates?.[id] ?? PIPELINE_FIXTURES[id].state;
}

export async function POST(request: NextRequest) {
  if (!isAuthorized(request)) {
    return Response.json(
      { error: "unauthorized_control_plane_token" },
      { status: 401, headers: boundaryHeaders() },
    );
  }

  // Simulate realistic cross-VPC round-trip latency (Vercel -> AWS us-east-1).
  await new Promise((resolve) => setTimeout(resolve, 135));

  let body: Record<string, unknown>;
  try {
    body = (await request.json()) as Record<string, unknown>;
  } catch {
    return Response.json(
      { error: "invalid_json" },
      { status: 400, headers: boundaryHeaders() },
    );
  }

  // Optional transient fault injection to prove durable workflow step retries.
  if (body.injectTransientFault === true) {
    globalForAwsState.__awsFaultCounter = (globalForAwsState.__awsFaultCounter ?? 0) + 1;
    if (globalForAwsState.__awsFaultCounter % 2 === 1) {
      return Response.json(
        {
          error: "aws_upstream_transient_503",
          detail: "Simulated transient AWS control-plane 503 for retry verification.",
        },
        { status: 503, headers: boundaryHeaders() },
      );
    }
  }

  const op = body.operation;

  if (op === "list_pipelines") {
    const pipelines = (Object.keys(PIPELINE_FIXTURES) as PipelineId[]).map((id) => ({
      ...PIPELINE_FIXTURES[id],
      state: currentStateFor(id),
    }));
    return Response.json({ pipelines }, { headers: boundaryHeaders() });
  }

  if (!isPipelineId(body.pipelineId)) {
    return Response.json(
      { error: "unknown_pipeline_id" },
      { status: 404, headers: boundaryHeaders() },
    );
  }

  const pipelineId = body.pipelineId;

  if (op === "get_health") {
    return Response.json(
      {
        ...PIPELINE_FIXTURES[pipelineId],
        state: currentStateFor(pipelineId),
      },
      { headers: boundaryHeaders() },
    );
  }

  if (op === "fetch_logs") {
    return Response.json(
      {
        pipelineId,
        awsRegion: "us-east-1",
        piiRedacted: true,
        entries: LOG_FIXTURES[pipelineId],
      },
      { headers: boundaryHeaders() },
    );
  }

  if (op === "probe_schema") {
    return Response.json(
      {
        ...SCHEMA_PROBE_FIXTURES[pipelineId],
        probedLiveAt: new Date().toISOString(),
      },
      { headers: boundaryHeaders() },
    );
  }

  if (op === "execute_remediation") {
    const action = body.action as RemediationAction;
    const approvedBy = typeof body.approvedBy === "string" ? body.approvedBy.trim() : "";
    const approvalRunId =
      typeof body.approvalRunId === "string" ? body.approvalRunId.trim() : "";

    if (!VALID_ACTIONS.includes(action)) {
      return Response.json(
        { error: "invalid_remediation_action" },
        { status: 400, headers: boundaryHeaders() },
      );
    }

    // Hard boundary guard: mutating operations MUST carry an explicit human approval reference.
    if (!approvedBy || !approvalRunId) {
      return Response.json(
        {
          error: "approval_audit_required",
          detail:
            "AWS Control Plane rejects mutating remediations without approvedBy and approvalRunId.",
        },
        { status: 403, headers: boundaryHeaders() },
      );
    }

    // Idempotency guard: if a workflow step times out after AWS executes and retries,
    // return the original receipt instead of triggering a duplicate backfill/mutation.
    const idempotencyKey =
      request.headers.get("idempotency-key")?.trim() ||
      `${approvalRunId}:${pipelineId}:${action}`;
    const existing = getReceiptCache().get(idempotencyKey);
    if (existing) {
      return Response.json(
        { ...existing, deduplicated: true },
        { headers: boundaryHeaders() },
      );
    }

    const newState: PipelineHealthState =
      action === "pause_materialization" ? "degraded" : "healthy";

    globalForAwsState.__awsPipelineStates = {
      ...(globalForAwsState.__awsPipelineStates ?? {}),
      [pipelineId]: newState,
    };

    const receipt: RemediationReceipt = {
      receiptId: `aws-rem-${randomBytes(4).toString("hex")}`,
      pipelineId,
      action,
      approvedBy,
      executedAt: new Date().toISOString(),
      awsRegion: "us-east-1",
      newState,
      idempotencyKey,
      deduplicated: false,
      detail: `Executed ${action} on ${pipelineId} inside AWS us-east-1 (workflow run ${approvalRunId}, approved by ${approvedBy}).`,
    };

    getReceiptCache().set(idempotencyKey, receipt);
    return Response.json(receipt, { headers: boundaryHeaders() });
  }

  return Response.json(
    { error: "unsupported_operation" },
    { status: 400, headers: boundaryHeaders() },
  );
}
