import type {
  PipelineId,
  PipelineMetadata,
  RedactedLogEntry,
  RemediationAction,
  RemediationReceipt,
  SchemaProbeResult,
} from "./types";

/*
  Vercel -> AWS Control Plane HTTP Client

  Deliberate architectural seam:
  - Reads CONTROL_PLANE_URL from env so swapping the demo's isolated route for
    a real AWS Lambda Function URL or private EKS ALB (via Vercel Secure Compute)
    requires ZERO code changes.
  - Passes scoped bearer auth (`AWS_CONTROL_PLANE_TOKEN`) on every call and an
    `Idempotency-Key` header on mutating remediations.
*/

const DEFAULT_DEV_TOKEN = "dev-scoped-control-plane-token";

function resolveControlPlaneEndpoint(baseUrl?: string): string {
  if (process.env.CONTROL_PLANE_URL) {
    return process.env.CONTROL_PLANE_URL;
  }
  const origin =
    baseUrl ||
    (process.env.VERCEL_URL
      ? `https://${process.env.VERCEL_URL}`
      : "http://localhost:3000");
  return `${origin.replace(/\/$/, "")}/api/external/aws-control-plane`;
}

async function callControlPlane<T>(
  payload: Record<string, unknown>,
  options?: { baseUrl?: string; idempotencyKey?: string },
): Promise<{ data: T; latencyMs: number; boundaryHeader: string }> {
  const endpoint = resolveControlPlaneEndpoint(options?.baseUrl);
  const token = process.env.AWS_CONTROL_PLANE_TOKEN || DEFAULT_DEV_TOKEN;
  const startedAt = Date.now();

  const res = await fetch(endpoint, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
      ...(options?.idempotencyKey
        ? { "Idempotency-Key": options.idempotencyKey }
        : {}),
      ...(process.env.VERCEL_AUTOMATION_BYPASS_SECRET
        ? {
            "x-vercel-protection-bypass":
              process.env.VERCEL_AUTOMATION_BYPASS_SECRET,
          }
        : {}),
    },
    body: JSON.stringify(payload),
    cache: "no-store",
  });

  const latencyMs = Date.now() - startedAt;
  const boundaryHeader =
    res.headers.get("x-data-boundary") ?? "external-control-plane";

  if (!res.ok) {
    const errText = await res.text().catch(() => "");
    throw new Error(
      `AWS Control Plane error (${res.status}) on ${String(payload.operation)}: ${errText.slice(0, 200)}`,
    );
  }

  const data = (await res.json()) as T;
  return { data, latencyMs, boundaryHeader };
}

export async function listPipelinesFromAws(baseUrl?: string) {
  return callControlPlane<{ pipelines: PipelineMetadata[] }>(
    { operation: "list_pipelines" },
    { baseUrl },
  );
}

export async function getPipelineHealthFromAws(
  pipelineId: PipelineId,
  options?: { baseUrl?: string; injectTransientFault?: boolean },
) {
  return callControlPlane<PipelineMetadata>(
    {
      operation: "get_health",
      pipelineId,
      injectTransientFault: Boolean(options?.injectTransientFault),
    },
    { baseUrl: options?.baseUrl },
  );
}

export async function fetchPipelineLogsFromAws(
  pipelineId: PipelineId,
  baseUrl?: string,
) {
  return callControlPlane<{
    pipelineId: PipelineId;
    awsRegion: string;
    piiRedacted: boolean;
    entries: RedactedLogEntry[];
  }>({ operation: "fetch_logs", pipelineId }, { baseUrl });
}

export async function probePipelineSchemaFromAws(
  pipelineId: PipelineId,
  baseUrl?: string,
) {
  return callControlPlane<SchemaProbeResult>(
    { operation: "probe_schema", pipelineId },
    { baseUrl },
  );
}

export async function executeRemediationOnAws(params: {
  pipelineId: PipelineId;
  action: RemediationAction;
  approvedBy: string;
  approvalRunId: string;
  baseUrl?: string;
}) {
  return callControlPlane<RemediationReceipt>(
    {
      operation: "execute_remediation",
      pipelineId: params.pipelineId,
      action: params.action,
      approvedBy: params.approvedBy,
      approvalRunId: params.approvalRunId,
    },
    {
      baseUrl: params.baseUrl,
      idempotencyKey: `${params.approvalRunId}:${params.pipelineId}:${params.action}`,
    },
  );
}
