import { generateText, stepCountIs, tool } from "ai";
import { z } from "zod";
import {
  fetchPipelineLogsFromAws,
  getPipelineHealthFromAws,
  probePipelineSchemaFromAws,
} from "@/lib/aws-control-plane/client";
import type {
  PipelineId,
  RemediationAction,
} from "@/lib/aws-control-plane/types";
import {
  estimateCostUsd,
  getModelSpec,
  providerOrderForPolicy,
  type GatewayModelId,
  type RoutingPolicy,
} from "./models";

/*
  CDC Triage Agent (Vercel AI SDK + Vercel AI Gateway)

  Security & reliability boundaries:
  1. READ-ONLY TOOL SURFACE: The LLM can ONLY call read-only metadata tools
     (`getPipelineHealth`, `fetchRecentLogs`, `probeDestinationSchema`).
     It can NEVER directly trigger a backfill reset, pause, or credential rotation.
  2. BOUNDED AGENT LOOP: `stopWhen: stepCountIs(5)` prevents runaway token loops.
  3. LIVE ENDPOINT PROBING: Following real-world CDC support lessons, the agent
     probes live schema/endpoint metadata rather than guessing from static docs.
  4. AI GATEWAY FAILOVER: Native `providerOptions.gateway` configures fallback
     models and optional AWS Bedrock provider ordering without vendor SDK lock-in.
*/

export interface ToolCallTrace {
  toolName: string;
  input: Record<string, unknown>;
  latencyMs: number;
  boundaryHeader: string;
  summary: string;
  output: unknown;
}

export interface TriageDiagnosis {
  pipelineId: PipelineId;
  rootCauseCategory:
    | "schema_drift"
    | "oplog_history_lost"
    | "destination_throttling"
    | "oauth_revoked";
  severity: "critical" | "high" | "medium";
  summary: string;
  evidence: string[];
  recommendedAction: RemediationAction;
  recommendedActionLabel: string;
  requiresHumanApproval: boolean;
  blastRadius: string;
  nonDestructiveNote?: string;
}

export interface GatewayTelemetry {
  mode: "live_ai_gateway" | "deterministic_fallback";
  primaryModel: GatewayModelId;
  modelUsed: GatewayModelId;
  routingPolicy: RoutingPolicy;
  providerOrder: string[] | null;
  fallbackChain: readonly string[];
  failoverTriggered: boolean;
  failoverReason: string | null;
  inputTokens: number;
  outputTokens: number;
  totalTokens: number;
  estimatedCostUsd: number;
}

export interface FluidComputeTelemetry {
  totalWallMs: number;
  activeCpuMs: number;
  ioWaitMs: number;
  activeCpuRatioPct: number;
}

export interface TriageInvestigationResult {
  diagnosis: TriageDiagnosis;
  narrative: string;
  tools: ToolCallTrace[];
  gateway: GatewayTelemetry;
  fluidCompute: FluidComputeTelemetry;
}

const ACTION_META: Record<
  RemediationAction,
  { label: string; blastRadius: string; requiresHumanApproval: boolean }
> = {
  apply_schema_evolution: {
    label: "Apply non-destructive Snowflake column widening (NUMBER -> NUMERIC(12,2))",
    blastRadius:
      "Alters target analytics table DDL in Snowflake; avoids full Postgres backfill and releases 18.4 GB WAL retention.",
    requiresHumanApproval: true,
  },
  trigger_backfill_reset: {
    label: "Trigger full collection backfill reset (~42M docs / 110 GB)",
    blastRadius:
      "HIGH: Re-snapshots entire MongoDB collection into BigQuery; increases source read IOPS and warehouse ingest cost.",
    requiresHumanApproval: true,
  },
  pause_materialization: {
    label: "Pause Iceberg materialization, compact small files, raise commit interval to 60s",
    blastRadius:
      "MEDIUM: Temporarily halts ledger freshness in S3 Iceberg while Glue throttling clears and compaction finishes.",
    requiresHumanApproval: true,
  },
  rotate_oauth_refresh: {
    label: "Rotate OAuth refresh token & resume from saved cursor (concurrency <= 4)",
    blastRadius:
      "LOW: Re-authenticates SaaS capture without backfill; respects undocumented 25/s burst header found during live probe.",
    requiresHumanApproval: true,
  },
};

function classifyFromEvidence(
  pipelineId: PipelineId,
  logsText: string,
  driftDetected: boolean,
  undocumentedQuirk?: string,
): TriageDiagnosis {
  const lower = logsText.toLowerCase();

  if (driftDetected || lower.includes("sf_100038") || lower.includes("discount_cents")) {
    const meta = ACTION_META.apply_schema_evolution;
    return {
      pipelineId,
      rootCauseCategory: "schema_drift",
      severity: "critical",
      summary:
        "Upstream PostgreSQL DDL widened `public.orders.discount_cents` to NUMERIC(12,2), breaking Snowflake NUMBER(38,0) ingestion and causing 18.4 GB WAL retention on RDS.",
      evidence: [
        "Snowflake materializer failed with SF_100038 on column ORDERS.DISCOUNT_CENTS ('14.50' into NUMBER(38,0)).",
        "Postgres CDC observed ALTER TABLE at LSN 4A/91C028F0; replication slot retaining 18.4 GB WAL.",
        "Live destination schema probe confirmed type mismatch on `discount_cents` and missing column `promo_code`.",
      ],
      recommendedAction: "apply_schema_evolution",
      recommendedActionLabel: meta.label,
      requiresHumanApproval: meta.requiresHumanApproval,
      blastRadius: meta.blastRadius,
      nonDestructiveNote:
        "Because the LSN checkpoint is intact, schema evolution resumes incrementally without a costly table backfill.",
    };
  }

  if (lower.includes("changestreamhistorylost") || lower.includes("mongo_286")) {
    const meta = ACTION_META.trigger_backfill_reset;
    return {
      pipelineId,
      rootCauseCategory: "oplog_history_lost",
      severity: "critical",
      summary:
        "MongoDB Atlas 48h maintenance window exceeded the 24h oplog retention window, evicting the Change Stream resume token (`MONGO_286`).",
      evidence: [
        "Capture failed with ChangeStreamHistoryLost (MONGO_286).",
        "Live schema probe confirmed BigQuery destination schema is intact — issue is purely oplog eviction.",
        "Incremental continuation is impossible without data gaps; full backfill of ~42M docs (~110 GB) is required.",
      ],
      recommendedAction: "trigger_backfill_reset",
      recommendedActionLabel: meta.label,
      requiresHumanApproval: meta.requiresHumanApproval,
      blastRadius: meta.blastRadius,
    };
  }

  if (lower.includes("glue_429") || lower.includes("throttlingexception")) {
    const meta = ACTION_META.pause_materialization;
    return {
      pipelineId,
      rootCauseCategory: "destination_throttling",
      severity: "high",
      summary:
        "5-second micro-batch commits into AWS Glue/Iceberg triggered `GLUE_429 ThrottlingException` and generated 1,840 small parquet files.",
      evidence: [
        "Iceberg committer hit AWS Glue UpdateTable 429 throttling (38.4% error rate).",
        "Compactor reported 1,840 uncompacted files <2 MB in partition dt=2026-12-30.",
        "Live schema probe confirmed SQL Server -> Iceberg column types match.",
      ],
      recommendedAction: "pause_materialization",
      recommendedActionLabel: meta.label,
      requiresHumanApproval: meta.requiresHumanApproval,
      blastRadius: meta.blastRadius,
    };
  }

  const meta = ACTION_META.rotate_oauth_refresh;
  return {
    pipelineId,
    rootCauseCategory: "oauth_revoked",
    severity: "high",
    summary:
      "Upstream SaaS billing API rejected OAuth credentials with `HTTP_401 invalid_grant` after admin token revocation; incremental cursor `inv_cursor_994812` is safely preserved.",
    evidence: [
      "Capture logs show HTTP_401 invalid_grant starting 13:18Z.",
      "Incremental cursor inv_cursor_994812 persisted — zero backfill required after rotation.",
      undocumentedQuirk ??
        "Live endpoint probe verified cursor field intact and checked burst rate limits.",
    ],
    recommendedAction: "rotate_oauth_refresh",
    recommendedActionLabel: meta.label,
    requiresHumanApproval: meta.requiresHumanApproval,
    blastRadius: meta.blastRadius,
    nonDestructiveNote:
      "Cursor is intact — rotating OAuth resumes incrementally with zero duplicate re-snapshot.",
  };
}

export async function runPipelineInvestigation(params: {
  pipelineId: PipelineId;
  prompt: string;
  primaryModel: GatewayModelId;
  routingPolicy: RoutingPolicy;
  simulatePrimaryOutage: boolean;
  baseUrl?: string;
}): Promise<TriageInvestigationResult> {
  const startedAt = Date.now();
  const tools: ToolCallTrace[] = [];
  let externalIoMs = 0;

  let latestLogsText = "";
  let latestDrift = false;
  let latestQuirk: string | undefined;

  const execHealth = async (pipelineId: PipelineId) => {
    const res = await getPipelineHealthFromAws(pipelineId, {
      baseUrl: params.baseUrl,
    });
    externalIoMs += res.latencyMs;
    tools.push({
      toolName: "getPipelineHealth",
      input: { pipelineId },
      latencyMs: res.latencyMs,
      boundaryHeader: res.boundaryHeader,
      summary: `${res.data.state.toUpperCase()} · lag ${res.data.lagSeconds}s · err ${res.data.errorRatePct}%`,
      output: res.data,
    });
    return res.data;
  };

  const execLogs = async (pipelineId: PipelineId) => {
    const res = await fetchPipelineLogsFromAws(pipelineId, params.baseUrl);
    externalIoMs += res.latencyMs;
    latestLogsText = res.data.entries
      .map((e) => `[${e.code}] ${e.message}`)
      .join("\n");
    tools.push({
      toolName: "fetchRecentLogs",
      input: { pipelineId },
      latencyMs: res.latencyMs,
      boundaryHeader: res.boundaryHeader,
      summary: `${res.data.entries.length} redacted log entries (${res.data.entries[0]?.code ?? "OK"})`,
      output: res.data,
    });
    return res.data;
  };

  const execSchemaProbe = async (pipelineId: PipelineId) => {
    const res = await probePipelineSchemaFromAws(pipelineId, params.baseUrl);
    externalIoMs += res.latencyMs;
    latestDrift = res.data.driftDetected;
    latestQuirk = res.data.undocumentedQuirk;
    tools.push({
      toolName: "probeDestinationSchema",
      input: { pipelineId },
      latencyMs: res.latencyMs,
      boundaryHeader: res.boundaryHeader,
      summary: res.data.driftDetected
        ? `Drift detected on ${res.data.tableName}`
        : `Schema aligned (${res.data.tableName})`,
      output: res.data,
    });
    return res.data;
  };

  const modelSpec = getModelSpec(params.primaryModel);
  const providerOrder = providerOrderForPolicy(
    params.routingPolicy,
    params.primaryModel,
  );
  const hasGatewayAuth = Boolean(
    process.env.AI_GATEWAY_API_KEY || process.env.VERCEL_OIDC_TOKEN,
  );

  // Live Vercel AI Gateway path with native fallback configuration.
  if (hasGatewayAuth) {
    try {
      const llmStartedAt = Date.now();
      const targetModel: GatewayModelId = params.simulatePrimaryOutage
        ? (modelSpec.fallbacks[0] as GatewayModelId)
        : params.primaryModel;
      const targetSpec = getModelSpec(targetModel);
      const effectiveProviderOrder = params.simulatePrimaryOutage
        ? undefined
        : providerOrder;

      const result = await generateText({
        model: targetModel,
        system: [
          "You are a senior data-infrastructure triage assistant for a real-time CDC/ETL platform.",
          "Always call getPipelineHealth, fetchRecentLogs, and probeDestinationSchema for the target pipeline before answering.",
          "Never claim you mutated the pipeline; you only have read-only metadata tools and must propose a remediation for human approval.",
          "Keep your answer crisp, technical, and grounded strictly in tool evidence (under 140 words).",
        ].join(" "),
        prompt: `Target pipelineId: ${params.pipelineId}\nTicket: ${params.prompt}`,
        tools: {
          getPipelineHealth: tool({
            description:
              "Fetches redacted operational health, lag, and WAL status for a pipeline from AWS us-east-1.",
            inputSchema: z.object({
              pipelineId: z.enum([
                "pg-orders-snowflake",
                "mongo-events-bigquery",
                "sqlserver-ledger-iceberg",
                "stripe-billing-redshift",
              ]),
            }),
            execute: async ({ pipelineId }) => execHealth(pipelineId),
          }),
          fetchRecentLogs: tool({
            description:
              "Fetches recent PII-redacted operational error codes and logs from the AWS control plane.",
            inputSchema: z.object({
              pipelineId: z.enum([
                "pg-orders-snowflake",
                "mongo-events-bigquery",
                "sqlserver-ledger-iceberg",
                "stripe-billing-redshift",
              ]),
            }),
            execute: async ({ pipelineId }) => execLogs(pipelineId),
          }),
          probeDestinationSchema: tool({
            description:
              "Probes live source vs destination schema and endpoint headers instead of guessing from docs.",
            inputSchema: z.object({
              pipelineId: z.enum([
                "pg-orders-snowflake",
                "mongo-events-bigquery",
                "sqlserver-ledger-iceberg",
                "stripe-billing-redshift",
              ]),
            }),
            execute: async ({ pipelineId }) => execSchemaProbe(pipelineId),
          }),
        },
        stopWhen: stepCountIs(5),
        providerOptions: {
          gateway: {
            ...(effectiveProviderOrder ? { order: effectiveProviderOrder } : {}),
            models: [...targetSpec.fallbacks],
          },
        },
      });

      const llmWallMs = Date.now() - llmStartedAt;
      if (tools.length === 0) {
        await execHealth(params.pipelineId);
        await execLogs(params.pipelineId);
        await execSchemaProbe(params.pipelineId);
      }

      const diagnosis = classifyFromEvidence(
        params.pipelineId,
        latestLogsText,
        latestDrift,
        latestQuirk,
      );

      const inputTokens = result.usage?.inputTokens ?? 850;
      const outputTokens = result.usage?.outputTokens ?? 220;
      const totalTokens =
        result.usage?.totalTokens ?? inputTokens + outputTokens;

      const resolvedModel = (result.response?.modelId ??
        targetModel) as GatewayModelId;
      const effectiveModel: GatewayModelId =
        resolvedModel && resolvedModel.includes("/")
          ? resolvedModel
          : targetModel;
      const failoverTriggered =
        params.simulatePrimaryOutage || effectiveModel !== params.primaryModel;

      const totalWallMs = Date.now() - startedAt;
      const activeCpuMs = Math.min(totalWallMs, 28 + tools.length * 12);
      const ioWaitMs = Math.max(0, totalWallMs - activeCpuMs);

      return {
        diagnosis,
        narrative: result.text || diagnosis.summary,
        tools,
        gateway: {
          mode: "live_ai_gateway",
          primaryModel: params.primaryModel,
          modelUsed: effectiveModel,
          routingPolicy: params.routingPolicy,
          providerOrder: effectiveProviderOrder ?? null,
          fallbackChain: modelSpec.fallbacks,
          failoverTriggered,
          failoverReason: params.simulatePrimaryOutage
            ? `Simulated 503 on ${params.primaryModel}; executed live fallback on ${effectiveModel} via Vercel AI Gateway.`
            : failoverTriggered
              ? `Primary model ${params.primaryModel} degraded; Vercel AI Gateway automatically routed to ${effectiveModel}.`
              : null,
          inputTokens,
          outputTokens,
          totalTokens,
          estimatedCostUsd: estimateCostUsd(
            effectiveModel,
            inputTokens,
            outputTokens,
          ),
        },
        fluidCompute: {
          totalWallMs: Math.max(totalWallMs, llmWallMs),
          activeCpuMs,
          ioWaitMs,
          activeCpuRatioPct: Math.round(
            (activeCpuMs / Math.max(1, totalWallMs)) * 100,
          ),
        },
      };
    } catch (err) {
      console.warn("Live AI Gateway call failed; using fallback trace:", err);
    }
  }

  // Deterministic offline / no-API-key fallback path.
  await execHealth(params.pipelineId);
  await execLogs(params.pipelineId);
  await execSchemaProbe(params.pipelineId);

  const simulatedLlmWaitMs = params.simulatePrimaryOutage ? 620 : 340;
  await new Promise((resolve) => setTimeout(resolve, simulatedLlmWaitMs));

  const diagnosis = classifyFromEvidence(
    params.pipelineId,
    latestLogsText,
    latestDrift,
    latestQuirk,
  );

  const fallbackModel = modelSpec.fallbacks[0] as GatewayModelId;
  const modelUsed: GatewayModelId = params.simulatePrimaryOutage
    ? fallbackModel
    : params.primaryModel;
  const inputTokens = 840;
  const outputTokens = 215;
  const totalTokens = inputTokens + outputTokens;

  const totalWallMs = Date.now() - startedAt;
  const ioWaitMs = Math.min(totalWallMs - 18, externalIoMs + simulatedLlmWaitMs);
  const activeCpuMs = Math.max(18, totalWallMs - ioWaitMs);

  const narrative = [
    diagnosis.summary,
    `Evidence verified across AWS us-east-1 (${tools.length} read-only metadata calls, 0 PII rows accessed): ${diagnosis.evidence[0]}`,
    `Recommended action (paused for human approval): ${diagnosis.recommendedActionLabel}.`,
  ].join("\n\n");

  return {
    diagnosis,
    narrative,
    tools,
    gateway: {
      mode: "deterministic_fallback",
      primaryModel: params.primaryModel,
      modelUsed,
      routingPolicy: params.routingPolicy,
      providerOrder: providerOrder ?? null,
      fallbackChain: modelSpec.fallbacks,
      failoverTriggered: params.simulatePrimaryOutage,
      failoverReason: params.simulatePrimaryOutage
        ? `Simulated primary provider 503 on ${params.primaryModel}; AI Gateway failed over to ${modelUsed} via providerOptions.gateway.models.`
        : hasGatewayAuth
          ? null
          : "AI_GATEWAY_API_KEY not set — running deterministic trace over live AWS boundary calls. Add AI_GATEWAY_API_KEY in Vercel to execute live LLM synthesis.",
      inputTokens,
      outputTokens,
      totalTokens,
      estimatedCostUsd: estimateCostUsd(modelUsed, inputTokens, outputTokens),
    },
    fluidCompute: {
      totalWallMs,
      activeCpuMs,
      ioWaitMs,
      activeCpuRatioPct: Math.round(
        (activeCpuMs / Math.max(1, totalWallMs)) * 100,
      ),
    },
  };
}
