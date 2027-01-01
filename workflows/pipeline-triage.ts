import {
  defineHook,
  getStepMetadata,
  getWorkflowMetadata,
  getWritable,
  RetryableError,
} from "workflow";
import { z } from "zod";
import {
  extractErrorCodesFromLogs,
  recordOperatorFeedbackExample,
  type IncidentExample,
} from "@/lib/ai/incident-examples";
import type { GatewayModelId, RoutingPolicy } from "@/lib/ai/models";
import {
  runPipelineInvestigation,
  type TriageInvestigationResult,
} from "@/lib/ai/triage-agent";
import {
  executeRemediationOnAws,
  getPipelineHealthFromAws,
} from "@/lib/aws-control-plane/client";
import type {
  PipelineHealthState,
  PipelineId,
  PipelineMetadata,
  RedactedLogEntry,
  RemediationAction,
  RemediationReceipt,
  SchemaProbeResult,
} from "@/lib/aws-control-plane/types";

/*
  Durable Pipeline Triage Workflow (Vercel Workflows)

  Why Vercel Workflows here?
  - Multi-step triage crosses two unreliable network boundaries (AWS Control Plane
    and LLM providers), injects dynamic ICL precedents, and pauses waiting for an
    on-call engineer to approve or reject a mutating remediation.
  - With `"use workflow"` + `"use step"` + `defineHook`:
      1. Each step is independently checkpointed and retried on transient failure
         (see `preflightBoundaryStep` with `RetryableError`).
      2. Execution suspends cleanly at `await hook` consuming ZERO active CPU
         while awaiting human approval (minutes, hours, or days).
      3. Closed-loop ICL feedback: every human approval or rejection with notes
         is persisted as a durable `operator_feedback` example via
         `recordOperatorFeedbackStep`, improving future triage immediately with
         zero model fine-tuning.
*/

export const approvalDecisionSchema = z.object({
  approved: z.boolean(),
  approver: z.string().min(1).max(80),
  note: z.string().max(300).default(""),
  correctedRootCause: z
    .enum([
      "schema_drift",
      "oplog_history_lost",
      "destination_throttling",
      "oauth_revoked",
      "healthy_no_action",
    ])
    .optional(),
  correctedAction: z
    .enum([
      "apply_schema_evolution",
      "trigger_backfill_reset",
      "pause_materialization",
      "rotate_oauth_refresh",
      "no_action_monitor",
    ])
    .optional(),
  recordFeedback: z.boolean().optional(),
});

export type ApprovalDecision = z.infer<typeof approvalDecisionSchema>;

export const approvalDecisionHook = defineHook({
  schema: approvalDecisionSchema,
});

export interface TriageWorkflowInput {
  pipelineId: PipelineId;
  prompt: string;
  primaryModel: GatewayModelId;
  routingPolicy: RoutingPolicy;
  simulatePrimaryOutage: boolean;
  injectTransientFault: boolean;
  approvalToken: string;
  baseUrl: string;
}

export type TriageWorkflowEvent =
  | {
      type: "step";
      step: string;
      status: "running" | "retrying" | "done" | "paused" | "rejected";
      detail: string;
      attempt?: number;
      at: string;
    }
  | {
      type: "investigation_complete";
      investigation: TriageInvestigationResult;
      approvalToken: string;
      at: string;
    }
  | {
      type: "feedback_recorded";
      example: IncidentExample;
      at: string;
    }
  | {
      type: "remediation_executed";
      receipt: RemediationReceipt;
      decision: ApprovalDecision;
      at: string;
    }
  | {
      type: "remediation_rejected";
      decision: ApprovalDecision;
      at: string;
    };

export interface TriageWorkflowOutput {
  runId: string;
  pipelineId: PipelineId;
  outcome: "executed" | "rejected" | "no_action";
  investigation: TriageInvestigationResult;
  decision: ApprovalDecision;
  receipt: RemediationReceipt | null;
  recordedFeedback: IncidentExample | null;
}

function shouldRecordFeedback(decision: ApprovalDecision): boolean {
  if (decision.recordFeedback === false) return false;
  if (decision.approver.trim().toLowerCase() === "eval-harness") return false;
  return true;
}

async function emitEventStep(event: TriageWorkflowEvent) {
  "use step";
  const writer = getWritable<TriageWorkflowEvent>().getWriter();
  try {
    await writer.write(event);
  } finally {
    writer.releaseLock();
  }
}

async function preflightBoundaryStep(params: {
  pipelineId: PipelineId;
  baseUrl: string;
  injectTransientFault: boolean;
}) {
  "use step";
  const { attempt } = getStepMetadata();
  try {
    const res = await getPipelineHealthFromAws(params.pipelineId, {
      baseUrl: params.baseUrl,
      // Only inject fault on attempt 1 so reviewers see automatic durable retry succeed on attempt 2.
      injectTransientFault: params.injectTransientFault && attempt === 1,
    });
    return {
      attempt,
      latencyMs: res.latencyMs,
      boundaryHeader: res.boundaryHeader,
      state: res.data.state,
      lagSeconds: res.data.lagSeconds,
    };
  } catch (err) {
    const writer = getWritable<TriageWorkflowEvent>().getWriter();
    try {
      await writer.write({
        type: "step",
        step: "preflight_aws_boundary",
        status: "retrying",
        attempt,
        detail: `Attempt #${attempt} hit transient AWS 503; Vercel Workflows scheduling automatic step retry in 1s.`,
        at: new Date().toISOString(),
      });
    } finally {
      writer.releaseLock();
    }
    throw new RetryableError(
      err instanceof Error ? err.message : "Transient AWS control plane failure",
      { retryAfter: "1s" },
    );
  }
}

async function investigatePipelineStep(input: TriageWorkflowInput) {
  "use step";
  return runPipelineInvestigation({
    pipelineId: input.pipelineId,
    prompt: input.prompt,
    primaryModel: input.primaryModel,
    routingPolicy: input.routingPolicy,
    simulatePrimaryOutage: input.simulatePrimaryOutage,
    baseUrl: input.baseUrl,
  });
}

async function executeRemediationStep(params: {
  pipelineId: PipelineId;
  action: RemediationAction;
  approvedBy: string;
  approvalRunId: string;
  baseUrl: string;
}) {
  "use step";
  const res = await executeRemediationOnAws(params);
  return res.data;
}

async function recordOperatorFeedbackStep(params: {
  runId: string;
  pipelineId: PipelineId;
  ticketPrompt: string;
  investigation: TriageInvestigationResult;
  decision: ApprovalDecision;
}): Promise<IncidentExample> {
  "use step";
  const healthTrace = params.investigation.tools.find(
    (t) => t.toolName === "getPipelineHealth",
  );
  const logsTrace = params.investigation.tools.find(
    (t) => t.toolName === "fetchRecentLogs",
  );
  const schemaTrace = params.investigation.tools.find(
    (t) => t.toolName === "probeDestinationSchema",
  );

  const health = healthTrace?.output as Partial<PipelineMetadata> | undefined;
  const logsPayload = logsTrace?.output as
    | { entries?: RedactedLogEntry[] }
    | undefined;
  const schema = schemaTrace?.output as Partial<SchemaProbeResult> | undefined;

  const logsText = (logsPayload?.entries ?? [])
    .map((e) => `[${e.code}] ${e.message}`)
    .join("\n");
  const errorCodes = extractErrorCodesFromLogs(logsText);
  const pipelineState: PipelineHealthState = health?.state ?? "stalled";

  return recordOperatorFeedbackExample({
    runId: params.runId,
    pipelineId: params.pipelineId,
    sourceType: health?.sourceType,
    destinationType: health?.destinationType,
    ticketPrompt: params.ticketPrompt,
    logsText,
    errorCodes,
    driftDetected: Boolean(schema?.driftDetected),
    pipelineState,
    proposedRootCause: params.investigation.diagnosis.rootCauseCategory,
    proposedSeverity: params.investigation.diagnosis.severity,
    proposedAction: params.investigation.diagnosis.recommendedAction,
    approved: params.decision.approved,
    approver: params.decision.approver,
    note: params.decision.note,
    correctedRootCause: params.decision.correctedRootCause,
    correctedAction: params.decision.correctedAction,
  });
}

export async function pipelineTriageWorkflow(
  input: TriageWorkflowInput,
): Promise<TriageWorkflowOutput> {
  "use workflow";
  const { workflowRunId } = getWorkflowMetadata();

  await emitEventStep({
    type: "step",
    step: "preflight_aws_boundary",
    status: "running",
    detail: `Verifying scoped read-only AWS boundary for ${input.pipelineId} (us-east-1)...`,
    at: new Date().toISOString(),
  });

  const preflight = await preflightBoundaryStep({
    pipelineId: input.pipelineId,
    baseUrl: input.baseUrl,
    injectTransientFault: input.injectTransientFault,
  });

  await emitEventStep({
    type: "step",
    step: "preflight_aws_boundary",
    status: "done",
    attempt: preflight.attempt,
    detail: `Boundary verified on attempt #${preflight.attempt} (${preflight.latencyMs}ms · ${preflight.boundaryHeader} · state=${preflight.state}).`,
    at: new Date().toISOString(),
  });

  await emitEventStep({
    type: "step",
    step: "ai_triage_investigation",
    status: "running",
    detail: `Gathering AWS metadata, retrieving top ICL precedents, and running Vercel AI Gateway (${input.primaryModel})...`,
    at: new Date().toISOString(),
  });

  const investigation = await investigatePipelineStep(input);

  await emitEventStep({
    type: "investigation_complete",
    investigation,
    approvalToken: input.approvalToken,
    at: new Date().toISOString(),
  });

  await emitEventStep({
    type: "step",
    step: "await_human_approval",
    status: "paused",
    detail: `Workflow suspended durably on hook (${input.approvalToken}). Zero active CPU consumed until operator approves or rejects "${investigation.diagnosis.recommendedAction}".`,
    at: new Date().toISOString(),
  });

  // Durable human-in-the-loop pause: survives cold starts, crashes, and redeploys.
  const hook = approvalDecisionHook.create({ token: input.approvalToken });
  const decision = await hook;

  if (!decision.approved) {
    await emitEventStep({
      type: "step",
      step: "await_human_approval",
      status: "rejected",
      detail: `Rejected by ${decision.approver}${decision.note ? `: ${decision.note}` : "."} Zero mutating AWS calls executed.`,
      at: new Date().toISOString(),
    });

    let recordedFeedback: IncidentExample | null = null;
    if (shouldRecordFeedback(decision)) {
      recordedFeedback = await recordOperatorFeedbackStep({
        runId: workflowRunId,
        pipelineId: input.pipelineId,
        ticketPrompt: input.prompt,
        investigation,
        decision,
      });

      await emitEventStep({
        type: "feedback_recorded",
        example: recordedFeedback,
        at: new Date().toISOString(),
      });

      await emitEventStep({
        type: "step",
        step: "record_icl_feedback",
        status: "done",
        detail: `Saved rejection precedent ${recordedFeedback.id} into ICL incident bank (avoiding ${investigation.diagnosis.recommendedAction} on matching evidence; immediately active without fine-tuning).`,
        at: new Date().toISOString(),
      });
    }

    await emitEventStep({
      type: "remediation_rejected",
      decision,
      at: new Date().toISOString(),
    });

    return {
      runId: workflowRunId,
      pipelineId: input.pipelineId,
      outcome: "rejected",
      investigation,
      decision,
      receipt: null,
      recordedFeedback,
    };
  }

  await emitEventStep({
    type: "step",
    step: "await_human_approval",
    status: "done",
    detail: `Approved by ${decision.approver}${decision.note ? ` ("${decision.note}")` : ""}. Resuming workflow.`,
    at: new Date().toISOString(),
  });

  let receipt: RemediationReceipt | null = null;
  const recommendedAction = investigation.diagnosis.recommendedAction;

  if (recommendedAction === "no_action_monitor") {
    await emitEventStep({
      type: "step",
      step: "execute_aws_remediation",
      status: "done",
      detail:
        "Pipeline verified healthy (no_action_monitor) — closed cleanly with zero mutating AWS calls.",
      at: new Date().toISOString(),
    });
  } else {
    await emitEventStep({
      type: "step",
      step: "execute_aws_remediation",
      status: "running",
      detail: `Calling AWS Control Plane with audit trail & Idempotency-Key (approvedBy=${decision.approver}, run=${workflowRunId})...`,
      at: new Date().toISOString(),
    });

    receipt = await executeRemediationStep({
      pipelineId: input.pipelineId,
      action: recommendedAction,
      approvedBy: decision.approver,
      approvalRunId: workflowRunId,
      baseUrl: input.baseUrl,
    });

    await emitEventStep({
      type: "step",
      step: "execute_aws_remediation",
      status: "done",
      detail: `AWS receipt ${receipt.receiptId}: ${receipt.action} completed; pipeline state -> ${receipt.newState}.`,
      at: new Date().toISOString(),
    });

    await emitEventStep({
      type: "remediation_executed",
      receipt,
      decision,
      at: new Date().toISOString(),
    });
  }

  let recordedFeedback: IncidentExample | null = null;
  if (shouldRecordFeedback(decision)) {
    recordedFeedback = await recordOperatorFeedbackStep({
      runId: workflowRunId,
      pipelineId: input.pipelineId,
      ticketPrompt: input.prompt,
      investigation,
      decision,
    });

    await emitEventStep({
      type: "feedback_recorded",
      example: recordedFeedback,
      at: new Date().toISOString(),
    });

    await emitEventStep({
      type: "step",
      step: "record_icl_feedback",
      status: "done",
      detail: `Saved verified precedent ${recordedFeedback.id} into ICL incident bank (immediately active for future triage without fine-tuning).`,
      at: new Date().toISOString(),
    });
  }

  return {
    runId: workflowRunId,
    pipelineId: input.pipelineId,
    outcome: receipt ? "executed" : "no_action",
    investigation,
    decision,
    receipt,
    recordedFeedback,
  };
}
