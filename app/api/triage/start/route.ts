import { randomBytes } from "node:crypto";
import type { NextRequest } from "next/server";
import { start } from "workflow/api";
import {
  isGatewayModelId,
  type GatewayModelId,
  type RoutingPolicy,
} from "@/lib/ai/models";
import { PIPELINE_FIXTURES } from "@/lib/aws-control-plane/dataset";
import type { PipelineId } from "@/lib/aws-control-plane/types";
import {
  pipelineTriageWorkflow,
  type TriageWorkflowInput,
} from "@/workflows/pipeline-triage";

export async function POST(request: NextRequest) {
  let body: Record<string, unknown>;
  try {
    body = (await request.json()) as Record<string, unknown>;
  } catch {
    return Response.json({ error: "invalid_json" }, { status: 400 });
  }

  const pipelineId = body.pipelineId;
  if (typeof pipelineId !== "string" || !(pipelineId in PIPELINE_FIXTURES)) {
    return Response.json({ error: "invalid_pipeline_id" }, { status: 400 });
  }

  const prompt =
    typeof body.prompt === "string" && body.prompt.trim().length > 0
      ? body.prompt.trim().slice(0, 600)
      : PIPELINE_FIXTURES[pipelineId as PipelineId].samplePrompt;

  const primaryModel: GatewayModelId = isGatewayModelId(body.primaryModel)
    ? body.primaryModel
    : "anthropic/claude-sonnet-4";

  const routingPolicy: RoutingPolicy =
    body.routingPolicy === "aws_bedrock_first" ? "aws_bedrock_first" : "default";

  const approvalToken = `triage-${randomBytes(6).toString("hex")}`;

  const input: TriageWorkflowInput = {
    pipelineId: pipelineId as PipelineId,
    prompt,
    primaryModel,
    routingPolicy,
    simulatePrimaryOutage: Boolean(body.simulatePrimaryOutage),
    injectTransientFault: Boolean(body.injectTransientFault),
    approvalToken,
    baseUrl: request.nextUrl.origin,
  };

  try {
    const run = await start(pipelineTriageWorkflow, [input]);
    return Response.json(
      {
        runId: run.runId,
        approvalToken,
        pipelineId,
      },
      { status: 201, headers: { "Cache-Control": "private, no-store" } },
    );
  } catch (err) {
    console.error("Failed to start triage workflow:", err);
    return Response.json(
      { error: "workflow_start_failed" },
      { status: 500 },
    );
  }
}
