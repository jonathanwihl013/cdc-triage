import type { NextRequest } from "next/server";
import { resumeHook } from "workflow/api";
import { approvalDecisionSchema } from "@/workflows/pipeline-triage";

/*
  Resumes a durably suspended Vercel Workflow approval hook.

  This endpoint can execute seconds, hours, or days later—even after a fresh
  Vercel deployment—and the workflow resumes right after `await hook`.
*/

export async function POST(
  request: NextRequest,
  context: { params: Promise<{ runId: string }> },
) {
  const { runId } = await context.params;
  if (!runId) {
    return Response.json({ error: "run_id_required" }, { status: 400 });
  }

  let body: Record<string, unknown>;
  try {
    body = (await request.json()) as Record<string, unknown>;
  } catch {
    return Response.json({ error: "invalid_json" }, { status: 400 });
  }

  const approvalToken =
    typeof body.approvalToken === "string" ? body.approvalToken.trim() : "";
  if (!approvalToken) {
    return Response.json({ error: "approval_token_required" }, { status: 400 });
  }

  const parsed = approvalDecisionSchema.safeParse({
    approved: body.approved,
    approver: body.approver || "On-Call SE",
    note: body.note ?? "",
    ...(body.correctedRootCause !== undefined
      ? { correctedRootCause: body.correctedRootCause }
      : {}),
    ...(body.correctedAction !== undefined
      ? { correctedAction: body.correctedAction }
      : {}),
    ...(body.recordFeedback !== undefined
      ? { recordFeedback: body.recordFeedback }
      : {}),
  });
  if (!parsed.success) {
    return Response.json(
      { error: "invalid_decision_payload" },
      { status: 400 },
    );
  }

  try {
    await resumeHook(approvalToken, parsed.data);
    return Response.json(
      { ok: true, runId, resumed: true, decision: parsed.data },
      { headers: { "Cache-Control": "private, no-store" } },
    );
  } catch (err) {
    console.error(`Failed to resume hook ${approvalToken}:`, err);
    return Response.json(
      { error: "hook_resume_failed" },
      { status: 409 },
    );
  }
}
