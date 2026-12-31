import type { NextRequest } from "next/server";
import { getRun } from "workflow/api";
import type {
  TriageWorkflowEvent,
  TriageWorkflowOutput,
} from "@/workflows/pipeline-triage";

/*
  Non-blocking snapshot endpoint for a durable Vercel Workflow run.

  Uses `run.getReadable<TriageWorkflowEvent>()` + `getTailIndex()` with a
  generous per-chunk timeout (2000ms, 5s overall deadline) so transient read
  latency never truncates already-committed workflow events.
*/

async function readEmittedEvents(
  stream: ReturnType<ReturnType<typeof getRun>["getReadable"]>,
): Promise<TriageWorkflowEvent[]> {
  const tailIndex = await stream.getTailIndex();
  if (tailIndex < 0) return [];

  const reader = stream.getReader();
  const events: TriageWorkflowEvent[] = [];
  const deadline = Date.now() + 5000;

  try {
    for (let i = 0; i <= tailIndex; i++) {
      const remainingMs = Math.max(250, deadline - Date.now());
      const result = await Promise.race([
        reader.read(),
        new Promise<{ done: true; value: undefined }>((resolve) =>
          setTimeout(
            () => resolve({ done: true, value: undefined }),
            Math.min(2000, remainingMs),
          ),
        ),
      ]);
      if (result.done || result.value === undefined) break;
      events.push(result.value as TriageWorkflowEvent);
      if (Date.now() >= deadline) break;
    }
  } finally {
    await reader.cancel().catch(() => {});
  }

  return events;
}

export async function GET(
  _request: NextRequest,
  context: { params: Promise<{ runId: string }> },
) {
  const { runId } = await context.params;
  if (!runId) {
    return Response.json({ error: "run_id_required" }, { status: 400 });
  }

  try {
    const run = getRun<TriageWorkflowOutput>(runId);
    const exists = await run.exists;
    if (!exists) {
      return Response.json({ error: "run_not_found" }, { status: 404 });
    }

    const [status, events] = await Promise.all([
      run.status,
      readEmittedEvents(run.getReadable<TriageWorkflowEvent>()),
    ]);

    let result: TriageWorkflowOutput | null = null;
    if (status === "completed") {
      result = await run.returnValue;
    }

    return Response.json(
      { runId, status, events, result },
      { headers: { "Cache-Control": "private, no-store" } },
    );
  } catch (err) {
    console.error(`Failed to read workflow run ${runId}:`, err);
    return Response.json({ error: "workflow_read_failed" }, { status: 500 });
  }
}
