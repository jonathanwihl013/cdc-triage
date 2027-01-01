import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

const ROOT = resolve(process.cwd());

test("Next.js config wraps export with withWorkflow() for durable directives", () => {
  const nextConfig = readFileSync(resolve(ROOT, "next.config.ts"), "utf8");
  assert.match(nextConfig, /from "workflow\/next"/);
  assert.match(nextConfig, /withWorkflow\(nextConfig\)/);
});

test("Durable triage workflow uses real Vercel Workflows primitives, human hook, and ICL feedback step", () => {
  const wfSrc = readFileSync(
    resolve(ROOT, "workflows/pipeline-triage.ts"),
    "utf8",
  );
  assert.ok(wfSrc.includes('"use workflow"'));
  assert.ok(wfSrc.includes('"use step"'));
  assert.match(wfSrc, /defineHook\(/);
  assert.match(wfSrc, /RetryableError/);
  assert.match(wfSrc, /getWritable</);
  assert.match(wfSrc, /await hook/);
  assert.match(wfSrc, /recordOperatorFeedbackStep/);
  assert.match(wfSrc, /feedback_recorded/);
  assert.match(wfSrc, /no_action_monitor/);
});

test("Triage API routes start runs, snapshot durable streams, and resume hooks safely", () => {
  const startSrc = readFileSync(
    resolve(ROOT, "app/api/triage/start/route.ts"),
    "utf8",
  );
  const pollSrc = readFileSync(
    resolve(ROOT, "app/api/triage/[runId]/route.ts"),
    "utf8",
  );
  const approveSrc = readFileSync(
    resolve(ROOT, "app/api/triage/[runId]/approve/route.ts"),
    "utf8",
  );

  assert.match(startSrc, /start\(pipelineTriageWorkflow/);
  assert.match(startSrc, /invalid_pipeline_id/);
  assert.match(pollSrc, /getRun</);
  assert.match(pollSrc, /getTailIndex\(\)/);
  assert.match(approveSrc, /resumeHook\(/);
  assert.match(approveSrc, /approvalDecisionSchema\.safeParse/);
});

test("AWS boundary client supports optional Vercel Deployment Protection bypass header", () => {
  const clientSrc = readFileSync(
    resolve(ROOT, "lib/aws-control-plane/client.ts"),
    "utf8",
  );
  assert.match(clientSrc, /x-vercel-protection-bypass/);
});
