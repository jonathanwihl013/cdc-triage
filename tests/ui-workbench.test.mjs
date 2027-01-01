import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

const ROOT = resolve(process.cwd());

test("PipelineTriageWorkbench wires workflow APIs, monotonic polling, and approval controls", () => {
  const uiSrc = readFileSync(
    resolve(ROOT, "components/PipelineTriageWorkbench.tsx"),
    "utf8",
  );
  assert.match(uiSrc, /\/api\/pipelines/);
  assert.match(uiSrc, /\/api\/triage\/start/);
  assert.match(uiSrc, /\/approve/);
  assert.match(uiSrc, /data\.events\.length >= prev\.events\.length/);
  assert.match(uiSrc, /Approve &amp; Execute on AWS/);
  assert.match(uiSrc, /Fluid Compute Efficiency/);
});
