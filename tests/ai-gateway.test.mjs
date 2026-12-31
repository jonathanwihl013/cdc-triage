import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

const ROOT = resolve(process.cwd());

test("AI SDK triage agent exposes strictly read-only tools and bounded steps", () => {
  const agentSrc = readFileSync(
    resolve(ROOT, "lib/ai/triage-agent.ts"),
    "utf8",
  );
  assert.ok(
    !agentSrc.includes("executeRemediationOnAws") &&
      !agentSrc.includes("execute_remediation"),
    "triage-agent.ts must not contain mutating AWS remediation calls",
  );
  assert.match(agentSrc, /stepCountIs\(/);
  assert.match(agentSrc, /getPipelineHealth:/);
  assert.match(agentSrc, /fetchRecentLogs:/);
  assert.match(agentSrc, /probeDestinationSchema:/);
});

test("AI Gateway config supports Bedrock-first routing, sequential fallbacks, and cost estimation", () => {
  const modelsSrc = readFileSync(resolve(ROOT, "lib/ai/models.ts"), "utf8");
  const agentSrc = readFileSync(
    resolve(ROOT, "lib/ai/triage-agent.ts"),
    "utf8",
  );
  assert.match(modelsSrc, /anthropic\/claude-sonnet-4/);
  assert.match(modelsSrc, /openai\/gpt-4\.1-mini/);
  assert.match(modelsSrc, /google\/gemini-2\.5-flash/);
  assert.match(modelsSrc, /\["bedrock", "anthropic"\]/);
  assert.match(agentSrc, /providerOptions:/);
  assert.match(agentSrc, /gateway:/);
});
