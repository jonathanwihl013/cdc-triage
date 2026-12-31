import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

const ROOT = resolve(process.cwd());

async function loadModelsModule() {
  const cacheRoot = resolve(ROOT, "node_modules/.cache");
  mkdirSync(cacheRoot, { recursive: true });
  const tempDir = mkdtempSync(join(cacheRoot, "cdc-triage-test-models-"));
  const outfile = join(tempDir, "models.mjs");

  await build({
    entryPoints: [resolve(ROOT, "lib/ai/models.ts")],
    bundle: true,
    platform: "node",
    format: "esm",
    outfile,
    alias: { "@": ROOT },
    logLevel: "silent",
  });

  const mod = await import(pathToFileURL(outfile).href);
  return {
    mod,
    cleanup: () => rmSync(tempDir, { recursive: true, force: true }),
  };
}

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
  assert.match(agentSrc, /providerOptions:/);
  assert.match(agentSrc, /gateway:/);
});

test("AI Gateway model routing, validation, and FinOps cost math behave accurately", async (t) => {
  const { mod, cleanup } = await loadModelsModule();
  t.after(cleanup);

  assert.equal(mod.isGatewayModelId("anthropic/claude-sonnet-4"), true);
  assert.equal(mod.isGatewayModelId("openai/gpt-4.1-mini"), true);
  assert.equal(mod.isGatewayModelId("google/gemini-2.5-flash"), true);
  assert.equal(mod.isGatewayModelId("unknown/rogue-model"), false);

  assert.deepEqual(
    mod.providerOrderForPolicy("aws_bedrock_first", "anthropic/claude-sonnet-4"),
    ["bedrock", "anthropic"],
  );
  assert.equal(
    mod.providerOrderForPolicy("aws_bedrock_first", "openai/gpt-4.1-mini"),
    undefined,
  );
  assert.equal(
    mod.providerOrderForPolicy("default", "anthropic/claude-sonnet-4"),
    undefined,
  );

  // 1000 input ($0.0004) + 500 output ($0.0008) on gpt-4.1-mini = $0.0012
  assert.equal(mod.estimateCostUsd("openai/gpt-4.1-mini", 1000, 500), 0.0012);
  // Frontier model is strictly more expensive than fast model for identical tokens
  assert.ok(
    mod.estimateCostUsd("anthropic/claude-sonnet-4", 1000, 500) >
      mod.estimateCostUsd("google/gemini-2.5-flash", 1000, 500),
  );
});
