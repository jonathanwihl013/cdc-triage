import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

const ROOT = resolve(process.cwd());
const TOKEN = "dev-scoped-control-plane-token";

async function loadControlPlaneModule() {
  const cacheRoot = resolve(ROOT, "node_modules/.cache");
  mkdirSync(cacheRoot, { recursive: true });
  const tempDir = mkdtempSync(join(cacheRoot, "cdc-triage-test-aws-"));
  const outfile = join(tempDir, "aws-route.mjs");

  await build({
    entryPoints: [resolve(ROOT, "app/api/external/aws-control-plane/route.ts")],
    bundle: true,
    platform: "node",
    format: "esm",
    outfile,
    alias: { "@": ROOT },
    external: ["next/server"],
    logLevel: "silent",
  });

  const mod = await import(pathToFileURL(outfile).href);
  return {
    POST: mod.POST,
    cleanup: () => rmSync(tempDir, { recursive: true, force: true }),
  };
}

function makeRequest(body, headers = {}) {
  return new Request("http://localhost:3000/api/external/aws-control-plane", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...headers,
    },
    body: JSON.stringify(body),
  });
}

test("AWS Control Plane runtime boundary invariants (401, 403, 503 retry, idempotency, 0 PII)", async (t) => {
  const { POST, cleanup } = await loadControlPlaneModule();
  t.after(cleanup);

  await t.test("rejects missing or invalid Bearer token with 401", async () => {
    const resMissing = await POST(makeRequest({ operation: "list_pipelines" }));
    assert.equal(resMissing.status, 401);
    assert.equal(resMissing.headers.get("x-pii-rows-exposed"), "0");
    assert.equal(resMissing.headers.get("cache-control"), "private, no-store");

    const resWrong = await POST(
      makeRequest(
        { operation: "list_pipelines" },
        { Authorization: "Bearer wrong-token" },
      ),
    );
    assert.equal(resWrong.status, 401);
  });

  await t.test(
    "rejects mutating remediation without approvedBy and approvalRunId with 403",
    async () => {
      const res = await POST(
        makeRequest(
          {
            operation: "execute_remediation",
            pipelineId: "pg-orders-snowflake",
            action: "apply_schema_evolution",
          },
          { Authorization: `Bearer ${TOKEN}` },
        ),
      );
      assert.equal(res.status, 403);
      const body = await res.json();
      assert.equal(body.error, "approval_audit_required");
      assert.equal(res.headers.get("x-pii-rows-exposed"), "0");
    },
  );

  await t.test(
    "deduplicates retried mutating remediations via Idempotency-Key",
    async () => {
      const key = "wf-test-idemp-001:pg-orders-snowflake:apply_schema_evolution";
      const payload = {
        operation: "execute_remediation",
        pipelineId: "pg-orders-snowflake",
        action: "apply_schema_evolution",
        approvedBy: "Unit Test Operator",
        approvalRunId: "wf-test-idemp-001",
      };
      const headers = {
        Authorization: `Bearer ${TOKEN}`,
        "Idempotency-Key": key,
      };

      const firstRes = await POST(makeRequest(payload, headers));
      assert.equal(firstRes.status, 200);
      const firstReceipt = await firstRes.json();
      assert.equal(firstReceipt.deduplicated, false);
      assert.equal(firstReceipt.newState, "healthy");

      const retryRes = await POST(makeRequest(payload, headers));
      assert.equal(retryRes.status, 200);
      const retryReceipt = await retryRes.json();
      assert.equal(retryReceipt.deduplicated, true);
      assert.equal(retryReceipt.receiptId, firstReceipt.receiptId);
    },
  );

  await t.test(
    "transient fault injection returns 503 on first attempt and 200 on retry",
    async () => {
      const payload = {
        operation: "get_health",
        pipelineId: "mongo-events-bigquery",
        injectTransientFault: true,
      };
      const headers = { Authorization: `Bearer ${TOKEN}` };

      const attempt1 = await POST(makeRequest(payload, headers));
      assert.equal(attempt1.status, 503);

      const attempt2 = await POST(makeRequest(payload, headers));
      assert.equal(attempt2.status, 200);
      const data = await attempt2.json();
      assert.equal(data.id, "mongo-events-bigquery");
      assert.equal(attempt2.headers.get("x-data-boundary"), "aws-us-east-1-metadata-only");
    },
  );
});
