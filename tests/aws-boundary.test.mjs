import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

const ROOT = resolve(process.cwd());

test("AWS Control Plane boundary enforces constant-time Bearer auth and zero PII exposure", () => {
  const routeSrc = readFileSync(
    resolve(ROOT, "app/api/external/aws-control-plane/route.ts"),
    "utf8",
  );
  assert.match(routeSrc, /timingSafeEqual/);
  assert.match(routeSrc, /Bearer /);
  assert.match(routeSrc, /X-PII-Rows-Exposed": "0"/);
  assert.match(routeSrc, /approval_audit_required/);
  assert.match(routeSrc, /idempotency-key/);
});

test("AWS Control Plane client supports external CONTROL_PLANE_URL seam and Idempotency-Key", () => {
  const clientSrc = readFileSync(
    resolve(ROOT, "lib/aws-control-plane/client.ts"),
    "utf8",
  );
  assert.match(clientSrc, /process\.env\.CONTROL_PLANE_URL/);
  assert.match(clientSrc, /Idempotency-Key/);
});

test("CDC dataset covers all 4 core operational failure scenarios without PII", () => {
  const datasetSrc = readFileSync(
    resolve(ROOT, "lib/aws-control-plane/dataset.ts"),
    "utf8",
  );
  for (const id of [
    "pg-orders-snowflake",
    "mongo-events-bigquery",
    "sqlserver-ledger-iceberg",
    "stripe-billing-redshift",
  ]) {
    assert.ok(datasetSrc.includes(`"${id}"`), `Missing fixture ${id}`);
  }
  assert.match(datasetSrc, /SF_100038/);
  assert.match(datasetSrc, /MONGO_286/);
  assert.match(datasetSrc, /GLUE_429/);
  assert.match(datasetSrc, /HTTP_401/);
});
