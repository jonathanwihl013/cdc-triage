import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, resolve } from "node:path";
import test from "node:test";

const ROOT = resolve(process.cwd());
const SECRET_VARS = [
  "AI_GATEWAY_API_KEY",
  "AWS_CONTROL_PLANE_TOKEN",
  "VERCEL_AUTOMATION_BYPASS_SECRET",
];

function walkTsFiles(dir, out = []) {
  for (const entry of readdirSync(dir)) {
    if (entry === "node_modules" || entry === ".next" || entry === ".git") {
      continue;
    }
    const full = join(dir, entry);
    const stat = statSync(full);
    if (stat.isDirectory()) {
      walkTsFiles(full, out);
    } else if (/\.(ts|tsx)$/.test(entry)) {
      out.push(full);
    }
  }
  return out;
}

test("Server secrets are never exposed via NEXT_PUBLIC_ or read in client components", () => {
  const files = walkTsFiles(ROOT);
  for (const file of files) {
    const src = readFileSync(file, "utf8");
    for (const secret of SECRET_VARS) {
      assert.ok(
        !src.includes(`NEXT_PUBLIC_${secret}`),
        `Secret ${secret} must never use NEXT_PUBLIC_ prefix (${file})`,
      );
      if (src.trimStart().startsWith('"use client"') || src.trimStart().startsWith("'use client'")) {
        assert.ok(
          !src.includes(`process.env.${secret}`),
          `Client component must never read process.env.${secret} (${file})`,
        );
      }
    }
  }
});

test(".env.example keeps secret keys blank", () => {
  const envExample = readFileSync(resolve(ROOT, ".env.example"), "utf8");
  assert.match(envExample, /^AI_GATEWAY_API_KEY=\s*$/m);
  assert.match(envExample, /^VERCEL_AUTOMATION_BYPASS_SECRET=\s*$/m);
});
