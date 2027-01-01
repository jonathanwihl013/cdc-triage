# CDC Pipeline Triage Console: Augmenting an AWS Real-Time Data Platform with Vercel AI Cloud

**Author:** Jonathan Wihl  
**Vercel Role:** **Augment + Connect**  
**Repository:** https://github.com/jonathanwihl013/cdc-triage *(full iterative PR & commit history preserved)*  
**Live Demo URL:** https://cdc-triage.vercel.app

---

## 1. Problem Statement

**Customer Scenario:** An enterprise real-time data integration platform operating high-volume Change Data Capture (CDC) and ETL streaming pipelines (`PostgreSQL`, `SQL Server`, `MongoDB`, and SaaS REST APIs into `Snowflake`, `BigQuery`, `Apache Iceberg`, and `Redshift`) on **AWS (`EKS` + `RDS` + `Kafka/S3`)**.

**Technical Friction:**
When a production pipeline stalls—due to upstream DDL widening breaking Snowflake types while RDS WAL retention climbs, MongoDB Atlas maintenance evicting an oplog resume token, tight Iceberg micro-batches triggering AWS Glue `429` throttling, or revoked SaaS OAuth tokens—engineering and support hit four compounding bottlenecks:

1. **6-hour median ticket resolution (MTTR):** On-call engineers manually correlate pipeline health, redacted connector logs, and live destination schemas across disconnected AWS consoles and customer tickets.
2. **No safe customer self-service:** Tenants cannot inspect or self-diagnose stalled pipelines without risking credential exposure or cross-tenant telemetry leakage.
3. **Fragile DIY AI prototype (`AWS Lambda` + `Bedrock`):** An internal triage prototype built directly on Lambda + Bedrock times out on multi-step tool loops, loses state across retries and deployments, has **no backup model provider** when Bedrock throttles, and bills full wall-clock serverless duration while sitting >85% idle waiting on LLM and external log queries.
4. **Opaque FinOps & unsafe mutation paths:** Finance cannot attribute LLM spend per ticket or customer tier, prompt/connector changes drift without automated regression checks, and leadership refuses to let autonomous agents run destructive remediations (such as a 110 GB table backfill reset) without a durable human approval gate and idempotent execution.

**Business Consequence:** Support headcount scales linearly with pipeline volume, enterprise SLA credits are at risk during RDS WAL/disk emergencies, and AI unit economics remain opaque and difficult to govern.

---

## 2. Current-State & Target-State Architecture

### Current State (All-AWS DIY)
```mermaid
flowchart LR
  User["On-Call SE / Customer"] --> Lambda["AWS Lambda Triage Bot\n(Wall-clock billed · Timeouts · Custom retries)"]
  Lambda --> Bedrock["AWS Bedrock\n(Single provider · No failover · Blind spend)"]
  Lambda --> CP["AWS Pipeline Control Plane\n(EKS + RDS + Kafka/S3 · us-east-1)"]
```

### Target State (Vercel Augments & Connects to AWS)
```mermaid
flowchart LR
  User["On-Call SE / Customer"] --> App["CDC Pipeline Triage Console\n(Next.js 16 on Vercel)"]

  subgraph Vercel["Vercel AI Cloud (Augment + Connect)"]
    App --> WF["Vercel Workflows\n('use workflow' · 'use step' · defineHook)\nDurable retries · Zero-CPU approval pause · ICL feedback step"]
    WF --> FC["Fluid Compute\n(Active CPU billing · Warm concurrency)"]
    FC --> SDK["Vercel AI SDK\n(Read-only tools · Output.object · Frozen prompt-cache prefix)"]
    SDK --> GW["Vercel AI Gateway\n(Unified API · Bedrock-first order · Failover · FinOps)"]
  end

  GW -->|"Primary (AWS EDP Commit)"| Bedrock["AWS Bedrock"]
  GW -->|"Auto Failover"| AltLLM["Anthropic / OpenAI / Gemini"]

  FC -->|"Prod: Vercel Secure Compute\n(AWS VPC Peering + Static IPs)\nScoped Bearer · Idempotency-Key · 0 PII Rows"| AWS_CP

  subgraph AWS["Stays on AWS (us-east-1 VPC)"]
    AWS_CP["Pipeline Control Plane API\n(Metadata-only reads · Audit-gated idempotent mutations)"]
    AWS_CP --> EKS["EKS CDC/ETL Workers"]
    AWS_CP --> State["RDS / Kafka / S3 Checkpoints"]
    AWS_CP --> Vault["Secrets Manager & Warehouse Creds"]
  end
```

### Explicit Boundary: What Stays Outside Vercel (and Why)

| System | Stays On | Why It Remains Outside Vercel |
| :--- | :--- | :--- |
| **CDC/ETL Data Plane (`EKS` Workers)** | AWS (`us-east-1`) | Stateful high-throughput streaming capture, intra-VPC bandwidth to RDS/Kafka/S3, and existing Kubernetes operations. |
| **Raw Customer Row Payloads & PII** | AWS (`us-east-1`) | Strict SOC 2 and data-residency boundaries. Only redacted error codes, lag metrics, and schema definitions cross the boundary (`X-PII-Rows-Exposed: 0`). |
| **Customer Warehouse Credentials** | AWS Secrets Manager | Blast-radius containment: Vercel never holds Snowflake, BigQuery, Redshift, or RDS database passwords. |
| **AWS Bedrock (Primary LLM Provider)** | AWS (behind AI Gateway) | Preserves the customer's existing AWS EDP spend commitment while adding multi-provider failover and FinOps visibility via AI Gateway. |
| **Control Plane Mutation Enforcement** | AWS API Gateway / Internal ALB | Defense in depth: even if an upstream bug occurs, the AWS API itself enforces constant-time Bearer auth (`401`), blocks mutating calls without `approvedBy` + `approvalRunId` (`403`), and deduplicates workflow step retries via `Idempotency-Key`. |

**How the boundary is crossed in production:** **Vercel Secure Compute** establishes private AWS VPC peering with dedicated static egress IPs into the customer's `us-east-1` VPC, paired with short-lived scoped tokens. In this demo, `lib/aws-control-plane/client.ts` targets `CONTROL_PLANE_URL` (defaulting to an isolated Bearer-authenticated route `/api/external/aws-control-plane`), so pointing at a real AWS internal ALB or API Gateway requires one environment variable and zero application code changes.

---

## 3. Vercel Primitive Choices, Rationale & Trade-Offs

We intentionally chose **four focused Vercel primitives**—each solving a concrete bottleneck from Section 1:

| Primitive | Role in `cdc-triage` | Trade-Offs Accepted |
| :--- | :--- | :--- |
| **Vercel AI SDK** (`generateText`, `Output.object`, `tool`, `stepCountIs`, `toolOrder`) | Standardizes read-only diagnostic tools (`getPipelineHealth`, `fetchRecentLogs`, `probeDestinationSchema`), enforces schema-validated structured LLM diagnoses via `Output.object()` without hardcoded overwrites, bounds loops (`stepCountIs(5)`), and freezes `STATIC_SYSTEM_PROMPT` + `TOOL_ORDER` for provider prompt caching. | Requires strict Zod schema discipline and keeping mutating control-plane functions completely outside the LLM tool registry so prompt injection cannot trigger writes. |
| **Vercel AI Gateway** (`providerOptions.gateway`) | Unified multi-model API supporting AWS Bedrock-first provider ordering (`order: ["bedrock", "anthropic"]`), sequential fallback chains (`models: [...]`), prompt-cache token reporting, and per-run cost attribution—eliminating vendor-specific SDKs. | Adds a thin proxy hop (negligible vs. LLM TTFT) and requires aligning enterprise zero-data-retention agreements across fallback providers. |
| **Vercel Workflows** (`"use workflow"`, `"use step"`, `RetryableError`, `defineHook`, `resumeHook`, `getWritable`) | Checkpoints each triage stage, automatically retries transient AWS `503` failures without redoing prior steps, **suspends durably at `await hook`** waiting for human approval at **zero active compute**, and runs `recordOperatorFeedbackStep` to capture operator corrections into ICL memory. | Requires build-time workflow compilation (`withWorkflow`), serializable step boundaries, and idempotent side effects across the AWS boundary (solved here with `Idempotency-Key` deduplication). |
| **Fluid Compute** | Charges **active CPU** instead of wall-clock execution and shares warm instances across concurrent I/O waits (parallel AWS metadata probes + LLM calls)—directly removing Lambda's idle-wait billing penalty. | Optimized for I/O-bound Node.js orchestration; CPU-intensive data serialization and streaming capture remain on AWS EKS. |

### Architectural Craft: Dynamic Few-Shot ICL & Prompt Caching (vs. Fine-Tuning)
Connector error codes, warehouse DDL quirks, and undocumented SaaS rate-limit headers change weekly—making model fine-tuning slow, expensive, and hard to audit. Instead, `cdc-triage` pairs **Dynamic Few-Shot In-Context Learning** (`lib/ai/incident-examples.ts`) with a **prompt-cache-safe structure**:
1. **Frozen Static Prefix:** `STATIC_SYSTEM_PROMPT` (security boundaries, diagnostic rubric, output contract) is 100% byte-identical across every ticket and sent via `instructions` with `anthropic: { cacheControl: { type: "ephemeral" } }` and `bedrock: { cachePoint: { type: "default" } }` plus stable `toolOrder`.
2. **Dynamic Tail:** Parallel read-only AWS metadata probes (`Promise.all`) ground top-3 precedent retrieval across 9 curated incidents (covering `misleading_ticket`, `healthy_pipeline`, and `prompt_injection` edge cases) plus live `operator_feedback` entries, injected *after* the static prefix alongside `<live_tool_evidence>` and `<untrusted_ticket>`.
3. **Closed-Loop Learning:** When an engineer approves or rejects a proposal (optionally specifying `correctedRootCause` / `correctedAction`), `recordOperatorFeedbackStep` persists the correction with a `REJECTED ACTION WARNING` so it ranks `#1` on the very next matching incident—with zero fine-tuning.

---

## 4. Working Demo

- **Public Demo URL:** https://cdc-triage.vercel.app
- **Public Repository:** https://github.com/jonathanwihl013/cdc-triage
- **Auth:** No login required; all 4 canned CDC/ETL incidents load directly from the isolated AWS Control Plane boundary.
- **Verified Live Telemetry (`https://cdc-triage.vercel.app` · `mode: "live_ai_gateway"`):**
  - **59/59** automated eval assertions passing across Tiers 1–4 (live `401`/`403` boundary enforcement, `4/4` durable workflows with real `Output.object()` structured diagnosis, `3/3` read-only AWS tool calls, `2–3` ICL precedents per run, durable hook suspension, and live AI Gateway failover from `anthropic/claude-sonnet-4` to `openai/gpt-4.1-mini` on simulated `503`).
  - **Fluid Compute efficiency (`pg-orders-snowflake` on `anthropic/claude-sonnet-4` via `bedrock -> anthropic`):** **`66ms` active CPU out of `7,505ms` wall-clock (`1%` active CPU)**—eliminating `99%` of idle LLM/AWS wait billing.
  - **Per-run cost visibility:** **$0.032973 / ticket** on frontier `anthropic/claude-sonnet-4` (`2,856` input / `1,627` output tokens), with one-click switching to lower-cost tiers (`openai/gpt-4.1-mini` / `google/gemini-2.5-flash`) via AI Gateway for `< $0.002 / ticket`.

### 90-Second Guided Walkthrough
1. **Inspect the AWS Boundary:** Select any of the 4 canned CDC incidents on the left (e.g., `pg-orders-snowflake`, where upstream Postgres DDL widened `discount_cents`, stalling Snowflake and retaining `18.4 GB` of RDS WAL).
2. **Test Resilience Controls:** Toggle **"Simulate primary LLM 503 failover"** and/or **"Inject transient AWS 503 (tests step retry)"**, select **AWS Bedrock First**, and click **Start Durable Triage**.
3. **Observe Durable Steps, ICL & FinOps:** Watch `preflight_aws_boundary` auto-retry on attempt `#2`, inspect the 3 read-only AWS tool calls (`0 PII rows`), expand the retrieved ICL historical precedents and prompt-cache prefix stats, check per-run AI Gateway cost and Fluid Compute active-CPU ratio, and verify the workflow **suspends cleanly at `await_human_approval`**.
4. **Resume Hook & Closed-Loop ICL:** Click **Approve & Execute on AWS** to resume via `resumeHook()` and receive an idempotent AWS Control Plane receipt (flipping pipeline state to `HEALTHY`), or click **Reject & Teach ICL Memory** with a correction note to see the learned precedent take effect immediately on the next run.

---

## 5. Rollout Plan (Safe Enterprise Adoption)

1. **Preview Validation (`Preview Deployments` + CI):** Every pull request runs `tsc --noEmit`, `npm test` (17 unit/runtime/security tests), `npm run eval` (offline architecture & ICL checks), and `next build` on Node 22, deploying an isolated Vercel Preview wired to the staging AWS Control Plane (`CONTROL_PLANE_URL`).
2. **Internal Shadow Mode (Weeks 1–2):** Roll out to Support SEs in read-only mode (human approvals log verdicts and build the ICL incident bank without executing AWS mutations), benchmarking structured diagnosis accuracy against SE post-mortems.
3. **Canary Rollout (`Rolling Releases` — Weeks 3–4):** Enable human-approved AWS mutations for low-blast-radius actions first (`apply_schema_evolution`, `rotate_oauth_refresh`) using Vercel Rolling Releases (`10% → 50% → 100%`), gating progression on error rate, AI Gateway p95 latency, and per-run COGS.
4. **Customer Self-Service Opt-In (Weeks 5–6):** Expose read-only triage to enterprise customers using tenant-scoped authorization; high-blast-radius actions (`trigger_backfill_reset`) remain gated on SE or org-admin approval.
5. **Instant Rollback:** Because Vercel preserves immutable prior deployments, any regression mid-canary rolls back instantaneously (`vercel rollback`) without disrupting running AWS pipelines or suspended Workflow hooks.

---

## 6. Success Measures

### Technical Outcomes
- **Compute efficiency:** Active CPU `< 15%` of wall-clock execution on Fluid Compute (eliminating >80% idle LLM/AWS-wait billing compared to wall-clock Lambda).
- **Resilience:** `>= 99.95%` triage availability via AI Gateway multi-provider failover and automatic Vercel Workflow step retries on transient AWS `503`s.
- **Safety & privacy invariants:** `0` unapproved mutating AWS calls, `0` duplicate mutations on step retry (`Idempotency-Key`), and `0` raw customer PII rows crossing the Vercel boundary.

### Business Outcomes
- **Support velocity:** Reduce median pipeline ticket resolution time from **6 hours → under 2 hours**.
- **Ticket deflection:** `>= 35%` of routine stalled-pipeline inquiries self-diagnosed prior to filing a P1/P2 escalation.
- **FinOps governance:** `100%` per-ticket and per-tier LLM spend attribution via AI Gateway, targeting `< $0.03` blended COGS per incident (routing routine L1 triage to fast models like `gpt-4.1-mini` / `gemini-2.5-flash` and reserving frontier `claude-sonnet-4` for complex escalations).

---

## 7. Known Limitations & Risks (Pre-Kickoff Disclosure)

1. **In-Memory Demo State vs. Production Persistence:** Both the AWS Control Plane stub (`dataset.ts`) and runtime ICL feedback store (`incident-examples.ts`) default to serverless memory (resetting on cold start; ICL supports optional JSON file persistence via `CDC_TRIAGE_ICL_STORE_PATH`). Production connects to the customer's persistent AWS Control Plane via `CONTROL_PLANE_URL` and backs the ICL incident bank with Postgres/pgvector.
2. **Enterprise Networking Tier:** Private AWS VPC peering (`Vercel Secure Compute`) requires **Vercel Enterprise** (and `Rolling Releases` requires Pro/Enterprise). The demo proves the scoped Bearer, `Idempotency-Key`, and zero-PII metadata contract over HTTPS; production locks network ingress to private VPC peering.
3. **Non-Deterministic LLM Risk:** Even with `Output.object()` and few-shot ICL, LLMs can misclassify novel connector failures. Mitigation is architectural, not prompt-based: **zero mutating tools** in the LLM registry, mandatory **human approval hooks** for every write, fenced `<untrusted_ticket>` data handling, and automated CI evals.
4. **Strict Single-Region Data Residency:** If a regulated customer mandates *"no operational metadata may leave `us-east-1`,"* AI Gateway must constrain `providerOptions.gateway.only` to `["bedrock"]` (us-east-1) with zero-data-retention agreements—explicitly trading cross-provider failover for strict residency compliance.
5. **Offline Fallback Mode:** When run locally without `AI_GATEWAY_API_KEY` (or Vercel OIDC), the app runs a clearly labeled deterministic fallback trace while still executing real HTTP boundary calls, real dynamic ICL retrieval, and real Vercel Workflow hooks.

---

## 8. Development Tooling & AI Behavior Validation

- **Development Tooling & Craft:** Built iteratively in Next.js 16 + TypeScript using **Antigravity** (agentic coding assistant) as an engineering accelerator, structured across **7 scoped pull requests**—each with a traced problem statement, native `.githooks/pre-commit` enforcement, and GitHub Actions Node 22 CI verification—with full human ownership over the AWS/Vercel boundary, CDC failure modes, security invariants, and trade-offs.
- **Layered Validation Suite:**
  1. **Unit, Runtime Boundary & Security Tests (`npm test` — 17 tests):** Bundles and executes the real TypeScript modules via `esbuild` to verify `401` Bearer auth, `403` unapproved mutation rejection, `Idempotency-Key` retry deduplication, `503` → `200` retry recovery, AI Gateway routing/FinOps math, secret-leak prevention (`NEXT_PUBLIC_` hygiene), curated ICL edge-case retrieval, closed-loop operator correction ranking `#1`, and byte-identical prompt-cache prefixes.
  2. **4-Tier AI & ICL Eval Harness (`scripts/eval-triage.mjs` / `npm run eval`):**
     - *Tier 1 (Static Safety & Architecture):* Fails CI if mutating AWS functions enter `triage-agent.ts`, if `classifyFromEvidence` ever overwrites live `Output.object()` results, or if security/caching invariants regress.
     - *Tier 2 (ICL Retrieval & Closed-Loop Memory):* Verifies 2–3 relevant precedents across 4 core incidents + 4 adversarial/edge cases (`misleading_ticket`, `healthy_pipeline`, `prompt_injection`) and immediate `#1` ranking of rejected-action operator feedback.
     - *Tier 3 (Zero-Shot vs. Dynamic Few-Shot Benchmark):* Reports honest offline grounding/token-delta metrics and supports live LLM A/B evaluation (`EVAL_LIVE_LLM=1`).
     - *Tier 4 (Live End-to-End Rubric — `EVAL_BASE_URL=<url> npm run eval`):* Verifies live `401`/`403` boundary enforcement, `4/4` root-cause & action accuracy across durable workflows, `3/3` read-only tool calls, durable suspension before mutation, and live AI Gateway failover on simulated `503`.
