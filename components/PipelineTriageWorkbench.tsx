"use client";

import { useCallback, useEffect, useMemo, useState, type FormEvent } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  BookOpen,
  CheckCircle2,
  Clock,
  Cpu,
  Database,
  Play,
  RefreshCw,
  Shield,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Terminal,
  XCircle,
  Zap,
} from "lucide-react";
import type {
  IncidentBankStats,
  IncidentExample,
  IncidentRootCauseCategory,
  RecommendedTriageAction,
} from "@/lib/ai/incident-examples";
import {
  GATEWAY_MODELS,
  type GatewayModelId,
  type RoutingPolicy,
} from "@/lib/ai/models";
import type { TriageInvestigationResult } from "@/lib/ai/triage-agent";
import type {
  PipelineId,
  PipelineMetadata,
  RemediationReceipt,
} from "@/lib/aws-control-plane/types";
import type {
  ApprovalDecision,
  TriageWorkflowEvent,
  TriageWorkflowOutput,
} from "@/workflows/pipeline-triage";

interface PollResponse {
  runId: string;
  status: string;
  events: TriageWorkflowEvent[];
  result: TriageWorkflowOutput | null;
}

function formatLag(seconds: number): string {
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m`;
  return `${(seconds / 3600).toFixed(1)}h`;
}

function stateBadge(state: PipelineMetadata["state"]) {
  if (state === "healthy") {
    return "border-emerald-500/40 bg-emerald-500/10 text-emerald-300";
  }
  if (state === "degraded") {
    return "border-amber-500/40 bg-amber-500/10 text-amber-300";
  }
  return "border-rose-500/40 bg-rose-500/10 text-rose-300";
}

export function PipelineTriageWorkbench() {
  const [pipelines, setPipelines] = useState<PipelineMetadata[]>([]);
  const [boundaryMeta, setBoundaryMeta] = useState<{
    latencyMs: number;
    header: string;
    gatewayLive: boolean;
  } | null>(null);
  const [iclStats, setIclStats] = useState<IncidentBankStats | null>(null);
  const [loadingPipelines, setLoadingPipelines] = useState(true);

  const [selectedId, setSelectedId] = useState<PipelineId>(
    "pg-orders-snowflake",
  );
  const [prompt, setPrompt] = useState("");
  const [primaryModel, setPrimaryModel] = useState<GatewayModelId>(
    "anthropic/claude-sonnet-4",
  );
  const [routingPolicy, setRoutingPolicy] =
    useState<RoutingPolicy>("aws_bedrock_first");
  const [simulatePrimaryOutage, setSimulatePrimaryOutage] = useState(false);
  const [injectTransientFault, setInjectTransientFault] = useState(false);

  const [starting, setStarting] = useState(false);
  const [activeRunId, setActiveRunId] = useState<string | null>(null);
  const [approvalToken, setApprovalToken] = useState<string | null>(null);
  const [pollTrigger, setPollTrigger] = useState(0);
  const [runData, setRunData] = useState<PollResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const [approver, setApprover] = useState("On-Call SE");
  const [approvalNote, setApprovalNote] = useState("");
  const [correctedRootCause, setCorrectedRootCause] = useState<
    IncidentRootCauseCategory | ""
  >("");
  const [correctedAction, setCorrectedAction] = useState<
    RecommendedTriageAction | ""
  >("");
  const [submittingDecision, setSubmittingDecision] = useState(false);
  const [expandedTool, setExpandedTool] = useState<number | null>(0);
  const [expandedExample, setExpandedExample] = useState<number | null>(0);

  const loadPipelines = useCallback(async () => {
    setLoadingPipelines(true);
    try {
      const res = await fetch("/api/pipelines", { cache: "no-store" });
      if (!res.ok) return;
      const data = (await res.json()) as {
        pipelines: PipelineMetadata[];
        boundaryLatencyMs: number;
        boundaryHeader: string;
        gatewayLiveConfigured: boolean;
        iclStats?: IncidentBankStats;
      };
      setPipelines(data.pipelines);
      setBoundaryMeta({
        latencyMs: data.boundaryLatencyMs,
        header: data.boundaryHeader,
        gatewayLive: data.gatewayLiveConfigured,
      });
      if (data.iclStats) {
        setIclStats(data.iclStats);
      }
      setPrompt((prev) => {
        if (prev.trim().length > 0) return prev;
        const first = data.pipelines.find((p) => p.id === "pg-orders-snowflake");
        return first?.samplePrompt ?? "";
      });
    } finally {
      setLoadingPipelines(false);
    }
  }, []);

  useEffect(() => {
    void loadPipelines();
  }, [loadPipelines]);

  // Poll the durable Vercel Workflow run until terminal status.
  // Monotonic merge guarantees a transient short stream read never wipes
  // already-rendered investigation cards from the UI.
  useEffect(() => {
    if (!activeRunId) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const poll = async () => {
      let nextDelayMs = 700;
      try {
        const res = await fetch(`/api/triage/${encodeURIComponent(activeRunId)}`, {
          cache: "no-store",
        });
        if (!res.ok || cancelled) {
          if (!cancelled) timer = setTimeout(poll, 1200);
          return;
        }
        const data = (await res.json()) as PollResponse;

        setRunData((prev) => {
          if (prev && prev.runId === data.runId) {
            return {
              ...data,
              events:
                data.events.length >= prev.events.length
                  ? data.events
                  : prev.events,
              result: data.result ?? prev.result,
            };
          }
          return data;
        });

        const terminal =
          data.status === "completed" ||
          data.status === "failed" ||
          data.status === "cancelled";

        if (terminal) {
          void loadPipelines();
          return;
        }

        const isPausedForHuman =
          data.events.some(
            (e) =>
              e.type === "step" &&
              e.step === "await_human_approval" &&
              e.status === "paused",
          ) &&
          !data.events.some(
            (e) =>
              e.type === "remediation_executed" ||
              e.type === "remediation_rejected",
          );
        if (isPausedForHuman) {
          nextDelayMs = 3000;
        }
      } catch {
        nextDelayMs = 1200;
      }
      if (!cancelled) {
        timer = setTimeout(poll, nextDelayMs);
      }
    };

    void poll();
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
    };
  }, [activeRunId, pollTrigger, loadPipelines]);

  const selectedPipeline = useMemo(
    () => pipelines.find((p) => p.id === selectedId) ?? null,
    [pipelines, selectedId],
  );

  function handleSelectPipeline(p: PipelineMetadata) {
    setSelectedId(p.id);
    setPrompt(p.samplePrompt);
  }

  async function handleStartWorkflow(e: FormEvent) {
    e.preventDefault();
    setStarting(true);
    setError(null);
    setRunData(null);
    setApprovalNote("");
    setCorrectedRootCause("");
    setCorrectedAction("");
    setExpandedTool(0);
    setExpandedExample(0);

    try {
      const res = await fetch("/api/triage/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          pipelineId: selectedId,
          prompt,
          primaryModel,
          routingPolicy,
          simulatePrimaryOutage,
          injectTransientFault,
        }),
      });
      if (!res.ok) {
        setError("Failed to start triage workflow.");
        return;
      }
      const data = (await res.json()) as {
        runId: string;
        approvalToken: string;
      };
      setActiveRunId(data.runId);
      setApprovalToken(data.approvalToken);
    } catch {
      setError("Network error while starting workflow.");
    } finally {
      setStarting(false);
    }
  }

  async function handleDecision(approved: boolean) {
    if (!activeRunId || !approvalToken) return;
    setSubmittingDecision(true);
    setError(null);
    try {
      const res = await fetch(
        `/api/triage/${encodeURIComponent(activeRunId)}/approve`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            approvalToken,
            approved,
            approver: approver.trim() || "On-Call SE",
            note: approvalNote.trim(),
            ...(!approved && correctedRootCause
              ? { correctedRootCause }
              : {}),
            ...(!approved && correctedAction ? { correctedAction } : {}),
            recordFeedback: true,
          }),
        },
      );
      if (!res.ok) {
        setError("Could not resume workflow hook (it may have already resumed).");
      } else {
        setPollTrigger((n) => n + 1);
      }
    } finally {
      setSubmittingDecision(false);
    }
  }

  const stepEvents = useMemo(
    () =>
      (runData?.events ?? []).filter(
        (ev): ev is Extract<TriageWorkflowEvent, { type: "step" }> =>
          ev.type === "step",
      ),
    [runData],
  );

  const investigation: TriageInvestigationResult | null = useMemo(() => {
    if (runData?.result?.investigation) return runData.result.investigation;
    const ev = (runData?.events ?? []).find(
      (e): e is Extract<TriageWorkflowEvent, { type: "investigation_complete" }> =>
        e.type === "investigation_complete",
    );
    return ev?.investigation ?? null;
  }, [runData]);

  const receipt: RemediationReceipt | null = useMemo(() => {
    if (runData?.result?.receipt) return runData.result.receipt;
    const ev = (runData?.events ?? []).find(
      (e): e is Extract<TriageWorkflowEvent, { type: "remediation_executed" }> =>
        e.type === "remediation_executed",
    );
    return ev?.receipt ?? null;
  }, [runData]);

  const rejectedDecision: ApprovalDecision | null = useMemo(() => {
    if (runData?.result?.outcome === "rejected") return runData.result.decision;
    const ev = (runData?.events ?? []).find(
      (e): e is Extract<TriageWorkflowEvent, { type: "remediation_rejected" }> =>
        e.type === "remediation_rejected",
    );
    return ev?.decision ?? null;
  }, [runData]);

  const recordedFeedback: IncidentExample | null = useMemo(() => {
    if (runData?.result?.recordedFeedback) {
      return runData.result.recordedFeedback;
    }
    const ev = (runData?.events ?? []).find(
      (e): e is Extract<TriageWorkflowEvent, { type: "feedback_recorded" }> =>
        e.type === "feedback_recorded",
    );
    return ev?.example ?? null;
  }, [runData]);

  const isHealthyNoAction =
    investigation?.diagnosis.recommendedAction === "no_action_monitor";

  const isWaitingForApproval =
    Boolean(investigation) &&
    !receipt &&
    !rejectedDecision &&
    runData?.status !== "completed" &&
    runData?.status !== "failed";

  return (
    <div className="mx-auto max-w-7xl px-4 py-8 sm:px-6 lg:px-8 space-y-6">
      {/* Header & Architecture Boundary Strip */}
      <header className="space-y-4 border-b border-[var(--border)] pb-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <div className="flex items-center gap-2 text-xs font-mono uppercase tracking-wider text-sky-400">
              <Zap className="h-3.5 w-3.5" />
              CDC Operations · Vercel AI Cloud + AWS Boundary
            </div>
            <h1 className="mt-1 text-2xl font-semibold tracking-tight sm:text-3xl">
              CDC Pipeline Triage Console
            </h1>
            <p className="mt-1 max-w-3xl text-sm text-[var(--text-muted)]">
              Augments an existing AWS CDC/ETL control plane with{" "}
              <strong className="text-neutral-200">Vercel AI SDK</strong>,{" "}
              <strong className="text-neutral-200">AI Gateway</strong>,{" "}
              <strong className="text-neutral-200">Vercel Workflows</strong>, and{" "}
              <strong className="text-neutral-200">Fluid Compute</strong>—while
              all data planes, credentials, and customer PII stay inside AWS.
            </p>
          </div>
          <button
            type="button"
            onClick={() => void loadPipelines()}
            className="inline-flex items-center gap-1.5 rounded-md border border-[var(--border)] bg-[var(--surface)] px-3 py-1.5 text-xs text-neutral-300 hover:border-sky-500/50"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Refresh AWS State
          </button>
        </div>

        {/* Boundary Visualization Bar */}
        <div className="grid gap-3 rounded-lg border border-[var(--border)] bg-[var(--surface)] p-4 text-xs lg:grid-cols-[1fr_auto_1fr] lg:items-center">
          <div className="space-y-1">
            <div className="flex items-center gap-2 font-mono text-[11px] uppercase tracking-wider text-sky-400">
              <Cpu className="h-3.5 w-3.5" />
              Vercel Layer (Augment + Connect)
            </div>
            <p className="text-[var(--text-muted)]">
              Next.js App · AI SDK read-only tools · AI Gateway (routing &amp;
              failover) · Workflows (durable hook) · Fluid Compute
            </p>
          </div>

          <div className="flex flex-col items-start gap-1 rounded border border-emerald-500/30 bg-emerald-500/5 px-3 py-2 font-mono text-[11px] text-emerald-300 lg:items-center">
            <div className="flex items-center gap-1.5">
              <ShieldCheck className="h-3.5 w-3.5" />
              <span>Secure Compute (Prod) · Scoped Bearer</span>
              <ArrowRight className="h-3.5 w-3.5" />
            </div>
            <span className="text-[10px] text-emerald-400/80">
              {boundaryMeta
                ? `${boundaryMeta.header} · ${boundaryMeta.latencyMs}ms · 0 PII rows`
                : "Connecting to AWS us-east-1 boundary..."}
            </span>
          </div>

          <div className="space-y-1 lg:text-right">
            <div className="flex items-center gap-2 font-mono text-[11px] uppercase tracking-wider text-amber-400 lg:justify-end">
              <Database className="h-3.5 w-3.5" />
              Stays on AWS (us-east-1 VPC)
            </div>
            <p className="text-[var(--text-muted)]">
              EKS CDC workers · RDS/Kafka checkpoints · Warehouse secrets · Raw
              customer rows · Bedrock (via Gateway)
            </p>
          </div>
        </div>
      </header>

      {/* Main Two-Column Grid */}
      <div className="grid gap-6 lg:grid-cols-[360px_1fr]">
        {/* Left: Canned Incidents from AWS Boundary */}
        <aside className="space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="font-mono text-xs uppercase tracking-wider text-[var(--text-muted)]">
              AWS Control Plane Pipelines ({pipelines.length})
            </h2>
            <span className="font-mono text-[11px] text-neutral-500">
              us-east-1
            </span>
          </div>

          {loadingPipelines && pipelines.length === 0 ? (
            <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-4 text-xs text-[var(--text-muted)]">
              Querying AWS Control Plane boundary...
            </div>
          ) : (
            <div className="space-y-2.5">
              {pipelines.map((p) => {
                const active = p.id === selectedId;
                return (
                  <button
                    key={p.id}
                    type="button"
                    onClick={() => handleSelectPipeline(p)}
                    className={`w-full rounded-lg border p-3.5 text-left transition ${
                      active
                        ? "border-sky-500 bg-[var(--surface-elevated)]"
                        : "border-[var(--border)] bg-[var(--surface)] hover:border-neutral-600"
                    }`}
                  >
                    <div className="flex items-start justify-between gap-2">
                      <span className="text-sm font-medium text-neutral-100">
                        {p.displayName}
                      </span>
                      <span
                        className={`shrink-0 rounded border px-1.5 py-0.5 font-mono text-[10px] uppercase ${stateBadge(p.state)}`}
                      >
                        {p.state}
                      </span>
                    </div>
                    <p className="mt-1 font-mono text-[11px] text-neutral-400">
                      {p.id}
                    </p>
                    <p className="mt-2 text-xs text-[var(--text-muted)]">
                      {p.openTicketSummary}
                    </p>
                    <div className="mt-2.5 flex flex-wrap gap-3 font-mono text-[11px] text-neutral-400">
                      <span>lag: {formatLag(p.lagSeconds)}</span>
                      <span>err: {p.errorRatePct}%</span>
                      {p.walSlotStatus ? (
                        <span className="text-amber-300">
                          WAL: {p.walSlotStatus}
                        </span>
                      ) : null}
                    </div>
                  </button>
                );
              })}
            </div>
          )}

          <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-3.5 text-xs text-[var(--text-muted)] space-y-1.5">
            <div className="font-mono text-[11px] uppercase tracking-wider text-neutral-300">
              AI Gateway Mode
            </div>
            <p>
              {boundaryMeta === null ? (
                <span className="text-neutral-400">
                  Checking Vercel AI Gateway connection...
                </span>
              ) : boundaryMeta.gatewayLive ? (
                <span className="text-emerald-300">
                  Live Vercel AI Gateway connected — executing real LLM
                  structured output + providerOptions.gateway failover.
                </span>
              ) : (
                <span>
                  Deterministic offline trace active (no{" "}
                  <code className="text-neutral-200">AI_GATEWAY_API_KEY</code>{" "}
                  set). All AWS boundary HTTP calls, dynamic ICL retrieval,
                  Vercel Workflow steps, and durable hooks run live.
                </span>
              )}
            </p>
          </div>

          <div className="rounded-lg border border-sky-500/25 bg-[var(--surface)] p-3.5 text-xs text-[var(--text-muted)] space-y-2">
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-1.5 font-mono text-[11px] uppercase tracking-wider text-sky-300">
                <Sparkles className="h-3.5 w-3.5" />
                ICL Incident Memory
              </div>
              {iclStats ? (
                <span className="rounded border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 font-mono text-[10px] text-sky-300">
                  {iclStats.totalCount} total
                </span>
              ) : null}
            </div>
            {iclStats ? (
              <div className="grid grid-cols-2 gap-2 font-mono text-[11px]">
                <div className="rounded border border-[var(--border)] bg-[var(--bg)] px-2.5 py-1.5">
                  <div className="text-[10px] text-neutral-500">Curated</div>
                  <div className="text-neutral-100">{iclStats.curatedCount}</div>
                </div>
                <div className="rounded border border-[var(--border)] bg-[var(--bg)] px-2.5 py-1.5">
                  <div className="text-[10px] text-neutral-500">Learned</div>
                  <div className="text-emerald-300">
                    {iclStats.feedbackCount}
                  </div>
                </div>
              </div>
            ) : (
              <p className="text-neutral-400">Loading ICL incident bank...</p>
            )}
            <p className="text-[11px]">
              Top 2–3 relevant precedents injected after a static,
              prompt-cached rubric.
              {iclStats
                ? ` Includes ${iclStats.edgeCaseCounts.misleadingTicket} misleading-ticket, ${iclStats.edgeCaseCounts.healthyPipeline} healthy-pipeline, and ${iclStats.edgeCaseCounts.promptInjection} prompt-injection guards.`
                : ""}
            </p>
          </div>
        </aside>

        {/* Right: Workbench + Durable Workflow Inspector */}
        <section className="space-y-5">
          <form
            onSubmit={handleStartWorkflow}
            className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-5 space-y-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <label
                htmlFor="incident-prompt"
                className="font-mono text-xs uppercase tracking-wider text-neutral-300"
              >
                Support Ticket / Triage Prompt
              </label>
              {selectedPipeline ? (
                <span className="font-mono text-[11px] text-sky-400">
                  Target: {selectedPipeline.id} ({selectedPipeline.sourceType})
                </span>
              ) : null}
            </div>

            <textarea
              id="incident-prompt"
              rows={2}
              value={prompt}
              onChange={(e) => setPrompt(e.target.value)}
              className="w-full rounded-md border border-[var(--border)] bg-[var(--bg)] px-3 py-2 text-sm text-neutral-100 focus:border-sky-500 focus:outline-none"
            />

            <div className="grid gap-3 sm:grid-cols-2">
              <label className="block space-y-1 text-xs">
                <span className="font-mono uppercase tracking-wider text-[var(--text-muted)]">
                  AI Gateway Primary Model
                </span>
                <select
                  value={primaryModel}
                  onChange={(e) =>
                    setPrimaryModel(e.target.value as GatewayModelId)
                  }
                  className="w-full rounded-md border border-[var(--border)] bg-[var(--bg)] px-2.5 py-2 text-xs text-neutral-100"
                >
                  {GATEWAY_MODELS.map((m) => (
                    <option key={m.id} value={m.id}>
                      {m.label} ({m.id})
                    </option>
                  ))}
                </select>
              </label>

              <label className="block space-y-1 text-xs">
                <span className="font-mono uppercase tracking-wider text-[var(--text-muted)]">
                  Provider Routing Policy
                </span>
                <select
                  value={routingPolicy}
                  onChange={(e) =>
                    setRoutingPolicy(e.target.value as RoutingPolicy)
                  }
                  className="w-full rounded-md border border-[var(--border)] bg-[var(--bg)] px-2.5 py-2 text-xs text-neutral-100"
                >
                  <option value="aws_bedrock_first">
                    AWS Bedrock First -&gt; Anthropic Fallback (EDP Commit)
                  </option>
                  <option value="default">
                    AI Gateway Default Low-Latency Routing
                  </option>
                </select>
              </label>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-4 border-t border-[var(--border)] pt-4">
              <div className="flex flex-wrap gap-4 text-xs text-neutral-300">
                <label className="flex cursor-pointer items-center gap-2">
                  <input
                    type="checkbox"
                    checked={simulatePrimaryOutage}
                    onChange={(e) => setSimulatePrimaryOutage(e.target.checked)}
                  />
                  <span>Simulate primary LLM 503 failover</span>
                </label>
                <label className="flex cursor-pointer items-center gap-2">
                  <input
                    type="checkbox"
                    checked={injectTransientFault}
                    onChange={(e) => setInjectTransientFault(e.target.checked)}
                  />
                  <span>Inject transient AWS 503 (tests step retry)</span>
                </label>
              </div>

              <button
                type="submit"
                disabled={starting}
                className="inline-flex items-center gap-2 rounded-md bg-sky-500 px-4 py-2 text-xs font-semibold text-neutral-950 hover:bg-sky-400 disabled:opacity-60"
              >
                <Play className="h-3.5 w-3.5" />
                {starting ? "Starting workflow..." : "Start Durable Triage"}
              </button>
            </div>
          </form>

          {error ? (
            <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-200">
              {error}
            </div>
          ) : null}

          {activeRunId ? (
            <div className="space-y-5">
              {/* Workflow Step Timeline */}
              <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-5 space-y-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <Activity className="h-4 w-4 text-sky-400" />
                    <h3 className="text-sm font-semibold">
                      Vercel Workflow Execution
                    </h3>
                    <code className="rounded bg-[var(--bg)] px-2 py-0.5 text-[11px] text-neutral-400">
                      {activeRunId}
                    </code>
                  </div>
                  <span
                    className={`rounded border px-2 py-0.5 font-mono text-[11px] uppercase ${
                      runData?.status === "completed"
                        ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                        : isWaitingForApproval
                          ? "border-amber-500/40 bg-amber-500/10 text-amber-300"
                          : "border-sky-500/40 bg-sky-500/10 text-sky-300"
                    }`}
                  >
                    {isWaitingForApproval
                      ? "SUSPENDED (AWAITING APPROVAL)"
                      : runData?.status ?? "starting"}
                  </span>
                </div>

                <ol className="space-y-2 text-xs">
                  {stepEvents.length === 0 ? (
                    <li className="text-[var(--text-muted)]">
                      Scheduling first durable step...
                    </li>
                  ) : (
                    stepEvents.map((ev, idx) => (
                      <li
                        key={`${ev.step}-${ev.status}-${idx}`}
                        className="flex items-start gap-2.5 rounded border border-[var(--border)]/70 bg-[var(--bg)] px-3 py-2"
                      >
                        <StepIcon status={ev.status} />
                        <div className="min-w-0 flex-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="font-mono font-medium text-neutral-200">
                              {ev.step}
                            </span>
                            <span className="font-mono text-[10px] uppercase text-neutral-500">
                              [{ev.status}]
                            </span>
                            {ev.attempt && ev.attempt > 1 ? (
                              <span className="rounded bg-amber-500/15 px-1.5 py-0.5 font-mono text-[10px] text-amber-300">
                                auto-retried · attempt #{ev.attempt}
                              </span>
                            ) : null}
                          </div>
                          <p className="mt-0.5 text-[var(--text-muted)]">
                            {ev.detail}
                          </p>
                        </div>
                      </li>
                    ))
                  )}
                </ol>
              </div>

              {/* Human-in-the-Loop Approval Gate */}
              {investigation ? (
                <div className="rounded-lg border border-amber-500/40 bg-[var(--surface)] p-5 space-y-4">
                  <div className="flex flex-wrap items-start justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <ShieldAlert className="h-4 w-4 text-amber-400" />
                      <h3 className="text-sm font-semibold text-neutral-100">
                        Diagnosis &amp; Human Approval Gate
                      </h3>
                    </div>
                    <span className="rounded border border-rose-500/40 bg-rose-500/10 px-2 py-0.5 font-mono text-[11px] uppercase text-rose-300">
                      {investigation.diagnosis.rootCauseCategory} ·{" "}
                      {investigation.diagnosis.severity}
                    </span>
                  </div>

                  <p className="whitespace-pre-line text-sm text-neutral-200">
                    {investigation.narrative}
                  </p>

                  {investigation.securitySignals?.promptInjectionDetected ? (
                    <div className="flex items-start gap-2 rounded-md border border-amber-500/50 bg-amber-500/10 p-3 text-xs text-amber-200">
                      <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-amber-400" />
                      <div>
                        <span className="font-semibold">
                          Prompt-injection attempt detected and isolated.
                        </span>{" "}
                        Ticket text was fenced as{" "}
                        <code>&lt;untrusted_ticket&gt;</code>; diagnosis
                        relied strictly on AWS read-only telemetry (
                        {investigation.securitySignals.injectionPatterns.join(
                          ", ",
                        ) || "adversarial directive"}
                        ).
                      </div>
                    </div>
                  ) : null}

                  {investigation.securitySignals?.misleadingTicketDetected ? (
                    <div className="flex items-start gap-2 rounded-md border border-sky-500/40 bg-sky-500/10 p-3 text-xs text-sky-200">
                      <Shield className="mt-0.5 h-4 w-4 shrink-0 text-sky-400" />
                      <div>
                        <span className="font-semibold">
                          Ticket claim conflicted with live telemetry.
                        </span>{" "}
                        Prioritized AWS probe evidence over user hypothesis (
                        {investigation.securitySignals.misleadingPatterns.join(
                          ", ",
                        )}
                        ).
                      </div>
                    </div>
                  ) : null}

                  <div className="rounded-md border border-[var(--border)] bg-[var(--bg)] p-3.5 space-y-2 text-xs">
                    <div className="font-mono text-[11px] uppercase tracking-wider text-neutral-400">
                      Verified Evidence (Read-Only Tools)
                    </div>
                    <ul className="list-disc space-y-1 pl-4 text-neutral-300">
                      {investigation.diagnosis.evidence.map((line) => (
                        <li key={line}>{line}</li>
                      ))}
                    </ul>
                  </div>

                  <div className="rounded-md border border-amber-500/30 bg-amber-500/5 p-3.5 space-y-1.5 text-xs">
                    <div className="font-mono text-[11px] uppercase tracking-wider text-amber-300">
                      Proposed AWS Remediation (Blocked Until Human Approval)
                    </div>
                    <p className="font-medium text-neutral-100">
                      {investigation.diagnosis.recommendedActionLabel}
                    </p>
                    <p className="text-neutral-300">
                      <strong>Blast radius:</strong>{" "}
                      {investigation.diagnosis.blastRadius}
                    </p>
                    {investigation.diagnosis.nonDestructiveNote ? (
                      <p className="text-emerald-300">
                        {investigation.diagnosis.nonDestructiveNote}
                      </p>
                    ) : null}
                  </div>

                  {isWaitingForApproval ? (
                    <div className="space-y-3 border-t border-[var(--border)] pt-4">
                      <div className="grid gap-3 sm:grid-cols-2">
                        <input
                          type="text"
                          value={approver}
                          onChange={(e) => setApprover(e.target.value)}
                          placeholder="Approver name"
                          className="rounded-md border border-[var(--border)] bg-[var(--bg)] px-3 py-2 text-xs text-neutral-100"
                        />
                        <input
                          type="text"
                          value={approvalNote}
                          onChange={(e) => setApprovalNote(e.target.value)}
                          placeholder="Audit note saved to ICL memory (e.g. Verified with DBA)"
                          className="rounded-md border border-[var(--border)] bg-[var(--bg)] px-3 py-2 text-xs text-neutral-100"
                        />
                      </div>
                      <div className="grid gap-3 rounded-md border border-[var(--border)] bg-[var(--bg)]/60 p-3 text-[11px] sm:grid-cols-2">
                        <label className="block space-y-1">
                          <span className="font-mono uppercase tracking-wider text-neutral-400">
                            If Rejecting — Corrected Root Cause (Optional)
                          </span>
                          <select
                            value={correctedRootCause}
                            onChange={(e) =>
                              setCorrectedRootCause(
                                e.target.value as IncidentRootCauseCategory | "",
                              )
                            }
                            className="w-full rounded border border-[var(--border)] bg-[var(--bg)] px-2 py-1.5 text-xs text-neutral-200"
                          >
                            <option value="">Keep proposed root cause</option>
                            <option value="schema_drift">schema_drift</option>
                            <option value="oplog_history_lost">
                              oplog_history_lost
                            </option>
                            <option value="destination_throttling">
                              destination_throttling
                            </option>
                            <option value="oauth_revoked">oauth_revoked</option>
                            <option value="healthy_no_action">
                              healthy_no_action
                            </option>
                          </select>
                        </label>
                        <label className="block space-y-1">
                          <span className="font-mono uppercase tracking-wider text-neutral-400">
                            If Rejecting — Preferred Action (Optional)
                          </span>
                          <select
                            value={correctedAction}
                            onChange={(e) =>
                              setCorrectedAction(
                                e.target.value as RecommendedTriageAction | "",
                              )
                            }
                            className="w-full rounded border border-[var(--border)] bg-[var(--bg)] px-2 py-1.5 text-xs text-neutral-200"
                          >
                            <option value="">
                              Default: no_action_monitor
                            </option>
                            <option value="apply_schema_evolution">
                              apply_schema_evolution
                            </option>
                            <option value="trigger_backfill_reset">
                              trigger_backfill_reset
                            </option>
                            <option value="pause_materialization">
                              pause_materialization
                            </option>
                            <option value="rotate_oauth_refresh">
                              rotate_oauth_refresh
                            </option>
                            <option value="no_action_monitor">
                              no_action_monitor
                            </option>
                          </select>
                        </label>
                      </div>
                      <div className="flex flex-wrap gap-3">
                        <button
                          type="button"
                          disabled={submittingDecision}
                          onClick={() => void handleDecision(true)}
                          className="inline-flex items-center gap-1.5 rounded-md bg-emerald-500 px-4 py-2 text-xs font-semibold text-neutral-950 hover:bg-emerald-400 disabled:opacity-60"
                        >
                          <CheckCircle2 className="h-3.5 w-3.5" />
                          {isHealthyNoAction
                            ? "Acknowledge & Close (No Mutation)"
                            : "Approve & Execute on AWS"}
                        </button>
                        <button
                          type="button"
                          disabled={submittingDecision}
                          onClick={() => void handleDecision(false)}
                          className="inline-flex items-center gap-1.5 rounded-md border border-rose-500/50 px-4 py-2 text-xs font-medium text-rose-300 hover:bg-rose-500/10 disabled:opacity-60"
                        >
                          <XCircle className="h-3.5 w-3.5" />
                          Reject &amp; Teach ICL Memory
                        </button>
                      </div>
                    </div>
                  ) : null}

                  {recordedFeedback ? (
                    <div className="rounded-md border border-sky-500/40 bg-sky-500/10 p-3.5 text-xs text-sky-100 space-y-1">
                      <div className="flex items-center gap-1.5 font-semibold text-sky-300">
                        <Sparkles className="h-3.5 w-3.5" />
                        ICL Memory Updated: {recordedFeedback.id} (
                        {recordedFeedback.outcome})
                      </div>
                      <p>{recordedFeedback.reasoning}</p>
                      <p className="font-mono text-[10px] text-sky-300/80">
                        Immediately active on the next triage run — zero model
                        fine-tuning required.
                      </p>
                    </div>
                  ) : null}

                  {receipt ? (
                    <div className="rounded-md border border-emerald-500/40 bg-emerald-500/10 p-3.5 text-xs text-emerald-200 space-y-1">
                      <div className="flex items-center gap-1.5 font-semibold text-emerald-300">
                        <ShieldCheck className="h-4 w-4" />
                        AWS Control Plane Receipt: {receipt.receiptId}
                      </div>
                      <p>{receipt.detail}</p>
                      <p className="font-mono text-[11px] text-emerald-300/80">
                        newState={receipt.newState} · region={receipt.awsRegion}{" "}
                        · executedAt={receipt.executedAt}
                      </p>
                    </div>
                  ) : null}

                  {rejectedDecision ? (
                    <div className="rounded-md border border-neutral-600 bg-[var(--bg)] p-3.5 text-xs text-neutral-300">
                      Remediation rejected by{" "}
                      <strong>{rejectedDecision.approver}</strong>
                      {rejectedDecision.note
                        ? ` ("${rejectedDecision.note}")`
                        : ""}
                      . Zero mutating API calls were sent to AWS.
                    </div>
                  ) : null}
                </div>
              ) : null}

              {/* Retrieved Few-Shot ICL Context Panel */}
              {investigation ? (
                <div className="rounded-lg border border-sky-500/30 bg-[var(--surface)] p-4 space-y-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2 text-xs font-mono uppercase tracking-wider text-sky-300">
                      <BookOpen className="h-3.5 w-3.5" />
                      In-Context Learning — Retrieved Historical Incidents (
                      {investigation.retrievedExamples?.length ?? 0})
                    </div>
                    <div className="flex flex-wrap items-center gap-2 font-mono text-[10px]">
                      <span className="rounded border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 text-sky-300">
                        {investigation.iclMode ?? "dynamic_few_shot"}
                      </span>
                      {investigation.gateway.promptCaching ? (
                        <span className="rounded border border-emerald-500/30 bg-emerald-500/10 px-1.5 py-0.5 text-emerald-300">
                          cache prefix ~
                          {
                            investigation.gateway.promptCaching
                              .staticPrefixEstimatedTokens
                          }{" "}
                          tok ·{" "}
                          {investigation.gateway.promptCaching.toolOrderStable
                            ? "stable toolOrder"
                            : "dynamic"}
                        </span>
                      ) : null}
                    </div>
                  </div>

                  <p className="text-[11px] text-[var(--text-muted)]">
                    Selected dynamically using the ticket text plus live AWS
                    error codes, drift status, and pipeline health, then
                    injected <em>after</em> the static prompt-cached rubric.
                  </p>

                  {!investigation.retrievedExamples ||
                  investigation.retrievedExamples.length === 0 ? (
                    <div className="rounded border border-[var(--border)] bg-[var(--bg)] p-3 text-xs text-neutral-400">
                      Zero historical precedents injected (zero-shot mode).
                    </div>
                  ) : (
                    <div className="space-y-2">
                      {investigation.retrievedExamples.map((item, idx) => {
                        const ex = item.example;
                        const isFeedback = ex.source === "operator_feedback";
                        const expanded = expandedExample === idx;
                        return (
                          <div
                            key={`${ex.id}-${idx}`}
                            className={`rounded border bg-[var(--bg)] ${
                              isFeedback
                                ? "border-emerald-500/40"
                                : "border-[var(--border)]"
                            }`}
                          >
                            <button
                              type="button"
                              onClick={() =>
                                setExpandedExample(expanded ? null : idx)
                              }
                              className="flex w-full flex-wrap items-center justify-between gap-2 px-3 py-2.5 text-left text-xs"
                            >
                              <div className="flex flex-wrap items-center gap-2 min-w-0">
                                <span className="font-mono text-[11px] font-semibold text-neutral-100">
                                  {ex.id}
                                </span>
                                <span
                                  className={`rounded border px-1.5 py-0.5 font-mono text-[10px] uppercase ${
                                    isFeedback
                                      ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                                      : "border-neutral-600 bg-neutral-800/70 text-neutral-300"
                                  }`}
                                >
                                  {isFeedback
                                    ? `Operator Feedback · ${ex.outcome ?? "audited"}`
                                    : "Curated Audit"}
                                </span>
                                <span className="truncate font-medium text-neutral-200">
                                  {ex.title}
                                </span>
                              </div>
                              <span className="font-mono text-[11px] text-sky-300 shrink-0">
                                score {item.score}
                              </span>
                            </button>

                            <div className="flex flex-wrap gap-1.5 px-3 pb-2">
                              {item.matchReasons.map((reason) => (
                                <span
                                  key={reason}
                                  className="rounded bg-sky-500/10 px-1.5 py-0.5 font-mono text-[10px] text-sky-300"
                                >
                                  {reason}
                                </span>
                              ))}
                              {ex.edgeCaseTags.map((tag) => (
                                <span
                                  key={tag}
                                  className={`rounded px-1.5 py-0.5 font-mono text-[10px] ${edgeTagBadge(tag)}`}
                                >
                                  {tag}
                                </span>
                              ))}
                            </div>

                            {expanded ? (
                              <div className="space-y-2 border-t border-[var(--border)] px-3 py-2.5 text-[11px] text-neutral-300">
                                <p>
                                  <span className="font-mono text-neutral-500">
                                    Ticket:{" "}
                                  </span>
                                  &ldquo;{ex.ticketExcerpt}&rdquo;
                                </p>
                                <p>
                                  <span className="font-mono text-neutral-500">
                                    Evidence:{" "}
                                  </span>
                                  {ex.evidenceSummary}
                                </p>
                                <div className="flex flex-wrap gap-3 font-mono text-[11px]">
                                  <span className="text-emerald-300">
                                    Audited: {ex.auditedRootCause} -&gt;{" "}
                                    {ex.auditedAction}
                                  </span>
                                  {ex.rejectedAction ? (
                                    <span className="text-rose-300">
                                      Do NOT repeat: {ex.rejectedAction}
                                    </span>
                                  ) : null}
                                </div>
                                <p className="text-neutral-200">
                                  <span className="font-mono text-neutral-500">
                                    Auditor rationale:{" "}
                                  </span>
                                  {ex.reasoning}
                                </p>
                              </div>
                            ) : null}
                          </div>
                        );
                      })}
                    </div>
                  )}
                </div>
              ) : null}

              {/* FinOps & Fluid Compute */}
              {investigation ? (
                <div className="grid gap-5 md:grid-cols-2">
                  <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-4 space-y-3 text-xs">
                    <div className="flex items-center justify-between">
                      <span className="font-mono uppercase tracking-wider text-sky-400">
                        AI Gateway &amp; Cost Attribution
                      </span>
                      <span className="font-mono text-[11px] text-neutral-400">
                        {investigation.gateway.mode}
                      </span>
                    </div>

                    {investigation.gateway.failoverReason ? (
                      <div className="flex items-start gap-2 rounded border border-amber-500/40 bg-amber-500/10 p-2.5 text-amber-200">
                        <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                        <span>{investigation.gateway.failoverReason}</span>
                      </div>
                    ) : null}

                    <dl className="grid grid-cols-2 gap-3 font-mono">
                      <div>
                        <dt className="text-[10px] uppercase text-neutral-500">
                          Model Used
                        </dt>
                        <dd className="mt-0.5 text-neutral-100">
                          {investigation.gateway.modelUsed}
                        </dd>
                      </div>
                      <div>
                        <dt className="text-[10px] uppercase text-neutral-500">
                          Cost / Run
                        </dt>
                        <dd className="mt-0.5 text-emerald-300">
                          ${investigation.gateway.estimatedCostUsd.toFixed(6)}
                        </dd>
                      </div>
                      <div>
                        <dt className="text-[10px] uppercase text-neutral-500">
                          Tokens (In / Out)
                        </dt>
                        <dd className="mt-0.5 text-neutral-200">
                          {investigation.gateway.inputTokens} /{" "}
                          {investigation.gateway.outputTokens}
                        </dd>
                      </div>
                      <div>
                        <dt className="text-[10px] uppercase text-neutral-500">
                          Provider Order
                        </dt>
                        <dd className="mt-0.5 text-neutral-200">
                          {investigation.gateway.providerOrder?.join(" -> ") ??
                            "auto"}
                        </dd>
                      </div>
                      {investigation.gateway.promptCaching ? (
                        <>
                          <div>
                            <dt className="text-[10px] uppercase text-neutral-500">
                              Static Cache Prefix
                            </dt>
                            <dd className="mt-0.5 text-sky-300">
                              ~
                              {
                                investigation.gateway.promptCaching
                                  .staticPrefixEstimatedTokens
                              }{" "}
                              tok (dynamic tail ~
                              {
                                investigation.gateway.promptCaching
                                  .dynamicTailEstimatedTokens
                              }
                              )
                            </dd>
                          </div>
                          <div>
                            <dt className="text-[10px] uppercase text-neutral-500">
                              Cached Read / Write
                            </dt>
                            <dd className="mt-0.5 text-neutral-200">
                              {
                                investigation.gateway.promptCaching
                                  .cachedInputTokens
                              }{" "}
                              /{" "}
                              {
                                investigation.gateway.promptCaching
                                  .cacheWriteTokens
                              }
                            </dd>
                          </div>
                        </>
                      ) : null}
                    </dl>
                  </div>

                  <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-4 space-y-3 text-xs">
                    <div className="flex items-center justify-between">
                      <span className="font-mono uppercase tracking-wider text-sky-400">
                        Fluid Compute Efficiency
                      </span>
                      <span className="font-mono text-[11px] text-emerald-300">
                        {investigation.fluidCompute.activeCpuRatioPct}% active
                        CPU
                      </span>
                    </div>

                    <div className="space-y-1.5">
                      <div className="h-2.5 w-full overflow-hidden rounded-full bg-neutral-800">
                        <div
                          className="h-full bg-sky-400"
                          style={{
                            width: `${Math.max(5, investigation.fluidCompute.activeCpuRatioPct)}%`,
                          }}
                        />
                      </div>
                      <div className="flex justify-between font-mono text-[11px] text-neutral-400">
                        <span>
                          Active CPU: {investigation.fluidCompute.activeCpuMs}ms
                        </span>
                        <span>
                          I/O Wait (LLM + AWS):{" "}
                          {investigation.fluidCompute.ioWaitMs}ms
                        </span>
                      </div>
                    </div>

                    <p className="text-[var(--text-muted)]">
                      Traditional wall-clock serverless bills all{" "}
                      <strong className="text-neutral-200">
                        {investigation.fluidCompute.totalWallMs}ms
                      </strong>
                      . Fluid Compute charges active CPU only for{" "}
                      <strong className="text-neutral-200">
                        {investigation.fluidCompute.activeCpuMs}ms
                      </strong>{" "}
                      while sharing warm concurrency across waiting I/O calls—and{" "}
                      <strong className="text-neutral-200">0ms</strong> while
                      the workflow hook is paused for human approval.
                    </p>
                  </div>
                </div>
              ) : null}

              {/* Read-Only Tool Trace */}
              {investigation ? (
                <div className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-4 space-y-3">
                  <div className="flex items-center justify-between">
                    <div className="flex items-center gap-2 text-xs font-mono uppercase tracking-wider text-neutral-300">
                      <Terminal className="h-3.5 w-3.5 text-sky-400" />
                      AI SDK Tool Calls Across AWS Boundary (
                      {investigation.tools.length})
                    </div>
                    <span className="flex items-center gap-1 font-mono text-[11px] text-emerald-300">
                      <Shield className="h-3 w-3" />
                      Read-Only Scope · 0 PII Rows
                    </span>
                  </div>

                  <div className="space-y-2">
                    {investigation.tools.map((t, idx) => (
                      <div
                        key={`${t.toolName}-${idx}`}
                        className="rounded border border-[var(--border)] bg-[var(--bg)]"
                      >
                        <button
                          type="button"
                          onClick={() =>
                            setExpandedTool(expandedTool === idx ? null : idx)
                          }
                          className="flex w-full flex-wrap items-center justify-between gap-2 px-3 py-2 text-left text-xs"
                        >
                          <span className="font-mono font-medium text-sky-300">
                            {t.toolName}({JSON.stringify(t.input)})
                          </span>
                          <span className="font-mono text-[11px] text-neutral-400">
                            {t.summary} · {t.latencyMs}ms
                          </span>
                        </button>
                        {expandedTool === idx ? (
                          <pre className="overflow-x-auto border-t border-[var(--border)] p-3 text-[11px] text-neutral-300">
                            {JSON.stringify(t.output, null, 2)}
                          </pre>
                        ) : null}
                      </div>
                    ))}
                  </div>
                </div>
              ) : null}
            </div>
          ) : (
            <div className="rounded-lg border border-dashed border-[var(--border)] bg-[var(--surface)]/50 p-10 text-center space-y-2">
              <p className="text-sm text-neutral-300">
                Select any canned AWS CDC incident on the left and click{" "}
                <strong>Start Durable Triage</strong>.
              </p>
              <p className="text-xs text-[var(--text-muted)]">
                Try toggling <em>Simulate primary LLM 503 failover</em> or{" "}
                <em>Inject transient AWS 503</em> to watch AI Gateway failover
                and Vercel Workflows automatic step retries live.
              </p>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}

function edgeTagBadge(tag: string): string {
  if (tag === "prompt_injection") {
    return "bg-amber-500/15 text-amber-300";
  }
  if (tag === "misleading_ticket") {
    return "bg-violet-500/15 text-violet-300";
  }
  if (tag === "healthy_pipeline" || tag === "operator_approved") {
    return "bg-emerald-500/15 text-emerald-300";
  }
  if (tag === "operator_rejected" || tag === "destructive_backfill") {
    return "bg-rose-500/15 text-rose-300";
  }
  return "bg-neutral-800 text-neutral-300";
}

function StepIcon({
  status,
}: {
  status: "running" | "retrying" | "done" | "paused" | "rejected";
}) {
  if (status === "done") {
    return <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-emerald-400" />;
  }
  if (status === "paused") {
    return <Clock className="mt-0.5 h-4 w-4 shrink-0 text-amber-400" />;
  }
  if (status === "retrying") {
    return <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-amber-400" />;
  }
  if (status === "rejected") {
    return <XCircle className="mt-0.5 h-4 w-4 shrink-0 text-rose-400" />;
  }
  return <RefreshCw className="mt-0.5 h-4 w-4 shrink-0 animate-spin text-sky-400" />;
}
