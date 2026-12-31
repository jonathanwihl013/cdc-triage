/*
  Vercel AI Gateway Model & Provider Routing Configuration

  Deliberate architectural choice:
  - Application code never imports vendor-specific SDKs or juggles provider API keys.
  - Passing string model IDs through Vercel AI Gateway lets teams swap models,
    configure sequential fallbacks (`providerOptions.gateway.models`), and honor
    enterprise cloud commitments (e.g. preferring AWS Bedrock via
    `providerOptions.gateway.order`) with zero code rewrites.
*/

export const GATEWAY_MODELS = [
  {
    id: "anthropic/claude-sonnet-4",
    label: "Claude Sonnet 4 (Deep RCA)",
    tier: "frontier",
    costPer1kInputUsd: 0.003,
    costPer1kOutputUsd: 0.015,
    fallbacks: ["openai/gpt-4.1-mini", "google/gemini-2.5-flash"],
  },
  {
    id: "openai/gpt-4.1-mini",
    label: "GPT-4.1 Mini (Fast Triage)",
    tier: "fast",
    costPer1kInputUsd: 0.0004,
    costPer1kOutputUsd: 0.0016,
    fallbacks: ["google/gemini-2.5-flash", "anthropic/claude-sonnet-4"],
  },
  {
    id: "google/gemini-2.5-flash",
    label: "Gemini 2.5 Flash (Low-Cost High-Volume)",
    tier: "fast",
    costPer1kInputUsd: 0.00015,
    costPer1kOutputUsd: 0.0006,
    fallbacks: ["openai/gpt-4.1-mini", "anthropic/claude-sonnet-4"],
  },
] as const;

export type GatewayModelId = (typeof GATEWAY_MODELS)[number]["id"];

export type RoutingPolicy = "default" | "aws_bedrock_first";

export function isGatewayModelId(value: unknown): value is GatewayModelId {
  return GATEWAY_MODELS.some((m) => m.id === value);
}

export function getModelSpec(id: GatewayModelId) {
  return GATEWAY_MODELS.find((m) => m.id === id) ?? GATEWAY_MODELS[1];
}

export function providerOrderForPolicy(
  policy: RoutingPolicy,
  modelId: GatewayModelId,
): string[] | undefined {
  // Enterprise AWS EDP commitment pattern: route Claude requests to AWS Bedrock
  // first, then automatically fall back to Anthropic direct if Bedrock throttles.
  if (policy === "aws_bedrock_first" && modelId.startsWith("anthropic/")) {
    return ["bedrock", "anthropic"];
  }
  return undefined;
}

export function estimateCostUsd(
  modelId: GatewayModelId,
  inputTokens: number,
  outputTokens: number,
): number {
  const spec = getModelSpec(modelId);
  const cost =
    (inputTokens / 1000) * spec.costPer1kInputUsd +
    (outputTokens / 1000) * spec.costPer1kOutputUsd;
  return Number(cost.toFixed(6));
}
