import type { NextRequest } from "next/server";
import { getIncidentBankStats } from "@/lib/ai/incident-examples";
import { listPipelinesFromAws } from "@/lib/aws-control-plane/client";

export async function GET(request: NextRequest) {
  try {
    const res = await listPipelinesFromAws(request.nextUrl.origin);
    return Response.json(
      {
        pipelines: res.data.pipelines,
        boundaryLatencyMs: res.latencyMs,
        boundaryHeader: res.boundaryHeader,
        gatewayLiveConfigured: Boolean(
          process.env.AI_GATEWAY_API_KEY || process.env.VERCEL_OIDC_TOKEN,
        ),
        iclStats: getIncidentBankStats(),
      },
      { headers: { "Cache-Control": "private, no-store" } },
    );
  } catch (err) {
    console.error("Failed to fetch pipelines from AWS boundary:", err);
    return Response.json(
      { error: "aws_boundary_unavailable" },
      { status: 503 },
    );
  }
}
