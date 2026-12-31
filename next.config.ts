import type { NextConfig } from "next";
import { withWorkflow } from "workflow/next";

/*
  withWorkflow() registers Vercel Workflows' build-time transform so
  "use workflow" and "use step" directives compile into durable, resumable
  step functions that survive serverless cold starts and redeploys.
*/
const nextConfig: NextConfig = {
  reactStrictMode: true,
};

export default withWorkflow(nextConfig);
