import type { Metadata } from "next";
import type { ReactNode } from "react";
import "./globals.css";

export const metadata: Metadata = {
  title: "CDC Pipeline Triage — Diagnostics & Approval Workbench",
  description:
    "Augmenting an AWS CDC/ETL control plane with Vercel AI SDK, AI Gateway, Workflows, Fluid Compute, and dynamic In-Context Learning.",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body className="min-h-screen antialiased">{children}</body>
    </html>
  );
}
