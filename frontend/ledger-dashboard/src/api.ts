export const API_BASE_URL = import.meta.env.VITE_API_BASE_URL || "http://127.0.0.1:8000";

async function apiJson(path: string, init?: RequestInit): Promise<any> {
  const res = await fetch(`${API_BASE_URL}${path}`, init);
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`HTTP ${res.status}: ${text || res.statusText}`);
  }
  return await res.json();
}

export async function runPipeline(payload: any) {
  return apiJson("/api/demo/run-pipeline", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function submitApplicationStep(payload: any) {
  return apiJson("/api/demo/step-submit-application", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function processDocumentsStep(payload: any) {
  return apiJson("/api/demo/step-process-documents", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function creditAnalysisStep(payload: any) {
  return apiJson("/api/demo/step-credit-analysis", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function fraudDetectionStep(payload: any) {
  return apiJson("/api/demo/step-fraud-detection", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function complianceStep(payload: any) {
  return apiJson("/api/demo/step-compliance", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function decisionStep(payload: any) {
  return apiJson("/api/demo/step-decision", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function humanReviewStep(payload: any) {
  return apiJson("/api/demo/step-human-review", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export async function getApplication(applicationId: string) {
  return apiJson(`/api/application/${encodeURIComponent(applicationId)}`);
}

export async function getCompliance(applicationId: string, asOf?: string) {
  const url = new URL(`${API_BASE_URL}/api/application/${applicationId}/compliance`);
  if (asOf) url.searchParams.set("as_of", asOf);
  return apiJson(url.pathname + url.search);
}

export async function getAuditTrail(applicationId: string) {
  return apiJson(`/api/application/${encodeURIComponent(applicationId)}/audit-trail`);
}

export async function getDecisionHistory(applicationId: string) {
  return apiJson(`/api/application/${encodeURIComponent(applicationId)}/decision-history`);
}

export async function runOccDemo(applicationId?: string) {
  const url = new URL(`${API_BASE_URL}/api/demo/occ-double-append`);
  if (applicationId) url.searchParams.set("application_id", applicationId);
  return apiJson(url.pathname + url.search, { method: "POST" });
}

export async function runUpcastingDemo(applicationId?: string) {
  const url = new URL(`${API_BASE_URL}/api/demo/upcasting-demo`);
  if (applicationId) url.searchParams.set("application_id", applicationId);
  return apiJson(url.pathname + url.search, { method: "POST" });
}

export async function runGasTownDemo(applicationId?: string) {
  const url = new URL(`${API_BASE_URL}/api/demo/gas-town`);
  if (applicationId) url.searchParams.set("application_id", applicationId);
  return apiJson(url.pathname + url.search, { method: "POST" });
}

export async function runWhatIfDemo(applicationId: string, substituteCreditRiskTier = "HIGH") {
  const url = new URL(`${API_BASE_URL}/api/demo/what-if`);
  url.searchParams.set("application_id", applicationId);
  url.searchParams.set("substitute_credit_risk_tier", substituteCreditRiskTier);
  return apiJson(url.pathname + url.search, { method: "POST" });
}

export async function getStep1DecisionHistory(
  applicationId: string,
  maxEventsPerStream = 200,
  payloadCharLimit = 4000,
) {
  return apiJson(`/api/demo/step-1-decision-history`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      application_id: applicationId,
      max_events_per_stream: maxEventsPerStream,
      payload_char_limit: payloadCharLimit,
    }),
  });
}

export async function getHealth() {
  return apiJson(`/api/health`);
}

