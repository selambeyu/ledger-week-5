import React, { useMemo, useState } from "react";
import {
  API_BASE_URL,
  submitApplicationStep,
  processDocumentsStep,
  creditAnalysisStep,
  fraudDetectionStep,
  complianceStep,
  decisionStep,
  humanReviewStep,
  getApplication,
  getAuditTrail,
  getDecisionHistory,
  getCompliance,
  getHealth,
  getStep1DecisionHistory,
  runGasTownDemo,
  runOccDemo,
  runUpcastingDemo,
  runWhatIfDemo,
} from "./api";

// styles imported globally in main.tsx

type Json = Record<string, any>;

function Badge({ kind, children }: { kind: "good" | "warn" | "bad"; children: React.ReactNode }) {
  return <span className={`badge ${kind}`}>{children}</span>;
}

function pretty(v: any) {
  return JSON.stringify(v, null, 2);
}

function payloadDetail(e: any): string {
  const p = e?.payload;
  if (!p) return "—";
  if (p._truncated && typeof p.preview === "string") {
    const s = p.preview;
    return s.slice(0, 70) + (s.length > 70 ? "..." : "");
  }
  if (p.final_decision) return `final_decision=${p.final_decision}`;
  if (p.recommendation) return `recommendation=${p.recommendation}`;
  if (p.rule_id) return `rule_id=${p.rule_id}`;
  if (p.failure_reason) return `failure_reason=${String(p.failure_reason).slice(0, 60)}${String(p.failure_reason).length > 60 ? "..." : ""}`;
  if (p.approved_by) return `approved_by=${p.approved_by}`;
  if (p.decline_reasons?.length) return `decline_reasons=${String(p.decline_reasons[0]).slice(0, 40)}${String(p.decline_reasons[0]).length > 40 ? "..." : ""}`;
  try {
    const s = JSON.stringify(p);
    return s.slice(0, 70) + (s.length > 70 ? "..." : "");
  } catch {
    return "—";
  }
}

function historyDotKind(eventType: string): "done" | "error" | "" {
  const t = String(eventType || "").toUpperCase();
  if (t.includes("FAILED") || t.includes("DECLINED") || t.includes("BLOCK")) return "error";
  if (
    t.includes("COMPLETED") ||
    t.includes("GENERATED") ||
    t.includes("APPROVED") ||
    t.includes("REQUESTED")
  ) {
    return "done";
  }
  return "";
}

function parseApplicationIdFromQuery(query: string): string | null {
  const s = String(query || "").trim();
  if (!s) return null;
  const direct = s.match(/application\s*id\s*[:=]?\s*["']?([a-zA-Z0-9._-]+)["']?/i);
  if (direct?.[1]) return direct[1];
  const quoted = s.match(/["']([a-zA-Z0-9._-]+)["']/);
  if (quoted?.[1]) return quoted[1];
  return null;
}

export default function App() {
  const [health, setHealth] = useState<any>(null);

  const [applicationId, setApplicationId] = useState("demo-app-001");
  const [companyId, setCompanyId] = useState("COMP-001");
  const [requestedAmountUsd, setRequestedAmountUsd] = useState("50000");
  const [loanPurpose, setLoanPurpose] = useState("equipment");

  const [override, setOverride] = useState(false);
  const [finalDecision, setFinalDecision] = useState("APPROVE");
  const [reviewerId, setReviewerId] = useState("LO-Demo");
  const [overrideReason, setOverrideReason] = useState("Demo override justification");

  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [pipelineProgress, setPipelineProgress] = useState<string>("");
  const [pipelineTimeline, setPipelineTimeline] = useState<
    Array<{ step: string; status: "pending" | "done" | "error"; detail?: string }>
  >([]);

  const [pipelineResult, setPipelineResult] = useState<any>(null);
  const [appSummary, setAppSummary] = useState<Json | null>(null);
  const [complianceNow, setComplianceNow] = useState<Json | null>(null);
  const [complianceAsOf, setComplianceAsOf] = useState<Json | null>(null);
  const [auditTrail, setAuditTrail] = useState<any[] | null>(null);
  const [decisionHistory, setDecisionHistory] = useState<any[] | null>(null);

  const [occResult, setOccResult] = useState<any>(null);
  const [upcastResult, setUpcastResult] = useState<any>(null);
  const [gasTownResult, setGasTownResult] = useState<any>(null);
  const [whatIfResult, setWhatIfResult] = useState<any>(null);
  const [step1Result, setStep1Result] = useState<any>(null);
  const [step1DurationMs, setStep1DurationMs] = useState<number | null>(null);
  const [step1Query, setStep1Query] = useState('Show me the complete decision history of application ID demo-app-001');

  const [asOf, setAsOf] = useState(() => new Date().toISOString());

  function makeNewApplicationId() {
    const v =
      typeof crypto !== "undefined" && "randomUUID" in crypto ? crypto.randomUUID() : Math.random().toString(16).slice(2);
    return `demo-app-${v.slice(0, 8)}`;
  }

  const apiOkBadge = useMemo(() => {
    if (!health) return null;
    const lag = health.projection_lag || {};
    const worst = Object.values(lag).reduce((m: number, v: any) => Math.max(m, Number(v) || 0), 0);
    if (worst > 2000) return <Badge kind="bad">Projection lag high</Badge>;
    if (worst > 500) return <Badge kind="warn">Projection lag medium</Badge>;
    return <Badge kind="good">Projections healthy</Badge>;
  }, [health]);

  async function refreshReadModels(appId: string, { includeAudit = true }: { includeAudit?: boolean } = {}) {
    const summaryP = getApplication(appId);
    const complianceP = getCompliance(appId);
    const complianceAtP = getCompliance(appId, asOf);
    const auditP = includeAudit ? getAuditTrail(appId) : Promise.resolve([]);
    const decisionHistoryP = includeAudit ? getDecisionHistory(appId) : Promise.resolve([]);
    const [summary, compliance, complianceAt, audit, history] = await Promise.all([
      summaryP,
      complianceP,
      complianceAtP,
      auditP,
      decisionHistoryP,
    ]);
    setAppSummary(summary);
    setComplianceNow(compliance);
    setComplianceAsOf(complianceAt);
    setAuditTrail(audit || []);
    setDecisionHistory(history || []);
  }

  async function onHealth() {
    setError(null);
    try {
      const h = await getHealth();
      setHealth(h);
    } catch (e: any) {
      setError(e?.message ?? String(e));
    }
  }

  async function onLoadExistingHistory() {
    setBusy(true);
    setError(null);
    try {
      await refreshReadModels(applicationId, { includeAudit: true });
      setPipelineProgress(`Loaded existing event history for ${applicationId}`);
    } catch (e: any) {
      setError(e?.message ?? String(e));
      setPipelineProgress("");
    } finally {
      setBusy(false);
    }
  }

  async function onRunPipeline() {
    setBusy(true);
    setError(null);
    setPipelineProgress("Starting pipeline...");
    setPipelineTimeline([
      { step: "Submit application", status: "pending" },
      { step: "Process documents", status: "pending" },
      { step: "Credit analysis", status: "pending" },
      { step: "Fraud detection", status: "pending" },
      { step: "Compliance checks", status: "pending" },
      { step: "Generate decision", status: "pending" },
      { step: "Human review", status: "pending" },
    ]);
    try {
      const commonPayload = {
        application_id: applicationId,
        company_id: companyId,
        requested_amount_usd: Number(requestedAmountUsd),
        loan_purpose: loanPurpose,
        submission_channel: "api",
      };

      const setStep = (idx: number, status: "done" | "error", detail?: string) => {
        setPipelineTimeline((prev) =>
          prev.map((it, i) => (i === idx ? { ...it, status, detail } : it)),
        );
      };

      setPipelineProgress("Step 1/6: Submit application");
      await submitApplicationStep(commonPayload);
      setStep(0, "done", `Loan stream: loan-${applicationId}`);
      await refreshReadModels(applicationId, { includeAudit: false });

      setPipelineProgress("Step 2/6: Process documents");
      await processDocumentsStep({ application_id: applicationId, company_id: companyId });
      setStep(1, "done", "Document processing completed");
      await refreshReadModels(applicationId, { includeAudit: false });

      setPipelineProgress("Step 3/6: Credit analysis");
      const creditRes = await creditAnalysisStep({ application_id: applicationId, agent_id: "credit-analysis" });
      const creditSessionId = creditRes.credit_session_id;
      setStep(2, "done", `Credit session: ${creditSessionId} (risk=${creditRes.risk_tier})`);
      await refreshReadModels(applicationId, { includeAudit: false });

      setPipelineProgress("Step 4/6: Fraud detection");
      const fraudRes = await fraudDetectionStep({
        application_id: applicationId,
        company_id: companyId,
        agent_id: "fraud-detection",
      });
      const fraudSessionId = fraudRes.fraud_session_id;
      setStep(3, "done", `Fraud session: ${fraudSessionId} (score=${fraudRes.fraud_score})`);
      await refreshReadModels(applicationId, { includeAudit: false });

      setPipelineProgress("Step 5/6: Compliance checks");
      const complianceRes = await complianceStep({ application_id: applicationId, company_id: companyId, agent_id: "compliance" });
      setStep(4, "done", `Compliance session: ${complianceRes.compliance_session_id} (hard_block=${complianceRes.hard_block})`);
      await refreshReadModels(applicationId, { includeAudit: false });

      setPipelineProgress("Step 6/6: Generate decision");
      const decisionRes = await decisionStep({
        application_id: applicationId,
        credit_session_id: creditSessionId,
        fraud_session_id: fraudSessionId,
        orchestrator_agent_id: "orchestrator",
      });
      setStep(5, "done", `Recommendation=${decisionRes.recommendation} (conf=${Number(decisionRes.confidence).toFixed(2)})`);

      setPipelineResult({
        application_id: applicationId,
        orchestrator_recommendation: decisionRes.recommendation,
        orchestrator_confidence: decisionRes.confidence,
        human_review_written: false,
        agent_sessions: {
          credit: creditSessionId,
          fraud: fraudSessionId,
          compliance: complianceRes.compliance_session_id,
          orchestrator: decisionRes.orchestrator_session_id,
        },
      });

      // Human review is optional, but when enabled we run it now.
      if (true) {
        // Keep the existing UI controls:
        // Always run human review in this demo pipeline.
        setPipelineProgress("Human review: write final decision");
        const finalNorm =
          finalDecision && String(finalDecision).toUpperCase().includes("DECLINE")
            ? "DECLINE"
            : "APPROVE";

        await humanReviewStep({
          application_id: applicationId,
          reviewer_id: reviewerId,
          override,
          final_decision: finalNorm,
          override_reason: override ? overrideReason : null,
        });
        await refreshReadModels(applicationId, { includeAudit: true });

        setPipelineResult((prev: any) => {
          if (!prev) return prev;
          return { ...prev, human_review_written: true };
        });
        setStep(6, "done", `Final decision written by ${reviewerId}`);
      }

      setPipelineProgress("Done.");
    } catch (e: any) {
      setError(e?.message ?? String(e));
      setPipelineProgress("");
      setPipelineTimeline((prev) => {
        const idx = prev.findIndex((x) => x.status === "pending");
        const at = idx === -1 ? prev.length - 1 : idx;
        return prev.map((it, i) => (i === at ? { ...it, status: "error", detail: e?.message ?? String(e) } : it));
      });
    } finally {
      setBusy(false);
    }
  }

  async function onOcc() {
    setBusy(true);
    setError(null);
    try {
      const res = await runOccDemo(applicationId);
      setOccResult(res);
    } catch (e: any) {
      setError(e?.message ?? String(e));
    } finally {
      setBusy(false);
    }
  }

  async function onUpcast() {
    setBusy(true);
    setError(null);
    try {
      const res = await runUpcastingDemo(applicationId);
      setUpcastResult(res);
    } catch (e: any) {
      setError(e?.message ?? String(e));
    } finally {
      setBusy(false);
    }
  }

  async function onGasTown() {
    setBusy(true);
    setError(null);
    try {
      const res = await runGasTownDemo(applicationId);
      setGasTownResult(res);
    } catch (e: any) {
      setError(e?.message ?? String(e));
    } finally {
      setBusy(false);
    }
  }

  async function onWhatIf() {
    setBusy(true);
    setError(null);
    try {
      const res = await runWhatIfDemo(applicationId, "HIGH");
      setWhatIfResult(res);
    } catch (e: any) {
      setError(e?.message ?? String(e));
    } finally {
      setBusy(false);
    }
  }

  async function onStep1() {
    setBusy(true);
    setError(null);
    try {
      const t0 = performance.now();
      const targetApplicationId = parseApplicationIdFromQuery(step1Query) || applicationId;
      if (targetApplicationId !== applicationId) {
        setApplicationId(targetApplicationId);
      }
      const res = await getStep1DecisionHistory(targetApplicationId, 200, 4000);
      setStep1Result(res);
      setStep1DurationMs(Math.round(performance.now() - t0));
    } catch (e: any) {
      setError(e?.message ?? String(e));
      setStep1DurationMs(null);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="container">
      <div className="header">
        <div>
          <div className="title">The Ledger — Demo Dashboard</div>
          <div className="subtitle">
            Backend: <span className="mono">{API_BASE_URL}</span>
          </div>
        </div>
        <div className="row" style={{ justifyContent: "flex-end" }}>
          <button className="btn secondary" onClick={onHealth} disabled={busy}>
            Check Health
          </button>
          {apiOkBadge}
        </div>
      </div>

      {error ? (
        <div className="card" style={{ borderColor: "rgba(255,90,95,0.55)" }}>
          <div className="cardTitle">Error</div>
          <pre>{error}</pre>
        </div>
      ) : null}

      <div className="grid">
        <div className="card">
          <div className="cardTitle">Run Full Demo Pipeline</div>

          <div className="field">
            <div className="label">Application ID</div>
            <input value={applicationId} onChange={(e) => setApplicationId(e.target.value)} />
          </div>

          <div className="row" style={{ marginTop: -2 }}>
            <button className="btn secondary" onClick={() => setApplicationId(makeNewApplicationId())} disabled={busy}>
              New Application ID
            </button>
          </div>

          <div className="field">
            <div className="label">Company ID (from src/data)</div>
            <input value={companyId} onChange={(e) => setCompanyId(e.target.value)} />
          </div>

          <div className="field">
            <div className="label">Requested Amount (USD)</div>
            <input value={requestedAmountUsd} onChange={(e) => setRequestedAmountUsd(e.target.value)} />
          </div>

          <div className="field">
            <div className="label">Loan Purpose</div>
            <input value={loanPurpose} onChange={(e) => setLoanPurpose(e.target.value)} />
          </div>

          <div className="divider" />

          <div className="field">
            <div className="label">Human Review</div>
            <select value={finalDecision} onChange={(e) => setFinalDecision(e.target.value)}>
              <option value="APPROVE">APPROVE</option>
              <option value="DECLINE">DECLINE</option>
            </select>
          </div>

          <div className="field">
            <div className="label">Override (optional)</div>
            <select value={override ? "yes" : "no"} onChange={(e) => setOverride(e.target.value === "yes")}>
              <option value="no">No override</option>
              <option value="yes">Force override</option>
            </select>
          </div>

          {override ? (
            <div className="field">
              <div className="label">Override reason</div>
              <textarea value={overrideReason} onChange={(e) => setOverrideReason(e.target.value)} rows={3} />
            </div>
          ) : null}

          <div className="field">
            <div className="label">Reviewer ID</div>
            <input value={reviewerId} onChange={(e) => setReviewerId(e.target.value)} />
          </div>

          <button className="btn" onClick={onRunPipeline} disabled={busy}>
            {busy ? "Running..." : "Run Full Demo Pipeline"}
          </button>

          <button className="btn secondary" onClick={onLoadExistingHistory} disabled={busy} style={{ marginTop: 8 }}>
            Load Existing Decision History
          </button>

          <div className="hint" style={{ marginTop: 10 }}>
            Use the button above to inspect existing applications by ID (no pipeline run required).
          </div>

          {pipelineProgress ? (
            <div className="hint" style={{ marginTop: 10 }}>
              <span className="mono">{pipelineProgress}</span>
            </div>
          ) : null}

          <div className="divider" />

          <div className="cardTitle" style={{ marginTop: 2 }}>
            TRP1 Demo Steps (Extras)
          </div>
          <div className="hint" style={{ marginBottom: 10 }}>
            These are quick “one-click” demonstrations aligned with your TRP1 checklist.
          </div>

          <div className="row">
            <button className="btn" onClick={onStep1} disabled={busy}>
              Step 1: Decision History + Integrity
            </button>
          </div>
          <div className="field" style={{ marginTop: 8 }}>
            <div className="label">Step 1 Natural Language Query</div>
            <textarea
              value={step1Query}
              onChange={(e) => setStep1Query(e.target.value)}
              rows={2}
              placeholder="Show me the complete decision history of application ID demo-app-001"
            />
          </div>
          <div className="hint" style={{ marginTop: 8, marginBottom: 10 }}>
            Parses "application ID X", loads real loan/compliance/agent streams from Postgres, and runs audit hash-chain verification.
          </div>
          {step1DurationMs !== null ? (
            <div className="hint" style={{ marginTop: -2, marginBottom: 10 }}>
              Step 1 runtime: <span className="mono">{step1DurationMs}ms</span>
              {step1DurationMs < 60000 ? " (under 60s target)" : " (over 60s target)"}
            </div>
          ) : null}

          <div className="row">
            <button className="btn secondary" onClick={onOcc} disabled={busy}>
              Step 2: OCC Double Append
            </button>
          </div>
          {occResult ? (
            <>
              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Step 2 — Concurrency Under Pressure
              </div>
              {Array.isArray(occResult?.attempts) ? (
                <div className="timeline" style={{ marginBottom: 10 }}>
                  {occResult.attempts.map((a: any, idx: number) => (
                    <div key={idx} className="timelineItem">
                      <div className={`timelineDot ${a.phase1 === "ok" || a.phase2 === "retry_ok" ? "done" : "error"}`} />
                      <div className="timelineBody">
                        <div className="timelineLabel">Agent {a.agent_suffix}</div>
                        <div className="timelineDetail">
                          {a.phase1 === "ok"
                            ? "Succeeded on first write (won OCC race)."
                            : "Received OptimisticConcurrencyError on first write."}
                          {a.phase2 === "retry_ok" ? " Retried with latest version and succeeded." : ""}
                          {a.phase2 === "retry_occ" ? " Retried again and still conflicted." : ""}
                        </div>
                      </div>
                    </div>
                  ))}
                </div>
              ) : null}
              <div className="hint" style={{ marginTop: -4 }}>
                Stream <span className="mono">{occResult?.stream_id}</span> • version{" "}
                <span className="mono">{occResult?.collision_expected_version ?? occResult?.initial_version}</span> →{" "}
                <span className="mono">{occResult?.final_version}</span> • final events{" "}
                <span className="mono">{occResult?.final_event_count}</span>
              </div>
            </>
          ) : null}
          <div className="row" style={{ marginTop: 10 }}>
            <button className="btn secondary" onClick={onUpcast} disabled={busy}>
              Step 4: Upcasting + Immutability
            </button>
          </div>
          {upcastResult ? (
            <>
              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Step 4 — Upcasting & Immutability
              </div>
              <div className="row" style={{ marginBottom: 10 }}>
                {upcastResult?.loaded_event_version === 2 ? (
                  <Badge kind="good">Loaded as v2</Badge>
                ) : (
                  <Badge kind="bad">Unexpected loaded version</Badge>
                )}
                {upcastResult?.raw_event_version === 1 ? (
                  <Badge kind="good">Raw row stays v1</Badge>
                ) : (
                  <Badge kind="bad">Raw row changed</Badge>
                )}
              </div>
              <div className="hint">
                Stream <span className="mono">{upcastResult?.stream_id}</span> • raw event version{" "}
                <span className="mono">{upcastResult?.raw_event_version}</span> • loaded event version{" "}
                <span className="mono">{upcastResult?.loaded_event_version}</span>
              </div>
              <div className="row" style={{ gap: 12, marginTop: 10 }}>
                <div style={{ flex: 1 }}>
                  <div className="label" style={{ marginBottom: 8 }}>
                    Raw Stored Payload (DB row)
                  </div>
                  <pre>{pretty(upcastResult?.payload_before ?? {})}</pre>
                </div>
                <div style={{ flex: 1 }}>
                  <div className="label" style={{ marginBottom: 8 }}>
                    Loaded Through Store (Upcasted)
                  </div>
                  <pre>{pretty(upcastResult?.payload_loaded ?? {})}</pre>
                </div>
              </div>
            </>
          ) : null}
          <div className="row" style={{ marginTop: 10 }}>
            <button className="btn secondary" onClick={onGasTown} disabled={busy}>
              Step 5: Gas Town Recovery
            </button>
          </div>
          {gasTownResult ? (
            <>
              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Step 5 — Gas Town Recovery
              </div>
              <div className="row" style={{ marginBottom: 10 }}>
                {gasTownResult?.needs_reconciliation ? (
                  <Badge kind="warn">Crash state reconstructed</Badge>
                ) : (
                  <Badge kind="good">Session healthy</Badge>
                )}
                <span className="pill">
                  <strong>session</strong> {gasTownResult?.session_id || "—"}
                </span>
              </div>
              <div className="hint">
                Status <span className="mono">{gasTownResult?.context_health_status}</span> • pending work{" "}
                <span className="mono">{Array.isArray(gasTownResult?.pending_work) ? gasTownResult.pending_work.length : 0}</span> • tokens{" "}
                <span className="mono">{gasTownResult?.token_estimate_used ?? 0}</span>
              </div>
            </>
          ) : null}
          <div className="row" style={{ marginTop: 10 }}>
            <button className="btn secondary" onClick={onWhatIf} disabled={busy}>
              Step 6: What-If (HIGH)
            </button>
          </div>

          {step1Result ? (
            <>
              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Step 1 — Integrity Verification
              </div>
              <div className="row" style={{ marginBottom: 10 }}>
                {step1Result?.integrity_check?.chain_valid ? (
                  <Badge kind="good">Chain valid</Badge>
                ) : (
                  <Badge kind="bad">Chain broken</Badge>
                )}
                {step1Result?.integrity_check?.tamper_detected ? (
                  <Badge kind="bad">Tamper detected</Badge>
                ) : (
                  <Badge kind="good">No tamper</Badge>
                )}
              </div>
              <pre>
                {pretty({
                  integrity_hash: step1Result?.integrity_check?.integrity_hash,
                  audit_chain_ok: step1Result?.integrity_check?.audit_chain_ok,
                  primary_stream_id: step1Result?.integrity_check?.primary_stream_id,
                })}
              </pre>

              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Loan Stream Events (loan-{applicationId})
              </div>
              <div style={{ maxHeight: 220, overflow: "auto" }}>
                <table className="table">
                  <thead>
                    <tr>
                      <th>pos</th>
                      <th>type</th>
                      <th>v</th>
                      <th>corr</th>
                      <th>cause</th>
                      <th>detail</th>
                    </tr>
                  </thead>
                  <tbody>
                    {(step1Result.loan_events || []).map((e: any, idx: number) => (
                      <tr key={idx}>
                        <td className="mono">{e.stream_position}</td>
                        <td>{e.event_type}</td>
                        <td className="mono">{e.event_version}</td>
                        <td className="mono">{e.correlation_id || "—"}</td>
                        <td className="mono">{e.causation_id || "—"}</td>
                        <td>{payloadDetail(e)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Compliance Stream Events (compliance-{applicationId})
              </div>
              <div style={{ maxHeight: 220, overflow: "auto" }}>
                <table className="table">
                  <thead>
                    <tr>
                      <th>pos</th>
                      <th>type</th>
                      <th>v</th>
                      <th>corr</th>
                      <th>cause</th>
                      <th>detail</th>
                    </tr>
                  </thead>
                  <tbody>
                    {(step1Result.compliance_events || []).map((e: any, idx: number) => (
                      <tr key={idx}>
                        <td className="mono">{e.stream_position}</td>
                        <td>{e.event_type}</td>
                        <td className="mono">{e.event_version}</td>
                        <td className="mono">{e.correlation_id || "—"}</td>
                        <td className="mono">{e.causation_id || "—"}</td>
                        <td>{payloadDetail(e)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              <div className="divider" />
              <div className="label" style={{ marginBottom: 8 }}>
                Contributing Agent Sessions
              </div>
              {(Object.keys(step1Result.agent_events || {}) || []).map((sid: string) => {
                const events = step1Result.agent_events[sid] || [];
                return (
                  <div key={sid} style={{ marginBottom: 14 }}>
                    <div className="hint" style={{ marginBottom: 6 }}>
                      {sid}
                    </div>
                    <div style={{ maxHeight: 220, overflow: "auto" }}>
                      <table className="table">
                        <thead>
                          <tr>
                            <th>pos</th>
                            <th>type</th>
                            <th>v</th>
                            <th>node/tool</th>
                          </tr>
                        </thead>
                        <tbody>
                          {events.map((e: any, idx: number) => {
                            const node = e.payload?.node_name || "";
                            const tool = e.payload?.tool_name || "";
                            const detail = node || tool || e.payload?.tool_output_summary || "";
                            const detailTxt = detail ? String(detail).slice(0, 30) : "—";
                            return (
                              <tr key={idx}>
                                <td className="mono">{e.stream_position}</td>
                                <td>{e.event_type}</td>
                                <td className="mono">{e.event_version}</td>
                                <td>{detailTxt}</td>
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>
                  </div>
                );
              })}
            </>
          ) : null}
        </div>

        <div className="card">
          <div className="cardTitle">Decision History & Compliance</div>

          <div className="row" style={{ marginBottom: 10 }}>
            <span className="pill">
              <strong>Orchestrator</strong> {pipelineResult?.orchestrator_recommendation ?? "—"} (
              {pipelineResult ? Number(pipelineResult.orchestrator_confidence).toFixed(2) : "—"})
            </span>
            <span className="pill">
              <strong>Human review</strong> {pipelineResult?.human_review_written ? "written" : "—"}
            </span>
          </div>

          {pipelineTimeline.length > 0 ? (
            <>
              <div className="divider" />
              <div className="label" style={{ marginBottom: 8, marginTop: 6 }}>
                Pipeline Steps
              </div>
              <div className="timeline">
                {pipelineTimeline.map((it, idx) => (
                  <div key={idx} className="timelineItem">
                    <div className={`timelineDot ${it.status}`} />
                    <div className="timelineBody">
                      <div className="timelineLabel">{it.step}</div>
                      <div className="timelineDetail">
                        {it.status === "done" ? "Completed" : it.status === "error" ? "Failed" : "In progress"}
                        {it.detail ? `: ${it.detail}` : ""}
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            </>
          ) : null}

          <div className="field" style={{ marginBottom: 0 }}>
            <div className="label">Temporal compliance query (as_of)</div>
            <input value={asOf} onChange={(e) => setAsOf(e.target.value)} />
          </div>

          <div className="divider" />

          <div className="row" style={{ justifyContent: "space-between" }}>
            <div style={{ flex: 1 }}>
              <div className="label" style={{ marginBottom: 8 }}>
                Application Summary (projection)
              </div>
              <pre>{appSummary ? pretty(appSummary) : "Run pipeline to load application_summary projection."}</pre>
            </div>
          </div>

          <div className="divider" />

          <div className="row" style={{ gap: 12 }}>
            <div style={{ flex: 1 }}>
              <div className="label" style={{ marginBottom: 8 }}>
                Compliance (current)
              </div>
              <pre>{complianceNow ? pretty(complianceNow) : "—"}</pre>
            </div>
            <div style={{ flex: 1 }}>
              <div className="label" style={{ marginBottom: 8 }}>
                Compliance (as_of)
              </div>
              <pre>{complianceAsOf ? pretty(complianceAsOf) : "—"}</pre>
            </div>
          </div>

          <div className="divider" />

          <div className="label" style={{ marginBottom: 8 }}>
            Decision History (application_id timeline across streams)
          </div>
          <div style={{ maxHeight: 360, overflow: "auto" }}>
            {(!decisionHistory || decisionHistory.length === 0) ? (
              <div className="hint">Run pipeline or click "Load Existing Decision History".</div>
            ) : (
              <div className="timeline">
                {decisionHistory.map((e, idx) => (
                  <div key={idx} className="timelineItem">
                    <div className={`timelineDot ${historyDotKind(e.event_type)}`} />
                    <div className="timelineBody">
                      <div className="timelineLabel">{e.event_type}</div>
                      <div className="timelineDetail">
                        <span className="mono">{String(e.recorded_at).slice(0, 19)}</span>
                        {" • "}
                        <span className="mono">{e.stream_id}</span>
                        {" • global# "}
                        <span className="mono">{e.global_position}</span>
                        {" • v"}
                        <span className="mono">{e.event_version}</span>
                        <br />
                        {payloadDetail(e)}
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>

          <div className="divider" />

          <div className="label" style={{ marginBottom: 8 }}>
            Loan Stream Audit Trail
          </div>
          <div style={{ maxHeight: 320, overflow: "auto" }}>
            <table className="table">
              <thead>
                <tr>
                  <th>pos</th>
                  <th>type</th>
                  <th>event_version</th>
                  <th>recorded_at</th>
                </tr>
              </thead>
              <tbody>
                {(auditTrail || []).map((e, idx) => (
                  <tr key={idx}>
                    <td className="mono">{e.stream_position}</td>
                    <td>{e.event_type}</td>
                    <td className="mono">{e.event_version}</td>
                    <td className="mono">{String(e.recorded_at).slice(0, 19)}</td>
                  </tr>
                ))}
                {(!auditTrail || auditTrail.length === 0) ? (
                  <tr>
                    <td colSpan={4} style={{ color: "rgba(255,255,255,0.6)" }}>
                      Run pipeline to load audit trail.
                    </td>
                  </tr>
                ) : null}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      {/* <div className="grid" style={{ marginTop: 14 }}> */}
        {/* <div className="card" style={{ gridColumn: "1 / span 2" }}>
          <div className="cardTitle">What to say (30s script)</div>
          <div className="hint" style={{ marginBottom: 12 }}>
            1) “Everything is append-only events in Postgres.”<br />
            2) “Aggregates enforce business rules before appending.”<br />
            3) “Projections are rebuilt asynchronously for fast reads.”<br />
            4) “We can time-travel compliance + verify integrity hashes.”
          </div>
          <pre>
            {`Try it:
• Run Full Demo Pipeline
• Then click OCC / Upcasting / Gas Town / What-If`}
          </pre>
        </div> */}
      {/* </div> */}
    </div>
  );
}

