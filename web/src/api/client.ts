export type SignalStatus =
  | 'CANDIDATE'
  | 'INVESTIGATING'
  | 'NOTIFIED'
  | 'SUPPRESSED'
  | 'INCONCLUSIVE'
  | 'EVALUATED'

export interface ApiClaim {
  claim: string
  evidence_refs: string[]
}

export interface DataFreshness {
  as_of: string
  latest_observed_at: string
  oldest_component_observed_at: string
  age_seconds: number
  is_stale: boolean
  threshold_seconds: number
}

export interface SignalListItem {
  id: string
  instrument: string
  status: SignalStatus
  validation_status: string
  validation_warning: string | null
  summary: string
  score: number
  window_start: string
  window_end: string
  created_at: string
  evidence_url: string
}

export interface SignalListResponse {
  items: SignalListItem[]
  next_cursor: string | null
}

export interface SignalDetailResponse {
  id: string
  instrument: string
  status: SignalStatus
  pending: boolean
  validation_status: string
  validation_warning: string | null
  summary: string
  rule_version: string
  window_start: string
  window_end: string
  confirmed_facts: ApiClaim[]
  supporting_evidence: ApiClaim[]
  counter_evidence: ApiClaim[]
  unknowns: string[]
  explanation: string
  confidence: number | null
  next_conditions: string[]
  data_freshness: DataFreshness
  disclaimer: string
  evidence_url: string
  outcome: {
    evaluated_at: string
    evaluation_due_at: string
    direction: 'UP' | 'DOWN' | 'FLAT'
    realized_return_pct: string
    max_abs_move_pct: string
    evidence_status: 'PENDING' | 'RECORDED'
    evidence_ref: string | null
  } | null
}

export interface EvidenceReference {
  entity_id: string
  kind: 'Observation' | 'DerivedFeature' | 'RuleCondition' | 'SignalCandidate' | 'AgentDecision' | 'Outcome' | 'UserFeedback'
  occurred_at: string
  content_hash: string
  source: string | null
  formula_version: string | null
  rule_version: string | null
  agent_decision: string | null
  metadata: Record<string, unknown>
}

export interface EvidenceRelation {
  relation_type: string
  subject_id: string
  object_id: string
}

export interface SignalEvidenceResponse {
  root_ref: EvidenceReference
  root_refs: EvidenceReference[]
  references: EvidenceReference[]
  relations: EvidenceRelation[]
  integrity: { valid: boolean; checked_entries: number }
}

export type FeedbackType = 'VALUABLE' | 'NOISE' | 'EXPLANATION_ERROR'

export interface FeedbackResponse {
  id: string
  signal_id: string
  feedback_type: FeedbackType
  comment: string | null
  created_at: string
  evidence_status: 'PENDING' | 'RECORDED'
  evidence_ref: string | null
}

export class ApiError extends Error {
  readonly status: number
  readonly code: string

  constructor(
    status: number,
    code: string,
    message: string,
  ) {
    super(message)
    this.status = status
    this.code = code
  }
}

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...init?.headers },
  })
  if (!response.ok) {
    // FastAPI 的稳定错误码决定前端 fail-closed 文案，响应体异常时退回通用错误。
    const body = await response.json().catch(() => null) as {
      detail?: { code?: string; message?: string }
    } | null
    throw new ApiError(
      response.status,
      body?.detail?.code ?? 'HTTP_ERROR',
      body?.detail?.message ?? '请求失败，请稍后重试',
    )
  }
  return response.json() as Promise<T>
}

export const signalApi = {
  list: (cursor?: string | null) => request<SignalListResponse>(
    cursor ? `/api/signals?cursor=${encodeURIComponent(cursor)}` : '/api/signals',
  ),
  detail: (signalId: string) => request<SignalDetailResponse>(`/api/signals/${signalId}`),
  evidence: (evidenceUrl: string) => request<SignalEvidenceResponse>(evidenceUrl),
  submitFeedback: (signalId: string, feedbackType: FeedbackType) =>
    request<FeedbackResponse>(`/api/signals/${signalId}/feedback`, {
      method: 'POST',
      body: JSON.stringify({ feedback_type: feedbackType, comment: null }),
    }),
}
