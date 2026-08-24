import type { SignalEvidenceResponse } from '../api/client'

const kindLabels: Record<SignalEvidenceResponse['references'][number]['kind'], string> = {
  Observation: '原始观测',
  DerivedFeature: '派生特征',
  RuleCondition: '规则条件',
  SignalCandidate: '信号候选',
  AgentDecision: 'Agent decision',
  Outcome: '事后结果',
  UserFeedback: '用户反馈',
}

const dateFormatter = new Intl.DateTimeFormat('zh-CN', {
  dateStyle: 'short',
  timeStyle: 'medium',
  timeZone: 'Asia/Shanghai',
})

export default function EvidenceTimeline({
  evidence,
  ruleVersion,
}: {
  evidence: SignalEvidenceResponse
  ruleVersion: string
}) {
  const ordered = [...evidence.references].sort(
    // 后端不承诺 references 的顺序，界面固定按真实观察时间组织调查过程。
    (left, right) => new Date(left.occurred_at).getTime() - new Date(right.occurred_at).getTime(),
  )

  return (
    <section className="evidence-panel" aria-label="证据时间线">
      <div className="evidence-panel__header">
        <h2>证据时间线</h2>
        <span className="integrity-badge">✓ 完整性校验通过 · {evidence.integrity.checked_entries} 条</span>
      </div>
      <p className="contract-note">
        当前信号规则版本：{ruleVersion} · 以下字段来自已校验的持久化依据
      </p>
      <ol className="evidence-timeline">
        {ordered.map((reference) => (
          <li key={reference.entity_id}>
            <div className="evidence-timeline__marker" aria-hidden="true" />
            <div>
              <p className="evidence-timeline__kind">类型：{kindLabels[reference.kind]}</p>
              <p>来源：{reference.source ?? '来源未记录'}</p>
              <p>派生公式：{reference.formula_version ?? '无派生公式'}</p>
              {reference.rule_version && <p>规则版本：{reference.rule_version}</p>}
              {reference.agent_decision && <p>Agent decision：{reference.agent_decision}</p>}
              {reference.kind === 'Outcome' && (
                <p>实际方向：{String(reference.metadata.direction ?? '未知')} · 收益变动：{String(reference.metadata.realized_return_pct ?? '未知')}%</p>
              )}
              {reference.kind === 'UserFeedback' && (
                <p>反馈：{String(reference.metadata.feedback_type ?? '未知')} · {String(reference.metadata.comment ?? '未填写评论')}</p>
              )}
              <time dateTime={reference.occurred_at}>{dateFormatter.format(new Date(reference.occurred_at))}</time>
              <code title={reference.entity_id}>{reference.entity_id}</code>
              <p className="hash">SHA-256 {reference.content_hash.slice(0, 12)}…</p>
            </div>
          </li>
        ))}
      </ol>
    </section>
  )
}
