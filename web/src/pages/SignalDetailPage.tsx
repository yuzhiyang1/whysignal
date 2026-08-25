import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { ApiError, signalApi, type ApiClaim, type SignalStatus } from '../api/client'
import EvidenceTimeline from '../components/EvidenceTimeline'
import FeedbackButtons from '../components/FeedbackButtons'

const statusLabels: Record<SignalStatus, string> = {
  CANDIDATE: '候选',
  INVESTIGATING: '调查中',
  NOTIFIED: '已通知',
  SUPPRESSED: '已抑制',
  INCONCLUSIVE: '结论不足',
  EVALUATED: '已复核',
}

function ClaimSection({
  title,
  label,
  items,
  tone,
}: {
  title: string
  label: string
  items: ApiClaim[]
  tone: string
}) {
  return (
    <section className={`claim-section claim-section--${tone}`} aria-label={label}>
      <h2>{title}</h2>
      {items.length === 0 ? <p className="empty-copy">暂无记录</p> : (
        <ul>
          {items.map((item) => (
            <li key={`${item.claim}-${item.evidence_refs.join()}`}>
              <p>{item.claim}</p>
              <p className="citation">依据 {item.evidence_refs.length} 条 · {item.evidence_refs.map((ref) => ref.split(':').at(-1)?.slice(0, 8)).join(', ')}</p>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

function detailErrorMessage(error: Error) {
  if (error instanceof ApiError && error.code === 'SIGNAL_SNAPSHOT_INVALID') {
    return '信号依据快照损坏或不完整，已停止展示结论。'
  }
  return '网络请求失败，暂时无法读取这份调查档案。'
}

function evidenceErrorMessage(error: Error) {
  if (error instanceof ApiError && error.code === 'EVIDENCE_INTEGRITY_FAILED') {
    return '证据完整性校验失败。为避免展示被篡改的依据，时间线已关闭。'
  }
  if (error instanceof ApiError && error.code === 'EVIDENCE_NOT_READY') {
    return '证据仍在整理，时间线暂未就绪。'
  }
  return '证据时间线暂时不可用，请稍后重试。'
}

export default function SignalDetailPage() {
  const { signalId = '' } = useParams()
  const [evidenceExpanded, setEvidenceExpanded] = useState(false)
  const detail = useQuery({
    queryKey: ['signal', signalId],
    queryFn: () => signalApi.detail(signalId),
    enabled: Boolean(signalId),
  })
  const evidence = useQuery({
    queryKey: ['signal-evidence', signalId],
    queryFn: () => signalApi.evidence(detail.data!.evidence_url),
    enabled: evidenceExpanded && Boolean(detail.data),
    // 信号证据由 content hash 标识，同一详情页内收起再展开无需重复校验请求。
    staleTime: Number.POSITIVE_INFINITY,
  })

  if (detail.isPending) {
    return <main className="workspace"><p className="page-state" role="status">正在展开调查档案…</p></main>
  }
  if (detail.isError) {
    return <main className="workspace"><p className="page-state page-state--error" role="alert">{detailErrorMessage(detail.error)}</p></main>
  }

  const signal = detail.data
  return (
    <main className="workspace detail-page">
      <nav className="back-nav" aria-label="页面导航"><Link to="/">← 返回信号列表</Link></nav>
      <header className="detail-hero">
        <div className="signal-card__meta">
          <span className={`status status--${signal.status.toLowerCase()}`}><span aria-hidden="true">●</span> {statusLabels[signal.status]}</span>
          <span>{signal.instrument}</span>
        </div>
        <p className="eyebrow">调查编号 {signal.id.slice(0, 8)}</p>
        <h1>{signal.summary}</h1>
        <p className="detail-hero__explanation">{signal.explanation}</p>
        {signal.validation_warning && <p className="validation-warning">⚠ {signal.validation_warning}</p>}
        <p className="disclaimer">非投资建议 · {signal.disclaimer}</p>
      </header>

      {signal.pending && (
        <section className="pending-banner" role="status">
          <h2>调查仍在进行</h2>
          <p>当前内容不是终态结论。系统完成调查后会补充事实、反向证据和置信度。</p>
        </section>
      )}

      <section className="detail-metrics" aria-label="调查元数据">
        <div><span>置信度</span><strong>{signal.confidence == null ? '待调查' : `${Math.round(signal.confidence * 100)}%`}</strong></div>
        <div><span>数据新鲜度</span><strong>{signal.data_freshness.is_stale ? '已过期' : '新鲜'}</strong><small>{Math.round(signal.data_freshness.age_seconds)} 秒 / 阈值 {Math.round(signal.data_freshness.threshold_seconds)} 秒</small></div>
        <div><span>规则版本</span><strong>{signal.rule_version}</strong></div>
      </section>

      <div className="claim-grid">
        <ClaimSection title="已确认事实" label="已确认事实" items={signal.confirmed_facts} tone="facts" />
        <ClaimSection title="支持证据" label="支持证据" items={signal.supporting_evidence} tone="support" />
        <ClaimSection title="反向证据" label="反向证据" items={signal.counter_evidence} tone="counter" />
        <section className="claim-section claim-section--unknown" aria-label="未知项">
          <h2>未知项</h2>
          <ul>{signal.unknowns.map((item) => <li key={item}>{item}</li>)}</ul>
        </section>
      </div>

      <section className="next-conditions">
        <h2>下一步观察条件</h2>
        <ul>{signal.next_conditions.map((condition) => <li key={condition}>{condition}</li>)}</ul>
      </section>

      {signal.outcome && (
        <section className="claim-section claim-section--facts" aria-label="事后结果">
          <h2>事后结果</h2>
          <p>实际方向：{signal.outcome.direction}</p>
          <p>窗口收益变动：{signal.outcome.realized_return_pct}% · 最大绝对波动：{signal.outcome.max_abs_move_pct}%</p>
          <p>证据状态：{signal.outcome.evidence_status === 'RECORDED' ? '已记录' : '恢复中'}</p>
        </section>
      )}

      <button className="evidence-toggle" type="button" aria-expanded={evidenceExpanded} onClick={() => setEvidenceExpanded((value) => !value)}>
        {evidenceExpanded ? '收起证据时间线' : '展开证据时间线'}
      </button>
      {evidenceExpanded && evidence.isPending && <p className="page-state" role="status">正在校验证据完整性…</p>}
      {evidenceExpanded && evidence.isError && <p className="page-state page-state--error" role="alert">{evidenceErrorMessage(evidence.error)}</p>}
      {evidenceExpanded && evidence.data && (
        <EvidenceTimeline evidence={evidence.data} ruleVersion={signal.rule_version} />
      )}
      <FeedbackButtons signalId={signal.id} />
    </main>
  )
}
