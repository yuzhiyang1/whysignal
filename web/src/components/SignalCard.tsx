import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router-dom'

import { signalApi, type SignalListItem, type SignalStatus } from '../api/client'

const statusLabels: Record<SignalStatus, string> = {
  CANDIDATE: '候选',
  INVESTIGATING: '调查中',
  NOTIFIED: '已通知',
  SUPPRESSED: '已抑制',
  INCONCLUSIVE: '结论不足',
  EVALUATED: '已复核',
}

const dateFormatter = new Intl.DateTimeFormat('zh-CN', {
  dateStyle: 'medium',
  timeStyle: 'short',
  timeZone: 'Asia/Shanghai',
})

function formatSeconds(seconds: number) {
  return seconds < 60 ? `${Math.round(seconds)} 秒` : `${Math.round(seconds / 60)} 分钟`
}

export default function SignalCard({ signal }: { signal: SignalListItem }) {
  // 列表契约只有规则评分；新鲜度和调查置信度必须从详情接口读取，不能互相冒充。
  const detail = useQuery({
    queryKey: ['signal', signal.id],
    queryFn: () => signalApi.detail(signal.id),
  })

  return (
    <article className="signal-card">
      <div className="signal-card__meta">
        <span className={`status status--${signal.status.toLowerCase()}`}>
          <span aria-hidden="true">●</span> {statusLabels[signal.status]}
        </span>
        <time dateTime={signal.window_end}>{dateFormatter.format(new Date(signal.window_end))}</time>
      </div>
      <p className="signal-card__instrument">{signal.instrument}</p>
      <h2><Link to={`/signals/${signal.id}`}>{signal.summary}</Link></h2>
      {signal.validation_warning && <p className="validation-warning">⚠ {signal.validation_warning}</p>}
      <dl className="signal-card__metrics">
        <div><dt>规则评分</dt><dd>{Math.round(signal.score * 100)}%</dd></div>
        <div>
          <dt>数据新鲜度</dt>
          <dd>
            {detail.isPending && '读取中…'}
            {detail.isError && '详情暂不可用'}
            {detail.data && `${detail.data.data_freshness.is_stale ? '已过期' : '新鲜'} · ${formatSeconds(detail.data.data_freshness.age_seconds)}`}
          </dd>
        </div>
        <div>
          <dt>调查置信度</dt>
          <dd>
            {detail.isPending && '读取中…'}
            {detail.isError && '置信度不可用'}
            {detail.data?.confidence != null && `置信度 ${Math.round(detail.data.confidence * 100)}%`}
            {detail.data?.confidence == null && detail.data?.pending && detail.data.status === 'INVESTIGATING' && '待调查'}
            {detail.data?.confidence == null && detail.data && detail.data.status !== 'INVESTIGATING' && '置信度不可用'}
          </dd>
        </div>
      </dl>
    </article>
  )
}
