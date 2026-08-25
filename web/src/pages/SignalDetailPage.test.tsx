import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'

import SignalDetailPage from './SignalDetailPage'

const signalId = 'fd4d8158-a686-4be6-89e6-e8511133cd3b'
const observationRef = `whysignal:observation:${'1'.repeat(64)}`
const featureRef = `whysignal:derivedfeature:${'2'.repeat(64)}`
const decisionRef = `whysignal:agentdecision:${'3'.repeat(64)}`
const outcomeRef = `whysignal:outcome:${'4'.repeat(64)}`
const feedbackRef = `whysignal:userfeedback:${'5'.repeat(64)}`

function response(body: object, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[`/signals/${signalId}`]}>
        <Routes>
          <Route path="/signals/:signalId" element={<SignalDetailPage />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

describe('SignalDetailPage', () => {
  afterEach(() => vi.unstubAllGlobals())

  it('分区展示调查结果，并从引用展开按时间排序的真实依据', async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === `/api/signals/${signalId}`) {
        return response({
          id: signalId,
          instrument: 'BTC-USDT-SWAP',
          status: 'INCONCLUSIVE',
          pending: false,
          validation_status: 'UNVALIDATED_DEMO_DEFAULT',
          validation_warning: '演示阈值，未经历史验证',
          summary: '空头拥挤信号仍需观察',
          rule_version: 'short_crowding.v1',
          window_start: '2026-08-24T09:30:00Z',
          window_end: '2026-08-24T10:00:00Z',
          confirmed_facts: [{ claim: '未平仓量上升。', evidence_refs: [observationRef] }],
          supporting_evidence: [{ claim: '资金费率转负。', evidence_refs: [featureRef] }],
          counter_evidence: [{ claim: '价格尚未下跌。', evidence_refs: [observationRef] }],
          unknowns: ['外部事件影响未知。'],
          explanation: '证据相互冲突，暂不下定论。',
          confidence: 0.61,
          next_conditions: ['等待价格确认。'],
          data_freshness: {
            as_of: '2026-08-24T10:00:00Z',
            latest_observed_at: '2026-08-24T09:59:50Z',
            oldest_component_observed_at: '2026-08-24T09:59:40Z',
            age_seconds: 10,
            is_stale: false,
            threshold_seconds: 120,
          },
          disclaimer: '仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。',
          evidence_url: `/api/signals/${signalId}/evidence`,
        })
      }
      if (url === `/api/signals/${signalId}/evidence`) {
        return response({
          root_ref: {
            entity_id: decisionRef,
            kind: 'AgentDecision',
            occurred_at: '2026-08-24T10:00:00Z',
            content_hash: 'c'.repeat(64),
            source: 'whysignal:agent-decision',
            formula_version: null,
            rule_version: 'short_crowding.v1',
            agent_decision: 'INCONCLUSIVE',
          },
          references: [
            {
              entity_id: decisionRef,
              kind: 'AgentDecision',
              occurred_at: '2026-08-24T10:00:00Z',
              content_hash: 'c'.repeat(64),
              source: 'whysignal:agent-decision',
              formula_version: null,
              rule_version: 'short_crowding.v1',
              agent_decision: 'INCONCLUSIVE',
            },
            {
              entity_id: featureRef,
              kind: 'DerivedFeature',
              occurred_at: '2026-08-24T09:59:55Z',
              content_hash: 'b'.repeat(64),
              source: 'whysignal:derived-feature',
              formula_version: 'feature-formula.v1',
              rule_version: null,
              agent_decision: null,
            },
            {
              entity_id: observationRef,
              kind: 'Observation',
              occurred_at: '2026-08-24T09:59:40Z',
              content_hash: 'a'.repeat(64),
              source: 'okx-public-api',
              formula_version: null,
              rule_version: null,
              agent_decision: null,
            },
            {
              entity_id: outcomeRef,
              kind: 'Outcome',
              occurred_at: '2026-08-24T10:25:00Z',
              content_hash: 'd'.repeat(64),
              source: 'whysignal:signal-outcome',
              formula_version: null,
              rule_version: 'short_crowding.v1',
              agent_decision: null,
              metadata: { direction: 'DOWN', realized_return_pct: '-1.4925' },
            },
            {
              entity_id: feedbackRef,
              kind: 'UserFeedback',
              occurred_at: '2026-08-24T10:26:00Z',
              content_hash: 'e'.repeat(64),
              source: 'whysignal:user-feedback',
              formula_version: null,
              rule_version: 'short_crowding.v1',
              agent_decision: null,
              metadata: { feedback_type: 'VALUABLE', comment: '证据链清晰' },
            },
          ],
          relations: [
            { relation_type: 'used', subject_id: decisionRef, object_id: observationRef },
          ],
          integrity: { valid: true, checked_entries: 5 },
        })
      }
      throw new Error(`unexpected request: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const user = userEvent.setup()

    renderPage()

    expect(await screen.findByRole('heading', { name: '已确认事实' })).toBeInTheDocument()
    expect(within(screen.getByLabelText('已确认事实')).getByText('未平仓量上升。')).toBeInTheDocument()
    expect(within(screen.getByLabelText('支持证据')).getByText('资金费率转负。')).toBeInTheDocument()
    expect(within(screen.getByLabelText('反向证据')).getByText('价格尚未下跌。')).toBeInTheDocument()
    expect(within(screen.getByLabelText('未知项')).getByText('外部事件影响未知。')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /展开证据时间线/ }))

    const timeline = await screen.findByLabelText('证据时间线')
    const entries = within(timeline).getAllByRole('listitem')
    expect(entries[0]).toHaveTextContent('来源：okx-public-api')
    expect(entries[0]).toHaveTextContent('派生公式：无派生公式')
    expect(entries[1]).toHaveTextContent('来源：whysignal:derived-feature')
    expect(entries[1]).toHaveTextContent('派生公式：feature-formula.v1')
    expect(entries[2]).toHaveTextContent('来源：whysignal:agent-decision')
    expect(entries[2]).toHaveTextContent('规则版本：short_crowding.v1')
    expect(entries[2]).toHaveTextContent('Agent decision：INCONCLUSIVE')
    expect(entries[3]).toHaveTextContent('类型：事后结果')
    expect(entries[3]).toHaveTextContent('实际方向：DOWN · 收益变动：-1.4925%')
    expect(entries[4]).toHaveTextContent('类型：用户反馈')
    expect(entries[4]).toHaveTextContent('反馈：VALUABLE · 证据链清晰')
    expect(timeline).not.toHaveTextContent('API 未公开')
    expect(timeline).toHaveTextContent('完整性校验通过 · 5 条')

    await user.click(screen.getByRole('button', { name: '收起证据时间线' }))
    expect(screen.queryByLabelText('证据时间线')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: '展开证据时间线' }))
    expect(await screen.findByLabelText('证据时间线')).toBeInTheDocument()
    expect(fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/evidence'))).toHaveLength(1)
  })

  it('pending 信号明确说明不是终态结论', async () => {
    const fetchMock = vi.fn(async () => response({
      id: signalId,
      instrument: 'BTC-USDT-SWAP',
      status: 'INVESTIGATING',
      pending: true,
      validation_status: 'UNVALIDATED_DEMO_DEFAULT',
      validation_warning: '演示阈值，未经历史验证',
      summary: '调查中的异常',
      rule_version: 'short_crowding.v1',
      window_start: '2026-08-24T09:30:00Z',
      window_end: '2026-08-24T10:00:00Z',
      confirmed_facts: [], supporting_evidence: [], counter_evidence: [],
      unknowns: ['调查仍在进行，尚无终态结论'],
      explanation: '调查处理中', confidence: null,
      next_conditions: ['等待调查完成'],
      data_freshness: {
        as_of: '2026-08-24T10:00:00Z', latest_observed_at: '2026-08-24T09:59:50Z',
        oldest_component_observed_at: '2026-08-24T09:59:40Z', age_seconds: 10,
        is_stale: false, threshold_seconds: 120,
      },
      disclaimer: '仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。',
      evidence_url: `/api/signals/${signalId}/evidence`,
    }))
    vi.stubGlobal('fetch', fetchMock)
    renderPage()
    expect(await screen.findByRole('heading', { name: '调查仍在进行' })).toBeInTheDocument()
    expect(screen.getByText(/不是终态结论/)).toBeInTheDocument()
    expect(screen.getByText('待调查')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('损坏快照 fail-closed，不渲染调查结论', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => response({
      detail: { code: 'SIGNAL_SNAPSHOT_INVALID', message: '信号依据快照不可用' },
    }, 409)))
    renderPage()
    expect(await screen.findByRole('alert')).toHaveTextContent('快照损坏或不完整')
    expect(screen.queryByRole('heading', { name: '已确认事实' })).not.toBeInTheDocument()
  })

  it('证据完整性失败时关闭时间线并说明原因', async () => {
    const user = userEvent.setup()
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input).endsWith('/evidence')) {
        return response({
          detail: { code: 'EVIDENCE_INTEGRITY_FAILED', message: '信号依据完整性校验失败' },
        }, 409)
      }
      return response({
        id: signalId, instrument: 'BTC-USDT-SWAP', status: 'NOTIFIED', pending: false,
        validation_status: 'UNVALIDATED_DEMO_DEFAULT', validation_warning: '演示阈值，未经历史验证',
        summary: '待校验证据', rule_version: 'short_crowding.v1',
        window_start: '2026-08-24T09:30:00Z', window_end: '2026-08-24T10:00:00Z',
        confirmed_facts: [], supporting_evidence: [], counter_evidence: [], unknowns: [],
        explanation: '等待证据展开。', confidence: 0.6, next_conditions: [],
        data_freshness: {
          as_of: '2026-08-24T10:00:00Z', latest_observed_at: '2026-08-24T09:59:50Z',
          oldest_component_observed_at: '2026-08-24T09:59:40Z', age_seconds: 10,
          is_stale: false, threshold_seconds: 120,
        },
        disclaimer: '仅用于信息研究与风险观察，不构成投资建议，也不提供自动交易能力。',
        evidence_url: `/api/signals/${signalId}/evidence`,
      })
    }))
    renderPage()
    await user.click(await screen.findByRole('button', { name: /展开证据时间线/ }))
    expect(await screen.findByRole('alert')).toHaveTextContent('证据完整性校验失败')
    expect(screen.queryByLabelText('证据时间线')).not.toBeInTheDocument()
  })
})
