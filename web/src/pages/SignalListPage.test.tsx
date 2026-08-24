import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'

import SignalListPage from './SignalListPage'

const signalId = 'fd4d8158-a686-4be6-89e6-e8511133cd3b'

function jsonResponse(body: object, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })
}

function renderPage() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <SignalListPage />
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

describe('SignalListPage', () => {
  afterEach(() => vi.unstubAllGlobals())

  it('显示状态、时间、新鲜度、置信度、验证警告和非投资建议', async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === '/api/signals') {
        return jsonResponse({
          items: [
            {
              id: signalId,
              instrument: 'BTC-USDT-SWAP',
              status: 'NOTIFIED',
              validation_status: 'UNVALIDATED_DEMO_DEFAULT',
              validation_warning: '演示阈值，未经历史验证',
              summary: '空头拥挤度快速上升',
              score: 0.86,
              window_start: '2026-08-24T09:30:00Z',
              window_end: '2026-08-24T10:00:00Z',
              created_at: '2026-08-24T10:00:05Z',
              evidence_url: `/api/signals/${signalId}/evidence`,
            },
          ],
          next_cursor: null,
        })
      }
      if (url === `/api/signals/${signalId}`) {
        return jsonResponse({
          id: signalId,
          instrument: 'BTC-USDT-SWAP',
          status: 'NOTIFIED',
          pending: false,
          validation_status: 'UNVALIDATED_DEMO_DEFAULT',
          validation_warning: '演示阈值，未经历史验证',
          summary: '空头拥挤度快速上升',
          rule_version: 'short_crowding.v1',
          window_start: '2026-08-24T09:30:00Z',
          window_end: '2026-08-24T10:00:00Z',
          confirmed_facts: [],
          supporting_evidence: [],
          counter_evidence: [],
          unknowns: [],
          explanation: '多项指标形成支持。',
          confidence: 0.78,
          next_conditions: [],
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
      return jsonResponse({ detail: { code: 'NOT_FOUND' } }, 404)
    })
    vi.stubGlobal('fetch', fetchMock)

    renderPage()

    expect(await screen.findByText('已通知')).toBeInTheDocument()
    expect(screen.getByText(/2026/)).toBeInTheDocument()
    expect(await screen.findByText('新鲜 · 10 秒')).toBeInTheDocument()
    expect(screen.getByText('置信度 78%')).toBeInTheDocument()
    expect(screen.getByText(/演示阈值，未经历史验证/)).toBeInTheDocument()
    expect(screen.getByText(/非投资建议/)).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(`/api/signals/${signalId}`, expect.anything())
  })

  it('为空列表提供明确说明', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => jsonResponse({ items: [], next_cursor: null })))
    renderPage()
    expect(await screen.findByText(/当前没有信号/)).toBeInTheDocument()
  })

  it('网络失败时不显示空态，而是给出可理解的错误', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => { throw new TypeError('network offline') }))
    renderPage()
    expect(await screen.findByRole('alert')).toHaveTextContent('网络请求失败')
    expect(screen.queryByText(/当前没有信号/)).not.toBeInTheDocument()
  })

  it('使用服务端游标继续加载后续档案', async () => {
    const firstId = '00000000-0000-0000-0000-000000000001'
    const secondId = '00000000-0000-0000-0000-000000000002'
    const listItem = (id: string, summary: string) => ({
      id, instrument: 'BTC-USDT-SWAP', status: 'CANDIDATE',
      validation_status: 'UNVALIDATED_DEMO_DEFAULT', validation_warning: '演示阈值，未经历史验证',
      summary, score: 0.5, window_start: '2026-08-24T09:30:00Z',
      window_end: '2026-08-24T10:00:00Z', created_at: '2026-08-24T10:00:05Z',
      evidence_url: `/api/signals/${id}/evidence`,
    })
    const detail = (id: string) => ({
      ...listItem(id, 'detail'), pending: true, rule_version: 'short_crowding.v1',
      confirmed_facts: [], supporting_evidence: [], counter_evidence: [], unknowns: [],
      explanation: '调查处理中', confidence: null, next_conditions: [],
      data_freshness: {
        as_of: '2026-08-24T10:00:00Z', latest_observed_at: '2026-08-24T09:59:50Z',
        oldest_component_observed_at: '2026-08-24T09:59:40Z', age_seconds: 10,
        is_stale: false, threshold_seconds: 120,
      },
      disclaimer: '不构成投资建议',
    })
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === '/api/signals') return jsonResponse({ items: [listItem(firstId, '第一页')], next_cursor: 'signed-cursor' })
      if (url === '/api/signals?cursor=signed-cursor') return jsonResponse({ items: [listItem(secondId, '第二页')], next_cursor: null })
      if (url.includes(firstId)) return jsonResponse(detail(firstId))
      if (url.includes(secondId)) return jsonResponse(detail(secondId))
      throw new Error(`unexpected ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const user = userEvent.setup()
    renderPage()
    expect(await screen.findByText('第一页')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: '加载更多档案' }))
    expect(await screen.findByText('第二页')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: '加载更多档案' })).not.toBeInTheDocument()
  })

  it('按真实 API payload 显示 EVALUATED 已复核状态', async () => {
    const evaluatedId = '00000000-0000-0000-0000-000000000003'
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/signals') {
        return jsonResponse({
          items: [{
            id: evaluatedId, instrument: 'BTC-USDT-SWAP', status: 'EVALUATED',
            validation_status: 'UNVALIDATED_DEMO_DEFAULT', validation_warning: '演示阈值，未经历史验证',
            summary: '已完成复核的信号', score: 0.5,
            window_start: '2026-08-24T09:30:00Z', window_end: '2026-08-24T10:00:00Z',
            created_at: '2026-08-24T10:00:05Z', evidence_url: `/api/signals/${evaluatedId}/evidence`,
          }],
          next_cursor: null,
        })
      }
      return jsonResponse({
        id: evaluatedId, instrument: 'BTC-USDT-SWAP', status: 'EVALUATED', pending: false,
        validation_status: 'UNVALIDATED_DEMO_DEFAULT', validation_warning: '演示阈值，未经历史验证',
        summary: '已完成复核的信号', rule_version: 'short_crowding.v1',
        window_start: '2026-08-24T09:30:00Z', window_end: '2026-08-24T10:00:00Z',
        confirmed_facts: [], supporting_evidence: [], counter_evidence: [], unknowns: [],
        explanation: '人工复核已完成。', confidence: 0.7, next_conditions: [],
        data_freshness: {
          as_of: '2026-08-24T10:00:00Z', latest_observed_at: '2026-08-24T09:59:50Z',
          oldest_component_observed_at: '2026-08-24T09:59:40Z', age_seconds: 10,
          is_stale: false, threshold_seconds: 120,
        },
        disclaimer: '不构成投资建议', evidence_url: `/api/signals/${evaluatedId}/evidence`,
      })
    }))
    renderPage()
    expect(await screen.findByText('已复核')).toBeInTheDocument()
  })

  it('终态信号详情返回 409 时显示置信度不可用，而不是待调查', async () => {
    vi.stubGlobal('fetch', vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === '/api/signals') {
        return jsonResponse({
          items: [{
            id: signalId, instrument: 'BTC-USDT-SWAP', status: 'NOTIFIED',
            validation_status: 'UNVALIDATED_DEMO_DEFAULT', validation_warning: '演示阈值，未经历史验证',
            summary: '快照不可用的终态信号', score: 0.7,
            window_start: '2026-08-24T09:30:00Z', window_end: '2026-08-24T10:00:00Z',
            created_at: '2026-08-24T10:00:05Z', evidence_url: `/api/signals/${signalId}/evidence`,
          }], next_cursor: null,
        })
      }
      return jsonResponse({
        detail: { code: 'SIGNAL_SNAPSHOT_INVALID', message: '信号依据快照不可用' },
      }, 409)
    }))
    renderPage()
    expect(await screen.findByText('置信度不可用')).toBeInTheDocument()
    expect(screen.getByText('详情暂不可用')).toBeInTheDocument()
    expect(screen.queryByText('待调查')).not.toBeInTheDocument()
  })
})
