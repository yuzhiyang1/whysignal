import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'

import FeedbackButtons from './FeedbackButtons'

const signalId = 'fd4d8158-a686-4be6-89e6-e8511133cd3b'

describe('FeedbackButtons', () => {
  afterEach(() => vi.unstubAllGlobals())

  it('提交噪声反馈后锁定同类按钮，重复点击不再发送', async () => {
    const fetchMock = vi.fn(async () => new Response(JSON.stringify({
      id: '725d45f5-c8b3-4c2a-bc24-3d7b43dc84f3',
      signal_id: signalId,
      feedback_type: 'NOISE',
      comment: null,
      created_at: '2026-08-24T10:05:00Z',
    }), { status: 201, headers: { 'Content-Type': 'application/json' } }))
    vi.stubGlobal('fetch', fetchMock)
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } })

    render(
      <QueryClientProvider client={queryClient}>
        <FeedbackButtons signalId={signalId} />
      </QueryClientProvider>,
    )

    const noiseButton = screen.getByRole('button', { name: '噪声' })
    await user.click(noiseButton)

    expect(await screen.findByRole('button', { name: '噪声 · 已提交' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: '噪声 · 已提交' }))
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(fetchMock).toHaveBeenCalledWith(
      `/api/signals/${signalId}/feedback`,
      expect.objectContaining({
        method: 'POST',
        body: JSON.stringify({ feedback_type: 'NOISE', comment: null }),
      }),
    )
  })

  it('提交失败时说明未记录，并允许用户重试', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response(JSON.stringify({
      detail: { code: 'HTTP_ERROR', message: '服务暂不可用' },
    }), { status: 503, headers: { 'Content-Type': 'application/json' } })))
    const user = userEvent.setup()
    const queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } })
    render(
      <QueryClientProvider client={queryClient}>
        <FeedbackButtons signalId={signalId} />
      </QueryClientProvider>,
    )
    await user.click(screen.getByRole('button', { name: '噪声' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('尚未记录')
    expect(screen.getByRole('button', { name: '噪声' })).toBeEnabled()
  })
})
