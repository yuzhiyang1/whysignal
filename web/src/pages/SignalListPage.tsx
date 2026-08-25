import { useInfiniteQuery } from '@tanstack/react-query'

import { signalApi } from '../api/client'
import SignalCard from '../components/SignalCard'

export default function SignalListPage() {
  const signals = useInfiniteQuery({
    queryKey: ['signals'],
    queryFn: ({ pageParam }) => signalApi.list(pageParam),
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) => lastPage.next_cursor ?? undefined,
  })
  const items = signals.data?.pages.flatMap((page) => page.items) ?? []

  return (
    <main className="workspace">
      <header className="masthead">
        <div>
          <p className="eyebrow">WHY SIGNAL / 调查档案</p>
          <h1>信号调查工作台</h1>
          <p>把市场异动拆成可核查的事实、证据与判断。</p>
        </div>
        <p className="disclaimer">非投资建议 · 仅用于信息研究与风险观察</p>
      </header>

      {signals.isPending && <p className="page-state" role="status">正在调取信号档案…</p>}
      {signals.isError && <p className="page-state page-state--error" role="alert">网络请求失败，暂时无法读取信号。请稍后重试。</p>}
      {signals.data && items.length === 0 && <p className="page-state">当前没有信号，新的调查记录会显示在这里。</p>}
      <section className="signal-grid" aria-label="信号列表">
        {items.map((signal) => <SignalCard key={signal.id} signal={signal} />)}
      </section>
      {signals.hasNextPage && (
        <button
          className="load-more"
          type="button"
          disabled={signals.isFetchingNextPage}
          onClick={() => signals.fetchNextPage()}
        >
          {signals.isFetchingNextPage ? '正在加载…' : '加载更多档案'}
        </button>
      )}
    </main>
  )
}
