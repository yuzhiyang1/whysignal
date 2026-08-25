import { Route, Routes } from 'react-router-dom'

import SignalDetailPage from './pages/SignalDetailPage'
import SignalListPage from './pages/SignalListPage'

export default function App() {
  return (
    <Routes>
      <Route path="/" element={<SignalListPage />} />
      <Route path="/signals/:signalId" element={<SignalDetailPage />} />
      <Route path="*" element={<main className="workspace"><p className="page-state">页面不存在。<a href="/">返回信号列表</a></p></main>} />
    </Routes>
  )
}
