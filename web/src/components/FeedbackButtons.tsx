import { useMutation } from '@tanstack/react-query'
import { useRef, useState } from 'react'

import { signalApi, type FeedbackType } from '../api/client'

const feedbackOptions: { type: FeedbackType; label: string; hint: string }[] = [
  { type: 'VALUABLE', label: '有价值', hint: '这份调查帮助了判断' },
  { type: 'NOISE', label: '噪声', hint: '信号没有实际价值' },
  { type: 'EXPLANATION_ERROR', label: '解释有误', hint: '事实或解释存在问题' },
]

export default function FeedbackButtons({ signalId }: { signalId: string }) {
  const [submitted, setSubmitted] = useState<FeedbackType[]>([])
  const [inFlight, setInFlight] = useState<FeedbackType[]>([])
  const [failed, setFailed] = useState<FeedbackType[]>([])
  // ref 在同一事件循环内同步加锁，避免 React 状态提交前的快速重复点击。
  const inFlightRef = useRef(new Set<FeedbackType>())
  const submittedRef = useRef(new Set<FeedbackType>())
  const mutation = useMutation({
    mutationFn: (feedbackType: FeedbackType) => signalApi.submitFeedback(signalId, feedbackType),
  })

  const submit = (feedbackType: FeedbackType) => {
    if (inFlightRef.current.has(feedbackType) || submittedRef.current.has(feedbackType)) return
    inFlightRef.current.add(feedbackType)
    setInFlight((current) => [...current, feedbackType])
    setFailed((current) => current.filter((item) => item !== feedbackType))
    void mutation.mutateAsync(feedbackType)
      .then(() => {
        submittedRef.current.add(feedbackType)
        setSubmitted((current) => current.includes(feedbackType) ? current : [...current, feedbackType])
      })
      .catch(() => {
        setFailed((current) => current.includes(feedbackType) ? current : [...current, feedbackType])
      })
      .finally(() => {
        inFlightRef.current.delete(feedbackType)
        setInFlight((current) => current.filter((item) => item !== feedbackType))
      })
  }

  return (
    <section className="feedback-panel" aria-labelledby="feedback-title">
      <div>
        <p className="eyebrow">人工校正</p>
        <h2 id="feedback-title">这份调查有帮助吗？</h2>
      </div>
      <div className="feedback-actions">
        {feedbackOptions.map((option) => {
          const isSubmitted = submitted.includes(option.type)
          const isSubmitting = inFlight.includes(option.type)
          return (
            <button
              key={option.type}
              type="button"
              title={option.hint}
              disabled={isSubmitted || isSubmitting}
              onClick={() => submit(option.type)}
            >
              {option.label}{isSubmitted ? ' · 已提交' : isSubmitting ? ' · 提交中' : ''}
            </button>
          )
        })}
      </div>
      {failed.length > 0 && <p className="feedback-error" role="alert">反馈提交失败，请稍后重试。你的选择尚未记录。</p>}
      {submitted.length > 0 && <p className="feedback-success" role="status">感谢反馈，已记录你的判断。</p>}
    </section>
  )
}
