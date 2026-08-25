from datetime import datetime, timedelta, timezone

import pytest

from whysignal.signals.models import SignalCandidate, SignalStatus
from whysignal.signals.state_machine import InvalidSignalTransition, transition_signal


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (SignalStatus.CANDIDATE, SignalStatus.INVESTIGATING),
        (SignalStatus.INVESTIGATING, SignalStatus.NOTIFIED),
        (SignalStatus.INVESTIGATING, SignalStatus.SUPPRESSED),
        (SignalStatus.INVESTIGATING, SignalStatus.INCONCLUSIVE),
        (SignalStatus.NOTIFIED, SignalStatus.EVALUATED),
        (SignalStatus.SUPPRESSED, SignalStatus.EVALUATED),
        (SignalStatus.INCONCLUSIVE, SignalStatus.EVALUATED),
    ],
)
def test_transition_signal_accepts_only_forward_workflow_edges(
    current: SignalStatus,
    target: SignalStatus,
) -> None:
    """状态机应接受 brief 声明的每一条正向转换。"""
    assert transition_signal(current, target) is target


def test_transition_signal_rejects_a_rollback() -> None:
    """已通知信号不能退回调查中。"""
    with pytest.raises(InvalidSignalTransition, match="NOTIFIED.*INVESTIGATING"):
        transition_signal(SignalStatus.NOTIFIED, SignalStatus.INVESTIGATING)


def test_signal_candidate_rejects_non_utc_time() -> None:
    """核心窗口时间即使带时区，也必须明确规范为 UTC。"""
    china_timezone = timezone(timedelta(hours=8))

    with pytest.raises(ValueError, match="window_start 必须使用 UTC"):
        SignalCandidate(
            rule_version="oi-funding-v1",
            window_start=datetime(2026, 8, 24, tzinfo=china_timezone),
            window_end=datetime(2026, 8, 24, 0, 5, tzinfo=china_timezone),
            summary="无效时区",
            score=0.5,
        )
