"""信号生命周期的显式状态转换规则。"""

from whysignal.signals.models import SignalStatus


class InvalidSignalTransition(ValueError):
    """请求的信号状态转换不在固定工作流中。"""


_ALLOWED_TRANSITIONS: dict[SignalStatus, frozenset[SignalStatus]] = {
    SignalStatus.CANDIDATE: frozenset({SignalStatus.INVESTIGATING}),
    SignalStatus.INVESTIGATING: frozenset(
        {
            SignalStatus.NOTIFIED,
            SignalStatus.SUPPRESSED,
            SignalStatus.INCONCLUSIVE,
        }
    ),
    SignalStatus.NOTIFIED: frozenset({SignalStatus.EVALUATED}),
    SignalStatus.SUPPRESSED: frozenset({SignalStatus.EVALUATED}),
    SignalStatus.INCONCLUSIVE: frozenset({SignalStatus.EVALUATED}),
    SignalStatus.EVALUATED: frozenset(),
}


def transition_signal(current: SignalStatus, target: SignalStatus) -> SignalStatus:
    """校验并返回下一状态。"""
    if target not in _ALLOWED_TRANSITIONS[current]:
        raise InvalidSignalTransition(f"不允许信号状态从 {current} 转换为 {target}")
    return target
