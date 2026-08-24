from uuid import uuid4

import pytest

from whysignal.persistence.repositories import AttemptLease, LeaseLost
from whysignal.signals.models import InvestigationPhase
from whysignal.signals.service import SignalInvestigationService


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase",
    [
        InvestigationPhase.PREPARED,
        InvestigationPhase.EVIDENCE_READY,
        InvestigationPhase.MODEL_COMPLETED,
    ],
)
async def test_lost_lease_preflight_never_invokes_external_operation(
    monkeypatch: pytest.MonkeyPatch,
    phase: InvestigationPhase,
) -> None:
    """Context、Model、Semantica 共用边界必须先验证 fencing token。"""
    service = object.__new__(SignalInvestigationService)
    service._lease_seconds = 1  # noqa: SLF001 - 构造 wrapper 的最小隔离测试
    service._heartbeat_enabled = True  # noqa: SLF001
    calls = 0

    async def reject_stale_lease(
        lease: AttemptLease,
        expected_phase: InvestigationPhase,
    ) -> None:
        """模拟真实 PG 条件更新 0 rows。"""
        del lease, expected_phase
        raise LeaseLost("stale epoch")

    async def external_operation() -> str:
        """记录外部端口是否在 stale token 下被错误调用。"""
        nonlocal calls
        calls += 1
        return "unexpected"

    monkeypatch.setattr(service, "_renew_lease", reject_stale_lease)
    lease = AttemptLease(
        attempt_id=uuid4(),
        signal_id=uuid4(),
        owner="stale-worker",
        epoch=1,
    )

    with pytest.raises(LeaseLost, match="stale epoch"):
        await service._run_external(  # noqa: SLF001 - 公共外部边界的统一实现
            lease,
            phase,
            external_operation,
            timeout_seconds=1,
        )

    assert calls == 0
