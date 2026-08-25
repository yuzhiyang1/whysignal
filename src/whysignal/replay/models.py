"""历史回放的显式输入、演示夹具和确定性报告模型。"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class ReplaySnapshot(BaseModel):
    """匿名合成演示中的一个完整五分钟市场快照。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    collection_slot_at: datetime
    observed_at: datetime
    price: Decimal
    volume_24h: Decimal
    open_interest: Decimal
    funding_rate: Decimal

    @field_validator("collection_slot_at", "observed_at")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        """事件时间必须使用 UTC，避免回放边界随主机时区漂移。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("回放快照时间必须使用 UTC")
        return value

    @model_validator(mode="after")
    def _validate_snapshot(self) -> Self:
        """快照只能在采集槽完成时或更早可见，数值必须有限且有效。"""
        if self.observed_at > self.collection_slot_at:
            raise ValueError("observed_at 不能晚于 collection_slot_at")
        if any(
            not value.is_finite()
            for value in (
                self.price,
                self.volume_24h,
                self.open_interest,
                self.funding_rate,
            )
        ):
            raise ValueError("回放快照数值必须是有限 Decimal")
        if min(self.price, self.volume_24h, self.open_interest) <= 0:
            raise ValueError("价格、成交量和持仓量必须为正数")
        return self


class ReplayContextEvidence(BaseModel):
    """演示数据中的合成上下文；回放按 occurred_at 执行可见性过滤。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    external_id: str = Field(min_length=1)
    occurred_at: datetime
    fact: str = Field(min_length=1)
    role: Literal["SUPPORTING", "COUNTER", "CONTEXT"]

    @field_validator("occurred_at")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        """上下文事件时间必须使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("回放上下文时间必须使用 UTC")
        return value


class ReplayRuleConfig(BaseModel):
    """演示夹具固定的未验证规则阈值。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    version: Literal["short_crowding.v1"]
    validation_status: Literal["UNVALIDATED_DEMO_DEFAULT"]
    window_minutes: int = Field(gt=0)
    min_oi_change_pct: Decimal
    max_price_change_pct: Decimal
    required_negative_funding_samples: int = Field(gt=0)
    max_staleness_seconds: int = Field(ge=0)


class ReplayDataset(BaseModel):
    """固定的匿名合成数据集，不代表真实 BTC 历史或预测表现。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    dataset_id: str = Field(min_length=1)
    data_classification: Literal["SYNTHETIC_DEMO"]
    disclaimer: str = Field(min_length=1)
    instrument: Literal["BTC-USDT-SWAP"]
    interval_minutes: Literal[5]
    candidate_as_of: datetime
    evaluation_window_minutes: int = Field(gt=0)
    rule_config: ReplayRuleConfig
    snapshots: tuple[ReplaySnapshot, ...]
    contexts: tuple[ReplayContextEvidence, ...] = ()

    @field_validator("candidate_as_of")
    @classmethod
    def _require_candidate_utc(cls, value: datetime) -> datetime:
        """候选边界必须使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("candidate_as_of 必须使用 UTC")
        return value

    @model_validator(mode="after")
    def _validate_demo_contract(self) -> Self:
        """锁定十二个快照、第七窗口和明确演示声明。"""
        if "合成" not in self.disclaimer or "真实" not in self.disclaimer:
            raise ValueError("演示数据必须明确声明为合成数据且不是真实历史")
        if len(self.snapshots) != 12:
            raise ValueError("演示数据必须恰好包含 12 个快照")
        slots = tuple(item.collection_slot_at for item in self.snapshots)
        if slots != tuple(sorted(set(slots))):
            raise ValueError("回放快照必须按唯一事件时间严格递增")
        interval = timedelta(minutes=self.interval_minutes)
        if any(right - left != interval for left, right in zip(slots, slots[1:])):
            raise ValueError("回放快照必须严格保持五分钟间隔")
        if slots[6] != self.candidate_as_of:
            raise ValueError("第 7 个快照必须恰好位于 candidate_as_of")
        if self.rule_config.window_minutes != 6 * self.interval_minutes:
            raise ValueError("规则窗口必须由前七个五分钟闭区间快照覆盖")
        due_at = self.candidate_as_of + timedelta(minutes=self.evaluation_window_minutes)
        if slots[-1] != due_at:
            raise ValueError("第 12 个快照必须恰好位于 evaluation_due_at")
        return self


class ReplayRequest(BaseModel):
    """一次固定事件时间、数据库和 Semantica 隔离状态的回放请求。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    dataset_path: Path
    database_url: str = Field(min_length=1)
    candidate_as_of: datetime
    evaluation_as_of: datetime
    semantica_provenance_path: Path
    semantica_state_path: Path

    @field_validator("candidate_as_of", "evaluation_as_of")
    @classmethod
    def _require_utc(cls, value: datetime) -> datetime:
        """所有回放边界必须显式使用 UTC。"""
        if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(value):
            raise ValueError("回放边界必须使用 UTC")
        return value

    @model_validator(mode="after")
    def _validate_time_order(self) -> Self:
        """事后评估读取边界不能早于候选调查边界。"""
        if self.evaluation_as_of < self.candidate_as_of:
            raise ValueError("evaluation_as_of 不能早于 candidate_as_of")
        return self


class FakeProviderCallAudit(BaseModel):
    """Fake Provider 一次真实调用的稳定、可比较审计摘要。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    candidate_key: str
    as_of: datetime
    evidence_refs: tuple[str, ...]
    market_snapshot_count: int = Field(ge=0)
    latest_evidence_at: datetime
    future_evidence_count: int = Field(ge=0)


class ReplayOutcome(BaseModel):
    """事后窗口到期后写入的市场结果，不表达规则预测准确率。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    evaluation_due_at: datetime
    evaluated_at: datetime
    evidence_ref: str = Field(pattern=r"^whysignal:outcome:[0-9a-f]{64}$")
    direction: Literal["UP", "DOWN", "FLAT"]
    realized_return_pct: Decimal
    max_abs_move_pct: Decimal


class CandidateAttemptStatistics(BaseModel):
    """同一次执行中按规则幂等键归并的候选尝试统计。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    attempt_count: int = Field(ge=0)
    unique_accepted_count: int = Field(ge=0)
    duplicate_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _validate_counts(self) -> Self:
        """重复尝试数必须等于总尝试数减去唯一接受数。"""
        if self.unique_accepted_count + self.duplicate_count != self.attempt_count:
            raise ValueError("候选尝试统计不一致")
        return self


class ReplayReport(BaseModel):
    """不含随机 ID 或 wall clock 的确定性回放报告。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    dataset_id: str
    data_classification: Literal["SYNTHETIC_DEMO"]
    disclaimer: str
    rule_version: Literal["short_crowding.v1"]
    candidate_attempt_count: int = Field(ge=0)
    unique_accepted_candidate_count: int = Field(ge=0)
    candidate_count: int = Field(ge=0)
    notification_count: int = Field(ge=0)
    notification_count_definition: Literal["NOTIFIED_DECISION_COUNT"]
    suppressed_count: int = Field(ge=0)
    duplicate_count: int = Field(ge=0)
    duplicate_definition: str
    citation_correctness_pct: Decimal = Field(ge=0, le=100)
    average_latency_seconds: Decimal = Field(ge=0)
    fake_provider_call_count: int = Field(ge=0)
    fake_provider_calls: tuple[FakeProviderCallAudit, ...]
    evaluated_outcome_count: int = Field(ge=0)
    outcomes: tuple[ReplayOutcome, ...]
