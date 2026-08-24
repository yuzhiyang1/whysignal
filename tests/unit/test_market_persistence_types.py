"""市场 observation 数值精度的 ORM 契约测试。"""

from decimal import Decimal

from sqlalchemy import Numeric

from whysignal.persistence.models import MarketObservationRecord


def test_market_observation_numeric_value_uses_decimal_numeric_type() -> None:
    """公共行情数值列必须映射为 PostgreSQL NUMERIC 和 Python Decimal。"""
    column_type = MarketObservationRecord.__table__.c.numeric_value.type

    assert isinstance(column_type, Numeric)
    assert column_type.asdecimal is True
    assert column_type.python_type is Decimal
