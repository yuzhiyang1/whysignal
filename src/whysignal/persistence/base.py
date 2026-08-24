"""SQLAlchemy 声明式映射基类。"""

from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """WhySignal 所有关系表共享的映射基类。"""
