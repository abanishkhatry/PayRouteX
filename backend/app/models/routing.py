from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Double, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base
from app.domain.routing import RoutingPolicy, RoutingRules, RoutingWeights


class RoutingSettings(Base):
    """How to choose a processor, for every backend. There is always exactly one row, created by
    migration 0007. Operators change it while the app runs."""

    __tablename__ = "routing_settings"
    __table_args__ = (
        CheckConstraint("id = 1", name="only_one_row"),
        CheckConstraint(
            "policy IN ('ROUND_ROBIN', 'LOWEST_COST', 'LOWEST_LATENCY', 'WEIGHTED')",
            name="policy_known",
        ),
        CheckConstraint("success_weight BETWEEN 0 AND 1", name="success_weight_in_range"),
        CheckConstraint("approval_weight BETWEEN 0 AND 1", name="approval_weight_in_range"),
        CheckConstraint("latency_weight BETWEEN 0 AND 1", name="latency_weight_in_range"),
        CheckConstraint("cost_weight BETWEEN 0 AND 1", name="cost_weight_in_range"),
        CheckConstraint("load_weight BETWEEN 0 AND 1", name="load_weight_in_range"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    policy: Mapped[str] = mapped_column(String(32))
    success_weight: Mapped[float] = mapped_column(Double)
    approval_weight: Mapped[float] = mapped_column(Double)
    latency_weight: Mapped[float] = mapped_column(Double)
    cost_weight: Mapped[float] = mapped_column(Double)
    load_weight: Mapped[float] = mapped_column(Double)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    def rules(self) -> RoutingRules:
        return RoutingRules(
            policy=RoutingPolicy(self.policy),
            weights=RoutingWeights(
                success=self.success_weight,
                approval=self.approval_weight,
                latency=self.latency_weight,
                cost=self.cost_weight,
                load=self.load_weight,
            ),
        )
