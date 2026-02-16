"""
Auto-Order Interface for NQ Futures Trading.

This module provides a unified order management interface with:
  - Abstract broker adapter (plug in any broker)
  - Order validation and risk checks
  - Position tracking
  - Paper trading mode for testing

WARNING: Live trading involves real financial risk.
         Always test thoroughly in paper mode first.
"""

import abc
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum

from loguru import logger
from sqlalchemy.dialects.postgresql import insert as pg_insert

from config.settings import settings
from db.models import Order, Position, SessionLocal


class OrderSide(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderType(str, Enum):
    MARKET = "market"
    LIMIT = "limit"
    STOP = "stop"


class OrderStatus(str, Enum):
    PENDING = "pending"
    SUBMITTED = "submitted"
    FILLED = "filled"
    PARTIAL = "partial"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


@dataclass
class OrderRequest:
    symbol: str = "NQ"
    side: OrderSide = OrderSide.BUY
    order_type: OrderType = OrderType.MARKET
    quantity: int = 1
    price: float | None = None       # for limit orders
    stop_price: float | None = None  # for stop orders
    strategy: str = ""
    notes: str = ""


@dataclass
class OrderResult:
    success: bool
    order_id: int | None = None
    broker_order_id: str | None = None
    status: OrderStatus = OrderStatus.PENDING
    message: str = ""


# ---------------------------------------------------------------------------
# Risk Management
# ---------------------------------------------------------------------------
@dataclass
class RiskLimits:
    """Pre-trade risk checks."""
    max_position_size: int = 5       # max contracts
    max_order_size: int = 2          # max per-order contracts
    max_daily_loss: float = 5000.0   # USD
    max_daily_orders: int = 50


class RiskManager:
    """Validates orders against risk limits before submission."""

    def __init__(self, limits: RiskLimits | None = None):
        self.limits = limits or RiskLimits()
        self._daily_orders = 0
        self._daily_pnl = 0.0

    def check(self, request: OrderRequest) -> tuple[bool, str]:
        """Return (allowed, reason)."""
        if request.quantity > self.limits.max_order_size:
            return False, f"Order size {request.quantity} exceeds max {self.limits.max_order_size}"

        if request.quantity <= 0:
            return False, "Order quantity must be positive"

        if self._daily_orders >= self.limits.max_daily_orders:
            return False, f"Daily order limit reached ({self.limits.max_daily_orders})"

        if self._daily_pnl <= -self.limits.max_daily_loss:
            return False, f"Daily loss limit reached (${self.limits.max_daily_loss})"

        return True, "OK"

    def record_order(self):
        self._daily_orders += 1

    def update_pnl(self, pnl: float):
        self._daily_pnl += pnl

    def reset_daily(self):
        self._daily_orders = 0
        self._daily_pnl = 0.0


# ---------------------------------------------------------------------------
# Broker Adapters
# ---------------------------------------------------------------------------
class BaseBrokerAdapter(abc.ABC):
    """Abstract broker connection for order execution."""

    @abc.abstractmethod
    async def submit_order(self, request: OrderRequest) -> OrderResult:
        """Submit an order to the broker."""

    @abc.abstractmethod
    async def cancel_order(self, broker_order_id: str) -> bool:
        """Cancel an existing order."""

    @abc.abstractmethod
    async def get_position(self, symbol: str) -> dict:
        """Get current position for a symbol."""


class PaperBrokerAdapter(BaseBrokerAdapter):
    """
    Simulated broker for paper trading.
    Fills all market orders immediately at current price.
    """

    def __init__(self):
        self._order_counter = 0
        self._positions: dict[str, dict] = {}

    async def submit_order(self, request: OrderRequest) -> OrderResult:
        self._order_counter += 1
        oid = f"PAPER-{self._order_counter:06d}"

        if request.order_type == OrderType.MARKET:
            # Simulate immediate fill
            logger.info("PAPER FILL: {} {} {} @ market",
                        request.side.value, request.quantity, request.symbol)
            return OrderResult(
                success=True,
                broker_order_id=oid,
                status=OrderStatus.FILLED,
                message=f"Paper filled: {request.side.value} {request.quantity}",
            )

        logger.info("PAPER ORDER: {} {} {} {} @ {}",
                     request.order_type.value, request.side.value,
                     request.quantity, request.symbol,
                     request.price or request.stop_price)
        return OrderResult(
            success=True,
            broker_order_id=oid,
            status=OrderStatus.SUBMITTED,
            message=f"Paper order submitted: {oid}",
        )

    async def cancel_order(self, broker_order_id: str) -> bool:
        logger.info("PAPER CANCEL: {}", broker_order_id)
        return True

    async def get_position(self, symbol: str) -> dict:
        return self._positions.get(symbol, {"side": "flat", "quantity": 0, "avg_price": 0})


class IBBrokerAdapter(BaseBrokerAdapter):
    """
    Interactive Brokers adapter stub.
    Implement with ib_insync for live trading.
    """

    async def submit_order(self, request: OrderRequest) -> OrderResult:
        # TODO: Implement with ib_insync
        raise NotImplementedError("IB broker adapter not yet implemented")

    async def cancel_order(self, broker_order_id: str) -> bool:
        raise NotImplementedError("IB broker adapter not yet implemented")

    async def get_position(self, symbol: str) -> dict:
        raise NotImplementedError("IB broker adapter not yet implemented")


# ---------------------------------------------------------------------------
# Order Manager (main entry point)
# ---------------------------------------------------------------------------
class OrderManager:
    """
    High-level order management interface.

    Usage:
        manager = OrderManager()
        result = await manager.submit(OrderRequest(
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            quantity=1,
        ))
    """

    def __init__(self, broker: BaseBrokerAdapter | None = None):
        if broker is None:
            broker = PaperBrokerAdapter()
        self.broker = broker
        self.risk = RiskManager()
        self._enabled = settings.trading_enabled

    async def submit(self, request: OrderRequest) -> OrderResult:
        """Submit an order through risk checks and broker."""
        if not self._enabled:
            return OrderResult(
                success=False,
                status=OrderStatus.REJECTED,
                message="Trading is disabled. Set TRADING_ENABLED=true in .env",
            )

        # Risk check
        allowed, reason = self.risk.check(request)
        if not allowed:
            result = OrderResult(
                success=False, status=OrderStatus.REJECTED, message=reason
            )
            self._persist_order(request, result)
            return result

        # Submit to broker
        result = await self.broker.submit_order(request)
        self.risk.record_order()

        # Persist to database
        self._persist_order(request, result)

        return result

    async def cancel(self, order_id: int) -> bool:
        """Cancel an order by database ID."""
        db = SessionLocal()
        try:
            order = db.query(Order).filter(Order.id == order_id).first()
            if not order or not order.broker_order_id:
                return False
            success = await self.broker.cancel_order(order.broker_order_id)
            if success:
                order.status = OrderStatus.CANCELLED.value
                db.commit()
            return success
        finally:
            db.close()

    def _persist_order(self, request: OrderRequest, result: OrderResult):
        """Save order to database."""
        db = SessionLocal()
        try:
            order = Order(
                symbol=request.symbol,
                side=request.side.value,
                order_type=request.order_type.value,
                quantity=request.quantity,
                price=request.price,
                stop_price=request.stop_price,
                status=result.status.value,
                broker_order_id=result.broker_order_id,
                strategy=request.strategy,
                notes=request.notes,
            )
            db.add(order)
            db.commit()
            result.order_id = order.id
        except Exception as e:
            logger.error("Failed to persist order: {}", e)
            db.rollback()
        finally:
            db.close()
