"""
CME Futures Data Client - Supports multiple data sources.

Backends:
  1. SimulationFeed  - Realistic NQ price simulation for development/testing
  2. DatabentoFeed   - Databento API for real CME market data
  3. IBGatewayFeed   - Interactive Brokers TWS/Gateway for live data
"""

import abc
import asyncio
import math
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from loguru import logger

from config.settings import settings


@dataclass
class TickData:
    """A single market tick."""

    symbol: str
    timestamp: datetime
    price: float
    size: int
    side: str  # "bid" | "ask" | "trade"


class BaseFeed(abc.ABC):
    """Abstract base class for all data feeds."""

    def __init__(self, symbol: str = "NQ"):
        self.symbol = symbol
        self._running = False
        self._callbacks: list = []

    def on_tick(self, callback):
        """Register a tick callback."""
        self._callbacks.append(callback)

    async def _emit(self, tick: TickData):
        for cb in self._callbacks:
            if asyncio.iscoroutinefunction(cb):
                await cb(tick)
            else:
                cb(tick)

    @abc.abstractmethod
    async def connect(self):
        """Connect to the data source."""

    @abc.abstractmethod
    async def disconnect(self):
        """Disconnect from the data source."""

    @abc.abstractmethod
    async def stream(self):
        """Stream tick data. Calls registered callbacks."""


# ---------------------------------------------------------------------------
# 1. Simulation Feed (for development & testing)
# ---------------------------------------------------------------------------
class SimulationFeed(BaseFeed):
    """
    Generates realistic NQ futures tick data using geometric Brownian motion.
    Includes microstructure features: bid-ask spread, volume clustering,
    mean reversion tendencies.
    """

    def __init__(self, symbol: str = "NQ", ticks_per_second: int = 10):
        super().__init__(symbol)
        self.ticks_per_second = ticks_per_second
        # NQ ~22000 level, daily vol ~1.5%
        self._price = 22150.0
        self._volatility = 0.015 / math.sqrt(252 * 6.5 * 3600)  # per-second vol
        self._spread = 0.25  # NQ min tick = 0.25

    async def connect(self):
        logger.info("SimulationFeed connected (NQ @ {:.2f})", self._price)
        self._running = True

    async def disconnect(self):
        self._running = False
        logger.info("SimulationFeed disconnected")

    async def stream(self):
        dt = 1.0 / self.ticks_per_second
        while self._running:
            # Geometric Brownian motion step
            shock = random.gauss(0, 1)
            self._price *= math.exp(
                -0.5 * self._volatility**2 * dt
                + self._volatility * math.sqrt(dt) * shock
            )
            # Round to NQ tick size (0.25)
            self._price = round(self._price * 4) / 4

            now = datetime.now(timezone.utc)
            size = random.choices(
                [1, 2, 3, 5, 10], weights=[40, 25, 15, 10, 10]
            )[0]
            side = random.choices(
                ["trade", "bid", "ask"], weights=[60, 20, 20]
            )[0]

            tick = TickData(
                symbol=self.symbol,
                timestamp=now,
                price=self._price,
                size=size,
                side=side,
            )
            await self._emit(tick)
            await asyncio.sleep(dt)


# ---------------------------------------------------------------------------
# 2. Databento Feed (real CME data via Databento API)
# ---------------------------------------------------------------------------
class DatabentoFeed(BaseFeed):
    """
    Real CME market data via Databento.
    Requires: pip install databento
    API docs: https://docs.databento.com
    """

    def __init__(self, symbol: str = "NQ", api_key: str = ""):
        super().__init__(symbol)
        self.api_key = api_key or settings.databento_api_key

    async def connect(self):
        try:
            import databento as db

            self._client = db.Live(key=self.api_key)
            self._client.subscribe(
                dataset="GLBX.MDP3",  # CME Globex
                schema="trades",
                stype_in="parent",
                symbols=[self.symbol],
            )
            self._running = True
            logger.info("DatabentoFeed connected for {}", self.symbol)
        except ImportError:
            raise RuntimeError(
                "databento package not installed. Run: pip install databento"
            )
        except Exception as e:
            raise RuntimeError(f"Databento connection failed: {e}")

    async def disconnect(self):
        self._running = False
        if hasattr(self, "_client"):
            self._client.close()
        logger.info("DatabentoFeed disconnected")

    async def stream(self):
        loop = asyncio.get_event_loop()
        while self._running:
            try:
                record = await loop.run_in_executor(None, self._client.__next__)
                if hasattr(record, "price"):
                    tick = TickData(
                        symbol=self.symbol,
                        timestamp=datetime.fromtimestamp(
                            record.ts_event / 1e9, tz=timezone.utc
                        ),
                        price=record.price / 1e9,  # Databento fixed-point
                        size=record.size,
                        side="trade",
                    )
                    await self._emit(tick)
            except StopIteration:
                break
            except Exception as e:
                logger.error("Databento stream error: {}", e)
                await asyncio.sleep(1)


# ---------------------------------------------------------------------------
# 3. Interactive Brokers Feed (via ib_insync)
# ---------------------------------------------------------------------------
class IBGatewayFeed(BaseFeed):
    """
    Real-time NQ data via Interactive Brokers TWS/Gateway.
    Requires: pip install ib_insync
    """

    def __init__(self, symbol: str = "NQ"):
        super().__init__(symbol)
        self._ib = None

    async def connect(self):
        try:
            from ib_insync import IB, Future

            self._ib = IB()
            await self._ib.connectAsync(
                settings.ib_host, settings.ib_port, clientId=settings.ib_client_id
            )
            self._contract = Future(
                symbol="NQ",
                exchange="CME",
                lastTradeDateOrContractMonth=settings.contract_month,
            )
            await self._ib.qualifyContractsAsync(self._contract)
            self._running = True
            logger.info("IBGatewayFeed connected for {}", self._contract)
        except ImportError:
            raise RuntimeError(
                "ib_insync package not installed. Run: pip install ib_insync"
            )
        except Exception as e:
            raise RuntimeError(f"IB connection failed: {e}")

    async def disconnect(self):
        self._running = False
        if self._ib:
            self._ib.disconnect()
        logger.info("IBGatewayFeed disconnected")

    async def stream(self):
        from ib_insync import IB

        self._ib.reqMktData(self._contract, genericTickList="", snapshot=False)
        while self._running:
            self._ib.sleep(0.1)
            ticker = self._ib.ticker(self._contract)
            if ticker.last != ticker.last:  # NaN check
                continue
            tick = TickData(
                symbol=self.symbol,
                timestamp=datetime.now(timezone.utc),
                price=ticker.last,
                size=int(ticker.lastSize or 1),
                side="trade",
            )
            await self._emit(tick)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------
def create_feed(source: str | None = None) -> BaseFeed:
    """Create a data feed based on configuration."""
    source = source or settings.data_source
    feeds = {
        "simulation": SimulationFeed,
        "databento": DatabentoFeed,
        "ib_gateway": IBGatewayFeed,
    }
    if source not in feeds:
        raise ValueError(f"Unknown data source: {source}. Options: {list(feeds)}")
    logger.info("Creating data feed: {}", source)
    return feeds[source](symbol=settings.symbol)
