"""
Feed Handler - Aggregates ticks into OHLCV bars and persists to database.

Pipeline: Tick -> TickBuffer -> 1m Bar -> 5m Bar -> DB
"""

import asyncio
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from loguru import logger
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from db.models import Bar1m, Bar5m, SessionLocal, Tick
from ingest.cme_client import TickData


class BarAggregator:
    """Aggregates ticks into OHLCV bars."""

    def __init__(self):
        self._current_1m: dict = {}
        self._current_5m: dict = {}
        self._bar_callbacks_1m: list = []
        self._bar_callbacks_5m: list = []

    def on_bar_1m(self, callback):
        self._bar_callbacks_1m.append(callback)

    def on_bar_5m(self, callback):
        self._bar_callbacks_5m.append(callback)

    def _bar_key_1m(self, ts: datetime) -> datetime:
        """Floor timestamp to current minute."""
        return ts.replace(second=0, microsecond=0)

    def _bar_key_5m(self, ts: datetime) -> datetime:
        """Floor timestamp to current 5-minute interval."""
        minute = (ts.minute // 5) * 5
        return ts.replace(minute=minute, second=0, microsecond=0)

    async def process_tick(self, tick: TickData):
        """Process a single tick into bar aggregation."""
        if tick.side != "trade":
            return

        # --- 1-minute bar ---
        key_1m = self._bar_key_1m(tick.timestamp)
        if key_1m not in self._current_1m:
            # Emit previous bar if exists
            for prev_key, bar in list(self._current_1m.items()):
                if prev_key != key_1m:
                    for cb in self._bar_callbacks_1m:
                        await cb(bar)
                    del self._current_1m[prev_key]
            self._current_1m[key_1m] = {
                "symbol": tick.symbol,
                "timestamp": key_1m,
                "open": tick.price,
                "high": tick.price,
                "low": tick.price,
                "close": tick.price,
                "volume": tick.size,
                "trade_count": 1,
                "_vwap_sum": tick.price * tick.size,
            }
        else:
            bar = self._current_1m[key_1m]
            bar["high"] = max(bar["high"], tick.price)
            bar["low"] = min(bar["low"], tick.price)
            bar["close"] = tick.price
            bar["volume"] += tick.size
            bar["trade_count"] += 1
            bar["_vwap_sum"] += tick.price * tick.size

        # --- 5-minute bar ---
        key_5m = self._bar_key_5m(tick.timestamp)
        if key_5m not in self._current_5m:
            for prev_key, bar in list(self._current_5m.items()):
                if prev_key != key_5m:
                    for cb in self._bar_callbacks_5m:
                        await cb(bar)
                    del self._current_5m[prev_key]
            self._current_5m[key_5m] = {
                "symbol": tick.symbol,
                "timestamp": key_5m,
                "open": tick.price,
                "high": tick.price,
                "low": tick.price,
                "close": tick.price,
                "volume": tick.size,
                "trade_count": 1,
                "_vwap_sum": tick.price * tick.size,
            }
        else:
            bar = self._current_5m[key_5m]
            bar["high"] = max(bar["high"], tick.price)
            bar["low"] = min(bar["low"], tick.price)
            bar["close"] = tick.price
            bar["volume"] += tick.size
            bar["trade_count"] += 1
            bar["_vwap_sum"] += tick.price * tick.size


class FeedHandler:
    """
    Central feed handler that:
    1. Receives ticks from the data feed
    2. Persists ticks to database (buffered)
    3. Aggregates ticks into 1m/5m bars
    4. Persists bars to database
    """

    def __init__(self, batch_size: int = 100):
        self.aggregator = BarAggregator()
        self._tick_buffer: list[TickData] = []
        self._batch_size = batch_size
        self._bar_callbacks_1m: list = []
        self._bar_callbacks_5m: list = []

        # Wire bar events
        self.aggregator.on_bar_1m(self._on_bar_1m)
        self.aggregator.on_bar_5m(self._on_bar_5m)

    def on_bar_1m(self, callback):
        """Register a callback for completed 1m bars."""
        self._bar_callbacks_1m.append(callback)

    def on_bar_5m(self, callback):
        """Register a callback for completed 5m bars."""
        self._bar_callbacks_5m.append(callback)

    async def handle_tick(self, tick: TickData):
        """Main tick handler - buffer, aggregate, persist."""
        self._tick_buffer.append(tick)

        # Flush tick buffer periodically
        if len(self._tick_buffer) >= self._batch_size:
            await self._flush_ticks()

        # Aggregate into bars
        await self.aggregator.process_tick(tick)

    async def _flush_ticks(self):
        """Batch insert ticks to database."""
        if not self._tick_buffer:
            return

        ticks = self._tick_buffer[:]
        self._tick_buffer.clear()

        try:
            db = SessionLocal()
            db.bulk_insert_mappings(
                Tick,
                [
                    {
                        "symbol": t.symbol,
                        "timestamp": t.timestamp,
                        "price": t.price,
                        "size": t.size,
                        "side": t.side,
                    }
                    for t in ticks
                ],
            )
            db.commit()
            db.close()
        except Exception as e:
            logger.error("Failed to flush ticks: {}", e)

    async def _on_bar_1m(self, bar: dict):
        """Persist a completed 1m bar."""
        vwap = bar["_vwap_sum"] / bar["volume"] if bar["volume"] > 0 else bar["close"]
        bar_data = {**bar, "vwap": vwap}
        bar_data.pop("_vwap_sum", None)

        try:
            db = SessionLocal()
            stmt = pg_insert(Bar1m).values(**bar_data)
            stmt = stmt.on_conflict_do_update(
                index_elements=["symbol", "timestamp"],
                set_={k: stmt.excluded[k] for k in bar_data if k not in ("symbol", "timestamp")},
            )
            db.execute(stmt)
            db.commit()
            db.close()
            logger.debug("1m bar: {} O={:.2f} H={:.2f} L={:.2f} C={:.2f} V={}",
                         bar["timestamp"], bar["open"], bar["high"], bar["low"],
                         bar["close"], bar["volume"])
        except Exception as e:
            logger.error("Failed to persist 1m bar: {}", e)

        # Forward to callbacks
        for cb in self._bar_callbacks_1m:
            if asyncio.iscoroutinefunction(cb):
                await cb(bar_data)
            else:
                cb(bar_data)

    async def _on_bar_5m(self, bar: dict):
        """Persist a completed 5m bar."""
        vwap = bar["_vwap_sum"] / bar["volume"] if bar["volume"] > 0 else bar["close"]
        bar_data = {**bar, "vwap": vwap}
        bar_data.pop("_vwap_sum", None)

        try:
            db = SessionLocal()
            stmt = pg_insert(Bar5m).values(**bar_data)
            stmt = stmt.on_conflict_do_update(
                index_elements=["symbol", "timestamp"],
                set_={k: stmt.excluded[k] for k in bar_data if k not in ("symbol", "timestamp")},
            )
            db.execute(stmt)
            db.commit()
            db.close()
            logger.debug("5m bar: {} O={:.2f} H={:.2f} L={:.2f} C={:.2f} V={}",
                         bar["timestamp"], bar["open"], bar["high"], bar["low"],
                         bar["close"], bar["volume"])
        except Exception as e:
            logger.error("Failed to persist 5m bar: {}", e)

        for cb in self._bar_callbacks_5m:
            if asyncio.iscoroutinefunction(cb):
                await cb(bar_data)
            else:
                cb(bar_data)

    async def flush(self):
        """Flush remaining data."""
        await self._flush_ticks()
