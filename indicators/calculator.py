"""
Technical Indicator Calculator for NQ futures.

Computes indicators on completed bars and persists to the indicators table.
Supports both real-time (per-bar) and batch (backfill) computation.
"""

import pandas as pd
import numpy as np
from loguru import logger
from sqlalchemy.dialects.postgresql import insert as pg_insert

from db.models import Bar1m, Bar5m, Indicator, SessionLocal


class IndicatorCalculator:
    """Calculate technical indicators from OHLCV bar data."""

    def __init__(self, lookback: int = 250):
        self.lookback = lookback  # bars to load for indicator warmup

    async def on_bar_1m(self, bar: dict):
        """Called when a new 1m bar completes."""
        await self._compute_and_store(bar["symbol"], "1m")

    async def on_bar_5m(self, bar: dict):
        """Called when a new 5m bar completes."""
        await self._compute_and_store(bar["symbol"], "5m")

    async def _compute_and_store(self, symbol: str, timeframe: str):
        """Load recent bars, compute indicators, store latest row."""
        db = SessionLocal()
        try:
            model = Bar1m if timeframe == "1m" else Bar5m
            rows = (
                db.query(model)
                .filter(model.symbol == symbol)
                .order_by(model.timestamp.desc())
                .limit(self.lookback)
                .all()
            )

            if len(rows) < 20:
                return  # Not enough data for indicators

            # Convert to DataFrame (oldest first)
            df = pd.DataFrame(
                [
                    {
                        "timestamp": r.timestamp,
                        "open": r.open,
                        "high": r.high,
                        "low": r.low,
                        "close": r.close,
                        "volume": r.volume,
                    }
                    for r in reversed(rows)
                ]
            )

            indicators = self._compute(df)
            if indicators is None:
                return

            # Store the latest indicator row
            latest = indicators.iloc[-1]
            record = {
                "symbol": symbol,
                "timestamp": latest["timestamp"],
                "timeframe": timeframe,
                "ema_9": _safe(latest.get("ema_9")),
                "ema_21": _safe(latest.get("ema_21")),
                "sma_50": _safe(latest.get("sma_50")),
                "sma_200": _safe(latest.get("sma_200")),
                "rsi_14": _safe(latest.get("rsi_14")),
                "macd": _safe(latest.get("macd")),
                "macd_signal": _safe(latest.get("macd_signal")),
                "macd_hist": _safe(latest.get("macd_hist")),
                "bb_upper": _safe(latest.get("bb_upper")),
                "bb_middle": _safe(latest.get("bb_middle")),
                "bb_lower": _safe(latest.get("bb_lower")),
                "atr_14": _safe(latest.get("atr_14")),
                "obv": _safe(latest.get("obv")),
                "vwap_ind": _safe(latest.get("vwap_ind")),
            }

            stmt = pg_insert(Indicator).values(**record)
            stmt = stmt.on_conflict_do_update(
                index_elements=["symbol", "timestamp", "timeframe"],
                set_={k: stmt.excluded[k] for k in record
                      if k not in ("symbol", "timestamp", "timeframe")},
            )
            db.execute(stmt)
            db.commit()
            logger.debug("Indicators updated: {} {} RSI={:.1f} MACD={:.2f}",
                         timeframe, latest["timestamp"],
                         latest.get("rsi_14", 0) or 0,
                         latest.get("macd", 0) or 0)
        except Exception as e:
            logger.error("Indicator computation failed: {}", e)
            db.rollback()
        finally:
            db.close()

    def _compute(self, df: pd.DataFrame) -> pd.DataFrame | None:
        """Compute all indicators on a DataFrame."""
        if len(df) < 20:
            return None

        close = df["close"]
        high = df["high"]
        low = df["low"]
        volume = df["volume"].astype(float)

        # --- Moving Averages ---
        df["ema_9"] = close.ewm(span=9, adjust=False).mean()
        df["ema_21"] = close.ewm(span=21, adjust=False).mean()
        df["sma_50"] = close.rolling(window=50).mean()
        df["sma_200"] = close.rolling(window=200).mean()

        # --- RSI (14) ---
        delta = close.diff()
        gain = delta.where(delta > 0, 0.0)
        loss = (-delta).where(delta < 0, 0.0)
        avg_gain = gain.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
        avg_loss = loss.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()
        rs = avg_gain / avg_loss.replace(0, np.nan)
        df["rsi_14"] = 100 - (100 / (1 + rs))

        # --- MACD (12, 26, 9) ---
        ema_12 = close.ewm(span=12, adjust=False).mean()
        ema_26 = close.ewm(span=26, adjust=False).mean()
        df["macd"] = ema_12 - ema_26
        df["macd_signal"] = df["macd"].ewm(span=9, adjust=False).mean()
        df["macd_hist"] = df["macd"] - df["macd_signal"]

        # --- Bollinger Bands (20, 2) ---
        sma_20 = close.rolling(window=20).mean()
        std_20 = close.rolling(window=20).std()
        df["bb_middle"] = sma_20
        df["bb_upper"] = sma_20 + 2 * std_20
        df["bb_lower"] = sma_20 - 2 * std_20

        # --- ATR (14) ---
        tr = pd.concat(
            [
                high - low,
                (high - close.shift()).abs(),
                (low - close.shift()).abs(),
            ],
            axis=1,
        ).max(axis=1)
        df["atr_14"] = tr.ewm(alpha=1 / 14, min_periods=14, adjust=False).mean()

        # --- OBV ---
        obv = [0.0]
        for i in range(1, len(df)):
            if close.iloc[i] > close.iloc[i - 1]:
                obv.append(obv[-1] + volume.iloc[i])
            elif close.iloc[i] < close.iloc[i - 1]:
                obv.append(obv[-1] - volume.iloc[i])
            else:
                obv.append(obv[-1])
        df["obv"] = obv

        # --- VWAP (cumulative for session) ---
        typical = (high + low + close) / 3
        df["vwap_ind"] = (typical * volume).cumsum() / volume.cumsum()

        return df

    def compute_batch(self, symbol: str = "NQ", timeframe: str = "1m") -> pd.DataFrame | None:
        """Batch compute indicators for backfill. Returns full DataFrame."""
        db = SessionLocal()
        try:
            model = Bar1m if timeframe == "1m" else Bar5m
            rows = (
                db.query(model)
                .filter(model.symbol == symbol)
                .order_by(model.timestamp.asc())
                .all()
            )
            if not rows:
                return None

            df = pd.DataFrame(
                [
                    {
                        "timestamp": r.timestamp,
                        "open": r.open,
                        "high": r.high,
                        "low": r.low,
                        "close": r.close,
                        "volume": r.volume,
                    }
                    for r in rows
                ]
            )
            return self._compute(df)
        finally:
            db.close()


def _safe(value) -> float | None:
    """Convert NaN/inf to None for database storage."""
    if value is None:
        return None
    if isinstance(value, float) and (np.isnan(value) or np.isinf(value)):
        return None
    return float(value)
