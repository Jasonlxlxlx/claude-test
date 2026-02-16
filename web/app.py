"""
FastAPI Web Dashboard for NQ Futures Trading Pipeline.

Provides:
  - Real-time candlestick chart with indicators
  - Live price ticker via WebSocket
  - Order management API
  - Position & PnL overview
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from jinja2 import Template
from sqlalchemy.orm import Session

from config.settings import settings
from db.models import Bar1m, Bar5m, Indicator, Order, Position, SessionLocal
from trading.order_interface import (
    OrderManager,
    OrderRequest,
    OrderSide,
    OrderType,
)

app = FastAPI(title="NQ Futures Dashboard", version="1.0.0")

# Shared state
order_manager = OrderManager()
_ws_clients: list[WebSocket] = []


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ---------------------------------------------------------------------------
# WebSocket for live price updates
# ---------------------------------------------------------------------------
@app.websocket("/ws/price")
async def ws_price(websocket: WebSocket):
    await websocket.accept()
    _ws_clients.append(websocket)
    try:
        while True:
            await websocket.receive_text()  # keepalive
    except WebSocketDisconnect:
        _ws_clients.remove(websocket)


async def broadcast_tick(data: dict):
    """Called from main pipeline to push tick data to all WS clients."""
    msg = json.dumps(data, default=str)
    disconnected = []
    for ws in _ws_clients:
        try:
            await ws.send_text(msg)
        except Exception:
            disconnected.append(ws)
    for ws in disconnected:
        _ws_clients.remove(ws)


# ---------------------------------------------------------------------------
# REST API - Market Data
# ---------------------------------------------------------------------------
@app.get("/api/bars/{timeframe}")
def get_bars(
    timeframe: str = "1m",
    limit: int = Query(default=200, le=2000),
    db: Session = Depends(get_db),
):
    """Get OHLCV bars. timeframe: '1m' or '5m'."""
    model = Bar1m if timeframe == "1m" else Bar5m
    rows = (
        db.query(model)
        .filter(model.symbol == settings.symbol)
        .order_by(model.timestamp.desc())
        .limit(limit)
        .all()
    )
    return [
        {
            "timestamp": r.timestamp.isoformat(),
            "open": r.open,
            "high": r.high,
            "low": r.low,
            "close": r.close,
            "volume": r.volume,
            "vwap": r.vwap,
        }
        for r in reversed(rows)
    ]


@app.get("/api/indicators/{timeframe}")
def get_indicators(
    timeframe: str = "1m",
    limit: int = Query(default=200, le=2000),
    db: Session = Depends(get_db),
):
    """Get computed indicators."""
    rows = (
        db.query(Indicator)
        .filter(Indicator.symbol == settings.symbol, Indicator.timeframe == timeframe)
        .order_by(Indicator.timestamp.desc())
        .limit(limit)
        .all()
    )
    return [
        {
            "timestamp": r.timestamp.isoformat(),
            "ema_9": r.ema_9,
            "ema_21": r.ema_21,
            "sma_50": r.sma_50,
            "rsi_14": r.rsi_14,
            "macd": r.macd,
            "macd_signal": r.macd_signal,
            "macd_hist": r.macd_hist,
            "bb_upper": r.bb_upper,
            "bb_middle": r.bb_middle,
            "bb_lower": r.bb_lower,
            "atr_14": r.atr_14,
        }
        for r in reversed(rows)
    ]


# ---------------------------------------------------------------------------
# REST API - Orders & Positions
# ---------------------------------------------------------------------------
@app.get("/api/orders")
def get_orders(
    limit: int = Query(default=50, le=500),
    db: Session = Depends(get_db),
):
    """Get recent orders."""
    rows = db.query(Order).order_by(Order.created_at.desc()).limit(limit).all()
    return [
        {
            "id": r.id,
            "symbol": r.symbol,
            "side": r.side,
            "order_type": r.order_type,
            "quantity": r.quantity,
            "price": r.price,
            "status": r.status,
            "strategy": r.strategy,
            "created_at": r.created_at.isoformat() if r.created_at else None,
        }
        for r in rows
    ]


@app.post("/api/orders")
async def create_order(
    side: str,
    order_type: str = "market",
    quantity: int = 1,
    price: float | None = None,
    stop_price: float | None = None,
    strategy: str = "",
):
    """Submit a new order."""
    request = OrderRequest(
        symbol=settings.symbol,
        side=OrderSide(side),
        order_type=OrderType(order_type),
        quantity=quantity,
        price=price,
        stop_price=stop_price,
        strategy=strategy,
    )
    result = await order_manager.submit(request)
    return {
        "success": result.success,
        "order_id": result.order_id,
        "status": result.status.value,
        "message": result.message,
    }


@app.get("/api/positions")
def get_positions(db: Session = Depends(get_db)):
    rows = db.query(Position).all()
    return [
        {
            "symbol": r.symbol,
            "side": r.side,
            "quantity": r.quantity,
            "avg_price": r.avg_price,
            "unrealized_pnl": r.unrealized_pnl,
            "realized_pnl": r.realized_pnl,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Dashboard HTML
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
def dashboard():
    """Serve the main dashboard page."""
    template_path = Path(__file__).parent / "templates" / "dashboard.html"
    html = template_path.read_text()
    return HTMLResponse(content=html)
