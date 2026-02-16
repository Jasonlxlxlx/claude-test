# NQ Futures Trading Pipeline

CME E-mini Nasdaq 100 (NQ) 自动交易数据管线。

## 架构

```
CME Data Feed ──> Feed Handler ──> PostgreSQL
    │                  │               │
    │              Bar Aggregator      │
    │              (1m / 5m)           │
    │                  │               │
    │           Indicator Calc    ─────┘
    │           (RSI, MACD, BB, EMA, ATR, OBV)
    │                  │
    └──> WebSocket ──> FastAPI Dashboard (localhost:8000)
                           │
                      Order Manager ──> Broker Adapter
                      (Risk Checks)    (Paper / IB)
```

## 模块说明

| 模块 | 说明 |
|------|------|
| `ingest/cme_client.py` | CME 数据源客户端（模拟 / Databento / IB） |
| `ingest/feed_handler.py` | Tick 聚合为 1m/5m OHLCV K线，批量写入 DB |
| `db/models.py` | SQLAlchemy ORM（ticks, bars, indicators, orders, positions） |
| `indicators/calculator.py` | 技术指标计算（EMA, SMA, RSI, MACD, BB, ATR, OBV, VWAP） |
| `trading/order_interface.py` | 下单接口（风控检查 + Paper/IB Broker Adapter） |
| `web/app.py` | FastAPI 仪表板 + REST API + WebSocket 实时推送 |

## 快速启动

```bash
# 1. 启动 PostgreSQL
docker compose up -d

# 2. 安装依赖
pip install -r requirements.txt

# 3. 配置环境变量
cp .env.example .env

# 4. 运行管线（默认模拟数据）
python main.py

# 5. 打开仪表板
# http://localhost:8000
```

## 数据源切换

在 `.env` 中设置 `DATA_SOURCE`:

| 值 | 说明 |
|----|------|
| `simulation` | 模拟数据（GBM 模型，开发测试用） |
| `databento` | Databento API（真实 CME 数据，需 API Key） |
| `ib_gateway` | Interactive Brokers TWS/Gateway（需 IB 账户） |

## API 端点

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/bars/{1m,5m}?limit=200` | 获取 OHLCV K线数据 |
| GET | `/api/indicators/{1m,5m}?limit=200` | 获取技术指标 |
| GET | `/api/orders?limit=50` | 获取订单列表 |
| POST | `/api/orders?side=buy&order_type=market&quantity=1` | 提交订单 |
| GET | `/api/positions` | 获取持仓 |
| WS | `/ws/price` | 实时价格推送 |
