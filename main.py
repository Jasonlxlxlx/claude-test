"""
NQ Futures Trading Pipeline - Main Entry Point

Starts all components:
  1. CME data feed (simulation / databento / IB)
  2. Feed handler (tick -> bar aggregation -> DB)
  3. Indicator calculator (bar -> indicators -> DB)
  4. FastAPI web dashboard (charts + order management)

Usage:
    # Start PostgreSQL first:
    docker compose up -d

    # Run the pipeline:
    python main.py

    # Dashboard available at http://localhost:8000
"""

import asyncio
import signal
import sys
import threading

import uvicorn
from loguru import logger

from config.settings import settings
from db.models import init_db
from indicators.calculator import IndicatorCalculator
from ingest.cme_client import create_feed
from ingest.feed_handler import FeedHandler
from web.app import app, broadcast_tick


# Configure logging
logger.remove()
logger.add(
    sys.stderr,
    format="<green>{time:HH:mm:ss}</green> | <level>{level:<7}</level> | <cyan>{name}</cyan> - {message}",
    level="INFO",
)
logger.add("logs/nq_pipeline.log", rotation="100 MB", retention="7 days", level="DEBUG")


async def run_pipeline():
    """Main pipeline loop."""
    logger.info("=" * 60)
    logger.info("  NQ Futures Trading Pipeline")
    logger.info("  Data source: {}", settings.data_source)
    logger.info("  Symbol: {} ({})", settings.symbol, settings.contract_month)
    logger.info("  Trading: {} ({})", settings.trading_enabled, settings.trading_mode)
    logger.info("  Dashboard: http://{}:{}", settings.web_host, settings.web_port)
    logger.info("=" * 60)

    # Initialize database tables
    try:
        init_db()
        logger.info("Database initialized")
    except Exception as e:
        logger.warning("Database init skipped (start Postgres with: docker compose up -d): {}", e)

    # Create components
    feed = create_feed()
    handler = FeedHandler(batch_size=50)
    calculator = IndicatorCalculator()

    # Wire the pipeline: feed -> handler -> calculator
    feed.on_tick(handler.handle_tick)

    # Wire bar events to indicator calculator
    handler.on_bar_1m(calculator.on_bar_1m)
    handler.on_bar_5m(calculator.on_bar_5m)

    # Wire ticks to WebSocket broadcast
    async def on_tick_ws(tick):
        await broadcast_tick({
            "symbol": tick.symbol,
            "price": tick.price,
            "size": tick.size,
            "side": tick.side,
            "timestamp": tick.timestamp.isoformat(),
        })

    feed.on_tick(on_tick_ws)

    # Connect and stream
    await feed.connect()

    # Handle graceful shutdown
    stop_event = asyncio.Event()

    def handle_signal():
        logger.info("Shutdown signal received...")
        stop_event.set()

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_signal)

    # Run feed streaming
    feed_task = asyncio.create_task(feed.stream())

    # Wait for shutdown
    await stop_event.wait()

    # Cleanup
    await feed.disconnect()
    await handler.flush()
    feed_task.cancel()
    logger.info("Pipeline stopped")


def start_web_server():
    """Run FastAPI in a background thread."""
    uvicorn.run(
        app,
        host=settings.web_host,
        port=settings.web_port,
        log_level="warning",
    )


def main():
    # Start web server in background thread
    web_thread = threading.Thread(target=start_web_server, daemon=True)
    web_thread.start()
    logger.info("Web dashboard starting on http://{}:{}", settings.web_host, settings.web_port)

    # Run main pipeline
    asyncio.run(run_pipeline())


if __name__ == "__main__":
    main()
