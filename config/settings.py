"""Application settings loaded from environment variables."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Database
    database_url: str = "postgresql://nqtrader:nqtrader123@localhost:5432/nq_futures"

    # CME Data Source: "simulation" | "databento" | "ib_gateway"
    data_source: str = "simulation"

    # Databento
    databento_api_key: str = ""

    # Interactive Brokers
    ib_host: str = "127.0.0.1"
    ib_port: int = 7497
    ib_client_id: int = 1

    # Trading
    trading_enabled: bool = False
    trading_mode: str = "paper"  # "paper" | "live"

    # Web
    web_host: str = "0.0.0.0"
    web_port: int = 8000

    # NQ Contract
    symbol: str = "NQ"
    exchange: str = "CME"
    contract_month: str = "202603"  # Current front month

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


settings = Settings()
