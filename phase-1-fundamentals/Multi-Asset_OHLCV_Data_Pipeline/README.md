# Multi-Asset OHLCV Data Pipeline

A robust, object-oriented data engineering pipeline designed to ingest, sanitize, and serialize daily historical OHLCV (Open, High, Low, Close, Volume) data across multiple asset classes: Equities, Cryptocurrencies, and Forex. 

The system enforces strict data integrity rules, handles API anomalies gracefully, and optimizes storage footprints using compressed binary Parquet files.

## 🚀 Key Features

- **Object-Oriented Architecture:** Designed cleanly within an extensible class structure to handle completely independent ingestion rules across different web-data providers.
- **Multi-Asset Universe (65 Assets):** Automatically tracks and aggregates historical daily bars for 50 major US Equities/ETFs, 10 high-liquidity Crypto pairs (via Binance), and 5 structural Forex pairs.
- **Fail-Safe Network Engine:** Built with localized `max_retries` loops and polymorphic exception handlers to absorb temporary API timeouts or rate limits without crashing the orchestrator.
- **Advanced Data Sanitation Engine:** - Dynamically flattens changing multi-index column headers returned by data providers.
  - Aligns global clocks by normalizing varying exchange-level timezones into strict UTC.
  - Employs professional market-data cleaning procedures (`ffill` and `bfill`) to eliminate sparse data gaps.
- **High-Performance Persistence:** Serializes processed dataframes into binary `.parquet` files using Snappy compression via `pyarrow`/`fastparquet` engines for lightning-fast disk I/O in quantitative research.
- **Production Logs:** Generates persistent runtime text-logs mapping shape mutations and connection statuses across all data workers.

## 📦 Tech Stack

- **Language:** Python 3.13+
- **Data Engineering:** Pandas, PyArrow, FastParquet
- **API Drivers:** yFinance (Equities/Forex), CCXT (Crypto/Binance public endpoints)
- **Infrastructure Core:** OS, Logging, Time, Random

## 📂 Database Layout
The pipeline dynamically builds out the following localized file grid on execution:
```text
data/
├── crypto/   # e.g., btc_usdt.parquet, eth_usdt.parquet
├── equities/ # e.g., aapl.parquet, msft.parquet, spy.parquet
└── forex/    # e.g., eurusd.parquet, gbpusd.parquet