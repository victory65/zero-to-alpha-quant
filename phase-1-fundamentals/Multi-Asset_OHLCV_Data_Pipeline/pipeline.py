import os, time, random, logging
from datetime import datetime
import yfinance as yf
import pandas as pd
import ccxt


class QuantDataPipeline:
    
    def __init__(self, storage_root: str = r"D:\zero-to-alpha-quant\phase-1-fundamentals\Multi-Asset_OHLCV_Data_Pipeline\data"):
        self.storage_root = storage_root
        self.log_dir = os.path.join(storage_root, "logs")
        
        # Setup logging
        self._setup_logging()
        
        self.universe = {
            "equities": ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA", "META", "TSLA", "BRK-B", "JPM", "V",
                         "MA", "UNH", "HD", "PG", "DIS", "XOM", "CVX", "PEP", "KO", "COST", "AVGO",
                         "ADBE", "CSCO", "ORCL", "CRM", "BAC", "WMT", "NFLX", "AMD", "INTC", "QCOM", 
                         "TXN", "AMGN", "HON", "NKE", "LOW", "SPY", "QQQ", "IWM", "DIA", "XLF", "XLK",
                         "XLV", "XLE", "XLI", "XLY", "XLP", "XLB", "XLRE", "XLU"],
            "crypto": ["BTC/USDT", "ETH/USDT", "BNB/USDT", "SOL/USDT", "XRP/USDT", "ADA/USDT", "DOGE/USDT",
                       "AVAX/USDT", "DOT/USDT", "LINK/USDT"],
            "forex": ["EURUSD=X", "GBPUSD=X", "USDJPY=X", "AUDUSD=X", "USDCAD=X"] 
        }
        
    def _setup_logging(self):
        os.makedirs(self.log_dir, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = os.path.join(self.log_dir, f"pipeline_run_{timestamp}.log")
        
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s | %(levelname)s | %(message)s',
            handlers=[
                logging.FileHandler(log_file, encoding='utf-8'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
        self.logger.info(f"Logging initialized → {log_file}")
    
    def verify_infrastructure(self):
        self.logger.info("Initializing storage infrastructure...")
        for asset_class in self.universe.keys():
            target_path = os.path.join(self.storage_root, asset_class)
            os.makedirs(target_path, exist_ok=True)
            self.logger.info(f"Directory ready: {target_path}")
        self.logger.info("Infrastructure validation completed.\n")
    
    def _sanitize_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        if df.empty:
            return df
            
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        elif len(df.columns) > 0 and isinstance(df.columns[0], tuple):
            df.columns = [col[0] for col in df.columns]
        
        df.columns = [str(col).lower() for col in df.columns]
        df = df.sort_index()
        df = df.ffill().bfill()
        return df
    
    def _save_to_parquet(self, df: pd.DataFrame, asset_class: str, filename: str):
        file_path = os.path.join(self.storage_root, asset_class, f"{filename}.parquet")
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        
        try:
            df.to_parquet(file_path, engine="pyarrow", compression="snappy")
            self.logger.info(f"SAVED: {file_path} | Shape: {df.shape} | Engine: pyarrow")
        except ImportError:
            try:
                df.to_parquet(file_path, engine="fastparquet", compression="snappy")
                self.logger.info(f"SAVED: {file_path} | Shape: {df.shape} | Engine: fastparquet")
            except ImportError:
                # Ultimate fallback
                df.to_parquet(file_path, compression="snappy")
                self.logger.warning(f"SAVED (default engine): {file_path} | Shape: {df.shape}")
    
    def _download_yfinance_asset(self, ticker: str, asset_class: str, start: str, end: str):
        max_retries = 3
        for attempt in range(max_retries):
            try:
                self.logger.info(f"[yFinance] Downloading {ticker} (Attempt {attempt + 1}/{max_retries})")
                
                raw_df = yf.download(
                    ticker, start=start, end=end, 
                    auto_adjust=True, actions=True, progress=False
                )
                
                if raw_df is None or raw_df.empty:
                    self.logger.warning(f"No data returned for {ticker}")
                    if attempt < max_retries - 1:
                        time.sleep(5)
                    continue
                
                raw_df.index = pd.to_datetime(raw_df.index)
                if raw_df.index.tz is None:
                    raw_df.index = raw_df.index.tz_localize('UTC')
                else:
                    raw_df.index = raw_df.index.tz_convert('UTC')
                
                clean_df = self._sanitize_dataframe(raw_df)
                clean_name = ticker.replace("=X", "").replace("-", "_").lower()
                
                self._save_to_parquet(clean_df, asset_class, clean_name)
                return
                
            except Exception as e:
                self.logger.error(f"Error downloading {ticker} (Attempt {attempt + 1}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(5)
        
        self.logger.error(f"Failed to fetch {ticker} after {max_retries} attempts.")
    
    def _download_crypto_asset(self, pair: str, asset_class: str, start_date: str):
        exchange = ccxt.binance({"enableRateLimit": True})
        max_retries = 3
        since = exchange.parse8601(f"{start_date}T00:00:00Z")
        
        for attempt in range(max_retries):
            try:
                self.logger.info(f"[CCXT/Binance] Downloading {pair} (Attempt {attempt + 1}/{max_retries})")
                
                raw_ohlcv = exchange.fetch_ohlcv(pair, timeframe="1d", since=since, limit=1000)
                
                if not raw_ohlcv:
                    self.logger.warning(f"No data returned for {pair}")
                    return
                
                columns = ["timestamp", "open", "high", "low", "close", "volume"]
                df = pd.DataFrame(raw_ohlcv, columns=columns)
                df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
                df.set_index("timestamp", inplace=True)
                
                clean_df = self._sanitize_dataframe(df)
                clean_name = pair.replace("/", "_").lower()
                
                self._save_to_parquet(clean_df, asset_class, clean_name)
                return
                
            except Exception as e:
                self.logger.error(f"Crypto error for {pair}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(5)
        
        self.logger.error(f"Failed to fetch {pair} after {max_retries} attempts.")
    
    def run_pipeline(self, start_date: str = "2021-01-01", end_date: str = None):
        if end_date is None:
            end_date = datetime.today().strftime("%Y-%m-%d")
        
        self.logger.info("=" * 70)
        self.logger.info(f"PIPELINE STARTED | {start_date} → {end_date}")
        self.logger.info("=" * 70)
        
        self.verify_infrastructure()
        
        for asset_class, tickers in self.universe.items():
            self.logger.info(f"Processing asset class: {asset_class.upper()}")
            for ticker in tickers:
                if asset_class in ["equities", "forex"]:
                    self._download_yfinance_asset(ticker, asset_class, start_date, end_date)
                elif asset_class == "crypto":
                    self._download_crypto_asset(ticker, asset_class, start_date)
                
                time.sleep(random.uniform(1.2, 2.8))
        
        self.logger.info("=" * 70)
        self.logger.info("PIPELINE COMPLETED SUCCESSFULLY")
        self.logger.info("=" * 70)


if __name__ == "__main__":
    pipeline = QuantDataPipeline()
    pipeline.run_pipeline(start_date="2026-05-22")