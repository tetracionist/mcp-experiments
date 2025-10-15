"""
FTSE 100 Stock Data Ingestion Pipeline

This pipeline fetches historical stock data for all FTSE 100 companies
from Yahoo Finance and loads it into Snowflake.
"""

import logging
import time
from datetime import datetime, timedelta
from typing import List, Dict, Tuple
import yfinance as yf
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import os

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# FTSE 100 companies with their Yahoo Finance tickers
FTSE100_TICKERS = [
    # Financials
    "LLOY.L", "BARC.L", "NWG.L", "HSBA.L", "STAN.L", "PRU.L", "LSEG.L",
    "III.L", "LGEN.L", "AVGO.L", "DGE.L",
    # Energy
    "BP.L", "SHEL.L", "NG.L",
    # Consumer Goods
    "ULVR.L", "DGE.L", "RKT.L", "BATS.L", "IMB.L", "REL.L", "CCH.L",
    # Healthcare
    "AZN.L", "GSK.L", "HSMP.L",
    # Basic Materials
    "RIO.L", "AAL.L", "GLEN.L", "ANTO.L", "CRH.L",
    # Industrials
    "BA.L", "RR.L", "SMDS.L", "EXPN.L", "RTO.L", "IMB.L", "SGRO.L",
    "LAND.L", "WTB.L", "AHT.L", "BNZL.L", "CRDA.L", "AUTO.L", "FERG.L",
    # Consumer Services
    "BDEV.L", "SBRY.L", "AV.L", "TSCO.L", "CTEC.L", "WPP.L", "IHG.L",
    "NXT.L", "JD.L", "OCDO.L", "BMEB.L", "CCL.L", "AAF.L",
    # Technology
    "VOD.L", "BT-A.L", "SMIN.L", "EDV.L", "AUTO.L",
    # Utilities
    "NG.L", "SSE.L", "CPG.L", "UU.L", "SVT.L",
    # Telecommunications
    "VOD.L", "BT-A.L",
    # Real Estate
    "LAND.L", "SGRO.L",
    # Additional major FTSE 100 companies
    "AAL.L", "ABF.L", "ADM.L", "AHT.L", "ANTO.L", "AUTO.L", "AV.L",
    "AVV.L", "AZN.L", "BA.L", "BARC.L", "BATS.L", "BDEV.L", "BNZL.L",
    "BP.L", "BRBY.L", "BT-A.L", "CCH.L", "CCL.L", "CNA.L", "CPG.L",
    "CRDA.L", "CRH.L", "DCC.L", "DGE.L", "DPLM.L", "EDV.L", "ENT.L",
    "EXPN.L", "FCIT.L", "FERG.L", "FLTR.L", "FRAS.L", "GLEN.L", "GSK.L",
    "HLMA.L", "HLN.L", "HSBA.L", "HSMP.L", "IHG.L", "III.L", "IMI.L",
    "INF.L", "ITRK.L", "JD.L", "KGF.L", "LAND.L", "LGEN.L", "LLOY.L",
    "LSEG.L", "MNG.L", "MNDI.L", "MRO.L", "NG.L", "NWG.L", "NXT.L",
    "OCDO.L", "PHNX.L", "PRU.L", "PSH.L", "PSN.L", "PSON.L", "REL.L",
    "RIO.L", "RKT.L", "RMV.L", "RR.L", "RTO.L", "SBRY.L", "SDR.L",
    "SGE.L", "SGRO.L", "SHEL.L", "SKG.L", "SMIN.L", "SMDS.L", "SMT.L",
    "SN.L", "SPX.L", "SSE.L", "STAN.L", "SVT.L", "TSCO.L", "TW.L",
    "ULVR.L", "UU.L", "VOD.L", "WEIR.L", "WPP.L", "WTB.L"
]


class FTSE100Ingestion:
    """FTSE 100 data ingestion pipeline."""

    def __init__(self):
        """Initialize the pipeline with Snowflake connection."""
        self.pipeline_name = "ftse100_yahoo_finance"
        self.conn = None
        self.start_time = time.time()
        self.records_processed = 0

    def connect_to_snowflake(self) -> snowflake.connector.SnowflakeConnection:
        """Establish connection to Snowflake."""
        logger.info("Connecting to Snowflake...")

        try:
            conn = snowflake.connector.connect(
                user=os.getenv('SNOWFLAKE_USER'),
                password=os.getenv('SNOWFLAKE_PASSWORD'),
                account=os.getenv('SNOWFLAKE_ACCOUNT'),
                warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
                database='FINANCIAL_DATA',
                schema='ftse_100'
            )
            logger.info("Successfully connected to Snowflake")
            return conn
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {e}")
            raise

    def fetch_company_info(self, ticker: str) -> Dict:
        """Fetch company information from Yahoo Finance."""
        try:
            stock = yf.Ticker(ticker)
            info = stock.info

            return {
                'ticker': ticker,
                'company_name': info.get('longName', ticker),
                'sector': info.get('sector', 'Unknown'),
                'market_cap': info.get('marketCap'),
                'currency': info.get('currency', 'GBP'),
                'exchange': info.get('exchange', 'LSE'),
                'is_active': True,
                'created_at': datetime.now(),
                'updated_at': datetime.now()
            }
        except Exception as e:
            logger.warning(f"Failed to fetch info for {ticker}: {e}")
            return {
                'ticker': ticker,
                'company_name': ticker,
                'sector': 'Unknown',
                'market_cap': None,
                'currency': 'GBP',
                'exchange': 'LSE',
                'is_active': True,
                'created_at': datetime.now(),
                'updated_at': datetime.now()
            }

    def fetch_historical_data(self, ticker: str, start_date: str, end_date: str) -> pd.DataFrame:
        """Fetch historical price data from Yahoo Finance."""
        try:
            logger.info(f"Fetching data for {ticker}...")
            stock = yf.Ticker(ticker)
            df = stock.history(start=start_date, end=end_date)

            if df.empty:
                logger.warning(f"No data available for {ticker}")
                return pd.DataFrame()

            # Reset index to make Date a column
            df = df.reset_index()

            # Prepare data for Snowflake
            df['ticker'] = ticker
            df['ingestion_timestamp'] = datetime.now()

            # Rename columns to match Snowflake schema
            df = df.rename(columns={
                'Date': 'trade_date',
                'Open': 'open_price',
                'High': 'high_price',
                'Low': 'low_price',
                'Close': 'close_price',
                'Volume': 'volume'
            })

            # Add adjusted close (same as close if not available)
            if 'Adj Close' in df.columns:
                df = df.rename(columns={'Adj Close': 'adjusted_close'})
            else:
                df['adjusted_close'] = df['close_price']

            # Select only the columns we need
            df = df[['ticker', 'trade_date', 'open_price', 'high_price',
                    'low_price', 'close_price', 'adjusted_close', 'volume',
                    'ingestion_timestamp']]

            return df

        except Exception as e:
            logger.error(f"Failed to fetch data for {ticker}: {e}")
            return pd.DataFrame()

    def load_companies(self, companies: List[Dict]) -> int:
        """Load company reference data into Snowflake."""
        logger.info(f"Loading {len(companies)} companies...")

        df = pd.DataFrame(companies)

        cursor = self.conn.cursor()
        try:
            # Use MERGE to upsert company data
            cursor.execute("""
                MERGE INTO companies AS target
                USING (SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) AS source
                ON target.ticker = source.ticker
                WHEN MATCHED THEN UPDATE SET
                    company_name = source.company_name,
                    sector = source.sector,
                    market_cap = source.market_cap,
                    currency = source.currency,
                    exchange = source.exchange,
                    is_active = source.is_active,
                    updated_at = source.updated_at
                WHEN NOT MATCHED THEN INSERT (
                    ticker, company_name, sector, market_cap, currency,
                    exchange, is_active, created_at, updated_at
                )
                VALUES (
                    source.ticker, source.company_name, source.sector,
                    source.market_cap, source.currency, source.exchange,
                    source.is_active, source.created_at, source.updated_at
                )
            """)

            # Write dataframe to temp location then merge
            success, nchunks, nrows, _ = write_pandas(
                self.conn, df, 'companies', auto_create_table=False
            )

            logger.info(f"Successfully loaded {nrows} company records")
            return nrows

        except Exception as e:
            logger.error(f"Failed to load companies: {e}")
            raise
        finally:
            cursor.close()

    def load_prices(self, df: pd.DataFrame) -> int:
        """Load price data into Snowflake."""
        if df.empty:
            return 0

        try:
            success, nchunks, nrows, _ = write_pandas(
                self.conn, df, 'daily_prices', auto_create_table=False
            )

            logger.info(f"Successfully loaded {nrows} price records")
            return nrows

        except Exception as e:
            logger.error(f"Failed to load prices: {e}")
            raise

    def log_execution(self, status: str, records: int, error_msg: str = None):
        """Log the pipeline execution to Snowflake."""
        cursor = self.conn.cursor()
        try:
            execution_time = time.time() - self.start_time

            cursor.execute("""
                INSERT INTO ingestion_log (
                    pipeline_name, run_timestamp, status,
                    records_processed, error_message, execution_time_seconds
                )
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (
                self.pipeline_name,
                datetime.now(),
                status,
                records,
                error_msg,
                round(execution_time, 2)
            ))

            self.conn.commit()
            logger.info(f"Pipeline execution logged: {status}")

        except Exception as e:
            logger.error(f"Failed to log execution: {e}")
        finally:
            cursor.close()

    def run(self, start_date: str = None, end_date: str = None):
        """Run the complete ingestion pipeline."""
        logger.info("=" * 60)
        logger.info("Starting FTSE 100 Data Ingestion Pipeline")
        logger.info("=" * 60)

        # Default to last 1 year of data if not specified
        if not end_date:
            end_date = datetime.now().strftime('%Y-%m-%d')
        if not start_date:
            start_date = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')

        logger.info(f"Date range: {start_date} to {end_date}")

        try:
            # Connect to Snowflake
            self.conn = self.connect_to_snowflake()

            # Step 1: Fetch and load company information
            logger.info("\n" + "=" * 60)
            logger.info("Step 1: Fetching company information")
            logger.info("=" * 60)

            companies = []
            for ticker in FTSE100_TICKERS:
                company_info = self.fetch_company_info(ticker)
                companies.append(company_info)
                time.sleep(0.1)  # Rate limiting

            company_count = self.load_companies(companies)

            # Step 2: Fetch and load historical price data
            logger.info("\n" + "=" * 60)
            logger.info("Step 2: Fetching historical price data")
            logger.info("=" * 60)

            all_prices = []
            failed_tickers = []

            for i, ticker in enumerate(FTSE100_TICKERS, 1):
                logger.info(f"Processing {i}/{len(FTSE100_TICKERS)}: {ticker}")

                df = self.fetch_historical_data(ticker, start_date, end_date)

                if not df.empty:
                    all_prices.append(df)
                    self.records_processed += len(df)
                else:
                    failed_tickers.append(ticker)

                # Rate limiting
                time.sleep(0.5)

            # Combine all price data
            if all_prices:
                combined_df = pd.concat(all_prices, ignore_index=True)
                logger.info(f"\nTotal records to load: {len(combined_df)}")

                # Load in batches to avoid memory issues
                batch_size = 10000
                for i in range(0, len(combined_df), batch_size):
                    batch = combined_df.iloc[i:i+batch_size]
                    self.load_prices(batch)

            # Summary
            logger.info("\n" + "=" * 60)
            logger.info("Pipeline Execution Summary")
            logger.info("=" * 60)
            logger.info(f"Companies processed: {len(FTSE100_TICKERS)}")
            logger.info(f"Price records loaded: {self.records_processed}")
            logger.info(f"Execution time: {time.time() - self.start_time:.2f} seconds")

            if failed_tickers:
                logger.warning(f"Failed tickers: {', '.join(failed_tickers)}")

            # Log successful execution
            self.log_execution('SUCCESS', self.records_processed)

        except Exception as e:
            logger.error(f"Pipeline failed: {e}")
            self.log_execution('FAILURE', self.records_processed, str(e))
            raise

        finally:
            if self.conn:
                self.conn.close()
                logger.info("Snowflake connection closed")


def main():
    """Main entry point."""
    pipeline = FTSE100Ingestion()
    pipeline.run()


if __name__ == '__main__':
    main()
