# MCP Experiments

A demo repository showcasing integration between Snowflake and GitHub using Model Context Protocol (MCP).

## Projects

### FTSE 100 Data Pipeline

A data engineering pipeline for ingesting and managing FTSE 100 stock market data in Snowflake.

**Quick Links:**
- [Pipeline Documentation](pipelines/README.md) - Detailed setup and usage guide
- [Pipeline Script](pipelines/ftse100_ingest.py) - Python ingestion script
- [Ticker Configuration](config/ftse100_tickers.json) - FTSE 100 company tickers

This project provides automated data pipelines for collecting, processing, and storing FTSE 100 stock market data. The pipeline uses Yahoo Finance as the data source and stores the data in Snowflake for analysis.

## Architecture

### Data Sources
- **Yahoo Finance API** (via yfinance): Historical and real-time stock data for all FTSE 100 companies

### Database Schema

**Database**: `FINANCIAL_DATA`
**Schema**: `ftse_100`

#### Tables

1. **companies**
   - Reference data for all FTSE 100 companies
   - Columns: ticker, company_name, sector, market_cap, currency, exchange, is_active, created_at, updated_at

2. **daily_prices**
   - Daily OHLC (Open, High, Low, Close) price data
   - Columns: ticker, trade_date, open_price, high_price, low_price, close_price, adjusted_close, volume, ingestion_timestamp

3. **ingestion_log**
   - Pipeline execution logs
   - Columns: log_id, pipeline_name, run_timestamp, status, records_processed, error_message, execution_time_seconds

## Pipeline Overview

The FTSE 100 ingestion pipeline fetches stock market data from Yahoo Finance and loads it into Snowflake. See the [pipeline documentation](pipelines/README.md) for complete details on features, configuration, and usage.

## Setup

### Prerequisites
- Python 3.8+
- Snowflake account with `FINANCIAL_DATA` database and `ftse_100` schema
- Required permissions: CREATE TABLE, INSERT, SELECT

### Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Configure Snowflake connection:
Set the following environment variables:
```bash
export SNOWFLAKE_USER=your_username
export SNOWFLAKE_PASSWORD=your_password
export SNOWFLAKE_ACCOUNT=your_account
export SNOWFLAKE_WAREHOUSE=your_warehouse
```

Or create a `.env` file:
```
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_WAREHOUSE=your_warehouse
```

## Usage

### Run the FTSE 100 Ingestion Pipeline

```bash
python pipelines/ftse100_ingest.py
```

By default, the pipeline fetches the last 365 days of data. To customize the date range, modify the `run()` method parameters in the script.

### Example Queries

```sql
-- View company data
SELECT * FROM FINANCIAL_DATA.ftse_100.companies LIMIT 10;

-- View recent price data
SELECT * FROM FINANCIAL_DATA.ftse_100.daily_prices
WHERE trade_date >= DATEADD(day, -7, CURRENT_DATE())
ORDER BY trade_date DESC, ticker;

-- Check pipeline execution logs
SELECT * FROM FINANCIAL_DATA.ftse_100.ingestion_log
ORDER BY run_timestamp DESC;

-- Calculate daily returns
SELECT
    ticker,
    trade_date,
    close_price,
    LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date) as prev_close,
    ((close_price - LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date))
     / LAG(close_price) OVER (PARTITION BY ticker ORDER BY trade_date) * 100) as daily_return_pct
FROM FINANCIAL_DATA.ftse_100.daily_prices
WHERE trade_date >= DATEADD(day, -30, CURRENT_DATE())
ORDER BY ticker, trade_date;
```

## Pipeline Schedule

Recommended scheduling:
- **Daily**: Run after market close (after 4:30 PM GMT)
- **Initial Load**: Fetch 1-5 years of historical data
- **Incremental**: Fetch only new data since last run

## Monitoring

The pipeline logs all executions to the `ingestion_log` table with:
- Status (SUCCESS/FAILURE/PARTIAL)
- Number of records processed
- Execution time
- Error messages (if any)

## Future Enhancements

1. **Additional Data Sources**
   - Real-time/intraday data
   - Fundamental data (P/E ratios, dividends, earnings)
   - News and sentiment analysis

2. **Data Quality**
   - Data validation checks
   - Anomaly detection
   - Data quality metrics

3. **Performance**
   - Parallel processing for faster ingestion
   - Incremental loads (only new data)
   - Data partitioning by date

4. **Analytics**
   - Pre-calculated aggregations
   - Technical indicators (moving averages, RSI, MACD)
   - Views for common queries

## License

MIT License

## Contributing

Contributions are welcome! Please open an issue or submit a pull request. 
