# FTSE 100 Stock Data Ingestion Pipeline

A Python-based data pipeline for ingesting FTSE 100 stock market data from Yahoo Finance into Snowflake.

## Overview

This pipeline fetches historical and company information for all FTSE 100 constituents and loads the data into Snowflake tables for analysis. It uses the Yahoo Finance API (via yfinance) as the data source.

## Features

- **Complete FTSE 100 Coverage**: Fetches data for all 100 companies in the index
- **Company Reference Data**: Name, sector, market cap, currency, exchange
- **Historical Price Data**: Daily OHLC (Open, High, Low, Close) + Volume + Adjusted Close
- **Configurable Date Ranges**: Default 1-year lookback, customizable via parameters
- **Batch Processing**: Efficient loading with 10k records per batch
- **Idempotent Updates**: Company data uses MERGE for upsert operations
- **Comprehensive Logging**: Detailed execution logs with metrics
- **Rate Limiting**: Respects Yahoo Finance API limits (0.5s delay between requests)
- **Error Handling**: Graceful handling of missing data or API failures

## Database Schema

The pipeline writes to the following tables in `FINANCIAL_DATA.ftse_100`:

### companies
Reference data for FTSE 100 companies
- `ticker` (VARCHAR) - Stock ticker symbol
- `company_name` (VARCHAR) - Full company name
- `sector` (VARCHAR) - Industry sector
- `market_cap` (NUMBER) - Market capitalization in GBP
- `currency` (VARCHAR) - Trading currency
- `exchange` (VARCHAR) - Stock exchange
- `is_active` (BOOLEAN) - Currently in FTSE 100
- `created_at` (TIMESTAMP) - Record creation timestamp
- `updated_at` (TIMESTAMP) - Last update timestamp

### daily_prices
Historical daily price data
- `ticker` (VARCHAR) - Stock ticker symbol
- `trade_date` (DATE) - Trading date
- `open_price` (NUMBER) - Opening price
- `high_price` (NUMBER) - Highest price
- `low_price` (NUMBER) - Lowest price
- `close_price` (NUMBER) - Closing price
- `adjusted_close` (NUMBER) - Adjusted closing price
- `volume` (NUMBER) - Trading volume
- `ingestion_timestamp` (TIMESTAMP) - Data ingestion time

### ingestion_log
Pipeline execution logs
- `log_id` (NUMBER) - Unique log identifier
- `pipeline_name` (VARCHAR) - Name of pipeline
- `run_timestamp` (TIMESTAMP) - Pipeline run time
- `status` (VARCHAR) - SUCCESS/FAILURE/PARTIAL
- `records_processed` (NUMBER) - Total records processed
- `error_message` (VARCHAR) - Error details if failed
- `execution_time_seconds` (NUMBER) - Execution duration

## Prerequisites

- Python 3.8+
- Snowflake account with:
  - Database: `FINANCIAL_DATA`
  - Schema: `ftse_100`
  - Tables: `companies`, `daily_prices`, `ingestion_log` (created via Snowflake MCP)
- Required Python packages (see `requirements.txt`)

## Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Set environment variables for Snowflake connection:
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

### Basic Usage

Run the pipeline with default settings (last 365 days of data):

```bash
python pipelines/ftse100_ingest.py
```

### Custom Date Range

To customize the date range, modify the `run()` method call in the script:

```python
if __name__ == '__main__':
    pipeline = FTSE100Ingestion()
    pipeline.run(start_date='2020-01-01', end_date='2025-01-01')
```

### Pipeline Execution Flow

1. **Connect to Snowflake** - Establish database connection
2. **Fetch Company Information** - Retrieve metadata for all FTSE 100 companies
3. **Load Company Data** - Upsert company records using MERGE
4. **Fetch Historical Prices** - Download OHLC data for each company
5. **Load Price Data** - Batch insert price records (10k per batch)
6. **Log Execution** - Record pipeline metrics and status

## Configuration

### Ticker Configuration

FTSE 100 company tickers are defined in `config/ftse100_tickers.json`:

```json
{
  "last_updated": "2025-01-15",
  "description": "FTSE 100 constituent companies with Yahoo Finance ticker symbols",
  "total_companies": 100,
  "companies": [
    {"ticker": "III.L", "name": "3i Group", "sector": "Financials"},
    ...
  ]
}
```

### Pipeline Parameters

Key parameters in the `FTSE100Ingestion` class:

- `pipeline_name` - Identifier for logging (default: "ftse100_yahoo_finance")
- `batch_size` - Records per batch for price loading (default: 10000)
- Rate limiting delay: 0.5 seconds between ticker requests

## Monitoring

### Check Pipeline Logs

```sql
SELECT * FROM FINANCIAL_DATA.ftse_100.ingestion_log
ORDER BY run_timestamp DESC;
```

### View Latest Company Data

```sql
SELECT * FROM FINANCIAL_DATA.ftse_100.companies
WHERE is_active = TRUE
ORDER BY ticker;
```

### Check Recent Price Data

```sql
SELECT ticker, trade_date, close_price, volume
FROM FINANCIAL_DATA.ftse_100.daily_prices
WHERE trade_date >= DATEADD(day, -7, CURRENT_DATE())
ORDER BY trade_date DESC, ticker;
```

## Scheduling

### Recommended Schedule

- **Daily Updates**: Run after LSE market close (after 4:30 PM GMT)
- **Initial Load**: Fetch 1-5 years of historical data
- **Incremental**: Only new data since last run

### Cron Example

Run daily at 6 PM GMT:
```bash
0 18 * * * cd /path/to/project && python pipelines/ftse100_ingest.py >> logs/pipeline.log 2>&1
```

## Error Handling

The pipeline handles common errors gracefully:

- **Missing Data**: Logs warning and continues with next ticker
- **API Failures**: Catches exceptions and logs failed tickers
- **Connection Issues**: Logs error and updates ingestion_log with FAILURE status
- **Partial Failures**: Continues processing and marks successful completions

Failed tickers are logged at the end of execution for review.

## Performance

Typical execution metrics:
- **Companies**: ~100 companies processed
- **Price Records**: ~25,000 records/year (100 companies × 250 trading days)
- **Execution Time**: ~10-15 minutes for 1 year of data
- **Rate Limiting**: 0.5s delay × 100 companies = ~50 seconds overhead

## Troubleshooting

### Common Issues

**Issue**: `snowflake.connector.errors.ProgrammingError`
- **Solution**: Check Snowflake credentials and table permissions

**Issue**: No data returned for certain tickers
- **Solution**: Verify ticker symbols in `config/ftse100_tickers.json` match Yahoo Finance

**Issue**: Rate limit errors from Yahoo Finance
- **Solution**: Increase delay in `time.sleep()` calls

**Issue**: Memory errors with large datasets
- **Solution**: Reduce `batch_size` parameter or limit date range

## Future Enhancements

- Incremental loads (fetch only new data since last run)
- Parallel processing for faster ingestion
- Data quality validation and anomaly detection
- Support for intraday/real-time data
- Fundamental data integration (P/E ratios, dividends, earnings)
- Technical indicators calculation (moving averages, RSI, MACD)
- Email/Slack notifications for pipeline failures
- Retry logic with exponential backoff

## Contributing

Contributions are welcome! Please ensure:
- Code follows PEP 8 style guidelines
- New features include appropriate logging
- Configuration changes are documented
- Error handling is comprehensive

## License

MIT License
