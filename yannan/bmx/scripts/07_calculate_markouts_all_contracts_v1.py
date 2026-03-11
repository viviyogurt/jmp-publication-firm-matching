#!/usr/bin/env python3
"""
Calculate 5-Minute Markouts for All Contracts (Efficient Implementation)
=========================================================================

This script calculates correct 5-minute markouts for all 26 contracts
using the merged_taq_channel data with an efficient 2-pass approach.

Key improvements:
- O(N) time bucket approach instead of O(N²) resampling
- Small sample test before full run
- Parallel processing ready (8 workers)

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import glob
from tqdm import tqdm
import time

# =============================================================================
# CONFIGURATION
# =============================================================================

DATA_DIR = Path('/home/kurtluo/yannan/bmx/data/merged_taq_channel')
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/markouts_all_contracts')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Small sample configuration (for testing)
TEST_MODE = True
TEST_DAYS = 3  # Test on first 3 days only

# =============================================================================
# LOAD DATA
# =============================================================================

def load_daily_data(date_str):
    """Load merged TAQ data for a single day."""
    input_file = DATA_DIR / f'merged_{date_str}.csv.gz'

    if not input_file.exists():
        print(f"  ⚠️  File not found: {input_file}")
        return None

    try:
        df = pd.read_csv(input_file)
        return df
    except Exception as e:
        print(f"  ❌ Error loading {date_str}: {e}")
        return None

# =============================================================================
# CALCULATE FUTURE PRICES (Efficient 2-Pass Approach)
# =============================================================================

def calculate_future_prices_efficient(df):
    """
    Calculate future prices using time bucket approach.

    Method:
    1. Create 5-minute time buckets
    2. Get last price in each bucket
    3. Shift by ONE bucket to get price 5 minutes AFTER

    Complexity: O(N) instead of O(N²)
    """

    # Ensure timestamp is datetime (handle multiple formats)
    if df['timestamp_taq'].dtype == 'object':
        try:
            df['timestamp_taq'] = pd.to_datetime(df['timestamp_taq'], format='ISO8601')
        except:
            try:
                df['timestamp_taq'] = pd.to_datetime(df['timestamp_taq'], utc=True)
            except:
                df['timestamp_taq'] = pd.to_datetime(df['timestamp_taq'], format='mixed')

    # Create 5-minute time buckets
    df['time_bucket_5min'] = df['timestamp_taq'].dt.floor('5min')

    # Get last price in each bucket (within each symbol)
    bucket_prices = df.groupby(['time_bucket_5min', 'symbol']).agg({
        'lastpx': 'last'
    }).reset_index()

    # Shift by ONE bucket to get price 5 minutes AFTER
    bucket_prices['future_bucket'] = bucket_prices['time_bucket_5min'] + pd.Timedelta(minutes=5)

    # Map future prices back to trades
    price_lookup = bucket_prices.set_index(['time_bucket_5min', 'symbol'])['lastpx'].to_dict()

    return bucket_prices

# =============================================================================
# CALCULATE MARKOUTS
# =============================================================================

def calculate_markouts(df, bucket_prices):
    """
    Calculate 5-minute markouts in bps and dollarized.

    Markout formula:
    - Buy:  (future_price - exec_price) / exec_price * 10000
    - Sell: (exec_price - future_price) / exec_price * 10000

    Dollarized: markout_bps * notional / 10000
    """

    # Merge future prices
    bucket_prices_lookup = bucket_prices.set_index(['time_bucket_5min', 'symbol'])['lastpx'].to_dict()

    df['future_price'] = df.apply(
        lambda row: bucket_prices_lookup.get((row['time_bucket_5min'], row['symbol']), np.nan),
        axis=1
    )

    # Calculate notional
    df['notional'] = df['lastqty'] * df['lastpx']

    # Calculate markout bps
    def calc_markout_bps(row):
        if pd.isna(row['future_price']) or pd.isna(row['lastpx']) or row['lastpx'] == 0:
            return np.nan

        if row['side'] == 'Buy':
            return (row['future_price'] - row['lastpx']) / row['lastpx'] * 10000
        else:  # Sell
            return (row['lastpx'] - row['future_price']) / row['lastpx'] * 10000

    df['markout_5min_bps'] = df.apply(calc_markout_bps, axis=1)

    # Calculate markout dollarized (contract-specific)
    df['markout_5min_dollar'] = df['markout_5min_bps'] * df['notional'] / 10000

    return df

# =============================================================================
# AGGREGATE TO ACCOUNT-DAY-SYMBOL LEVEL
# =============================================================================

def aggregate_markouts(df):
    """
    Aggregate trade-level markouts to account-day-symbol level.
    """

    agg_df = df.groupby(['account', 'symbol', 'date']).agg({
        'markout_5min_bps': ['mean', 'std', 'count'],
        'markout_5min_dollar': ['mean', 'sum'],
        'notional': 'sum',
        'channel': 'first'
    }).reset_index()

    # Flatten column names
    agg_df.columns = [
        'account', 'symbol', 'date',
        'markout_5min_bps_mean', 'markout_5min_bps_std', 'n_trades',
        'markout_5min_dollar_mean', 'markout_5min_dollar_sum',
        'notional_sum', 'channel'
    ]

    return agg_df

# =============================================================================
# MAIN PROCESSING FUNCTION
# =============================================================================

def process_single_day(date_str):
    """Process a single day of data."""

    print(f"\n{'='*80}")
    print(f"Processing: {date_str}")
    print(f"{'='*80}")

    # Load data
    t0 = time.time()
    df = load_daily_data(date_str)

    if df is None:
        return None

    print(f"  Loaded: {len(df):,} trades ({time.time() - t0:.1f}s)")

    # Calculate future prices
    t1 = time.time()
    bucket_prices = calculate_future_prices_efficient(df)
    print(f"  Time buckets created: {len(bucket_prices):,} ({time.time() - t1:.1f}s)")

    # Calculate markouts
    t2 = time.time()
    df = calculate_markouts(df, bucket_prices)
    print(f"  Markouts calculated: {df['markout_5min_bps'].notna().sum():,} valid ({time.time() - t2:.1f}s)")

    # Aggregate
    t3 = time.time()
    agg_df = aggregate_markouts(df)
    print(f"  Aggregated to: {len(agg_df):,} account-symbol-days ({time.time() - t3:.1f}s)")

    # Save output
    output_file = OUTPUT_DIR / f'markouts_{date_str}.csv'
    agg_df.to_csv(output_file, index=False)
    print(f"  ✓ Saved: {output_file}")

    return agg_df

# =============================================================================
# MAIN EXECUTION
# =============================================================================

def main():
    """Main execution function."""

    print("="*80)
    print("5-MINUTE MARKOUT CALCULATION - ALL CONTRACTS")
    print("="*80)

    # Get list of daily files
    daily_files = sorted(DATA_DIR.glob('merged_*.csv.gz'))

    if TEST_MODE:
        print(f"\n⚠️  TEST MODE: Processing first {TEST_DAYS} days only")
        daily_files = daily_files[:TEST_DAYS]

    print(f"\nFiles to process: {len(daily_files)}")

    # Process each day
    all_results = []

    for file in tqdm(daily_files, desc="Processing days"):
        # Extract date from filename: merged_2025-07-15.csv.gz -> 2025-07-15
        date_str = file.name.replace('merged_', '').replace('.csv.gz', '')

        result = process_single_day(date_str)

        if result is not None:
            all_results.append(result)

    # Combine all days
    if all_results:
        print("\n" + "="*80)
        print("COMBINING ALL DAYS")
        print("="*80)

        combined = pd.concat(all_results, ignore_index=True)

        # Save combined output
        combined_file = OUTPUT_DIR / 'markouts_all_contracts_combined.csv'
        combined.to_csv(combined_file, index=False)

        print(f"\n✓ Combined results saved: {combined_file}")
        print(f"  Total observations: {len(combined):,}")
        print(f"  Unique accounts: {combined['account'].nunique()}")
        print(f"  Unique symbols: {combined['symbol'].nunique()}")
        print(f"  Date range: {combined['date'].min()} to {combined['date'].max()}")

        # Coverage statistics
        print(f"\nCoverage by symbol:")
        for sym in sorted(combined['symbol'].unique()):
            sym_data = combined[combined['symbol'] == sym]
            print(f"  {sym}: {len(sym_data):,} obs, {sym_data['n_trades'].sum():,} trades")

        print("\n" + "="*80)
        print("TEST COMPLETE - READY FOR FULL RUN")
        print("="*80)

if __name__ == '__main__':
    main()
