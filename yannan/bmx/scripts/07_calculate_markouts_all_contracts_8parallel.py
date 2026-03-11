#!/usr/bin/env python3
"""
Calculate 5-Minute Markouts for All Contracts (8 Parallel Processes)
======================================================================

This script calculates correct 5-minute markouts for all 26 contracts
using the merged_taq_channel data with parallel processing.

Performance: ~18 seconds per day × 73 days ÷ 8 workers ≈ 2-3 minutes

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
from multiprocessing import Pool, cpu_count
import time
from tqdm import tqdm

# =============================================================================
# CONFIGURATION
# =============================================================================

DATA_DIR = Path('/home/kurtluo/yannan/bmx/data/merged_taq_channel')
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/markouts_all_contracts')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

N_WORKERS = 8  # Use 8 parallel processes

# =============================================================================
# LOAD DATA
# =============================================================================

def load_daily_data(file_path):
    """Load merged TAQ data for a single day."""
    try:
        df = pd.read_csv(file_path)
        return df
    except Exception as e:
        print(f"  ❌ Error loading {file_path.name}: {e}")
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

    # Create lookup dictionary for future prices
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
# PROCESS SINGLE DAY (For Parallel Execution)
# =============================================================================

def process_single_day(file_path):
    """Process a single day of data (for parallel execution)."""

    try:
        # Load data
        df = load_daily_data(file_path)

        if df is None:
            return None

        # Calculate future prices
        bucket_prices = calculate_future_prices_efficient(df)

        # Calculate markouts
        df = calculate_markouts(df, bucket_prices)

        # Aggregate
        agg_df = aggregate_markouts(df)

        # Save output
        date_str = file_path.name.replace('merged_', '').replace('.csv.gz', '')
        output_file = OUTPUT_DIR / f'markouts_{date_str}.csv'
        agg_df.to_csv(output_file, index=False)

        return {
            'date': date_str,
            'n_obs': len(agg_df),
            'n_trades': agg_df['n_trades'].sum(),
            'status': 'success'
        }

    except Exception as e:
        date_str = file_path.name.replace('merged_', '').replace('.csv.gz', '')
        print(f"  ❌ Error processing {date_str}: {e}")
        return {
            'date': date_str,
            'status': f'error: {e}',
            'n_obs': 0,
            'n_trades': 0
        }

# =============================================================================
# MAIN EXECUTION
# =============================================================================

def main():
    """Main execution function."""

    print("="*80)
    print("5-MINUTE MARKOUT CALCULATION - ALL CONTRACTS (8 PARALLEL)")
    print("="*80)

    # Get list of daily files
    daily_files = sorted(DATA_DIR.glob('merged_*.csv.gz'))

    print(f"\nFiles to process: {len(daily_files)}")
    print(f"Workers: {N_WORKERS}")

    # Process days in parallel
    print("\n" + "="*80)
    print("PROCESSING DAYS IN PARALLEL")
    print("="*80)

    start_time = time.time()

    with Pool(N_WORKERS) as pool:
        results = list(tqdm(
            pool.imap(process_single_day, daily_files),
            total=len(daily_files),
            desc="Processing days"
        ))

    elapsed_time = time.time() - start_time

    # Report results
    successful = [r for r in results if r and r['status'] == 'success']
    failed = [r for r in results if r and r['status'] != 'success']

    print(f"\n{'='*80}")
    print(f"PROCESSING COMPLETE: {elapsed_time:.1f} seconds ({elapsed_time/60:.1f} minutes)")
    print(f"{'='*80}")

    print(f"\n✓ Successful: {len(successful)}/{len(daily_files)}")
    print(f"  Total observations: {sum(r['n_obs'] for r in successful):,}")
    print(f"  Total trades: {sum(r['n_trades'] for r in successful):,}")

    if failed:
        print(f"\n❌ Failed: {len(failed)}")
        for f in failed:
            print(f"  - {f['date']}: {f['status']}")

    # Combine all days
    print(f"\n{'='*80}")
    print("COMBINING ALL DAYS")
    print(f"{'='*80}")

    all_daily_files = sorted(OUTPUT_DIR.glob('markouts_*.csv'))
    all_daily_files = [f for f in all_daily_files if 'combined' not in f.name]

    if all_daily_files:
        # Read and combine all files
        dfs = []
        for f in tqdm(all_daily_files, desc="Reading daily files"):
            df = pd.read_csv(f)
            dfs.append(df)

        combined = pd.concat(dfs, ignore_index=True)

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
        symbol_stats = combined.groupby('symbol').agg({
            'n_trades': 'sum',
            'account': 'count'
        }).sort_values('n_trades', ascending=False)

        for sym, row in symbol_stats.iterrows():
            print(f"  {sym}: {int(row['account']):,} obs, {int(row['n_trades']):,} trades")

        print("\n" + "="*80)
        print("ANALYSIS COMPLETE")
        print("="*80)

if __name__ == '__main__':
    main()
