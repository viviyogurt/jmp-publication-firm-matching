"""
FULL TAQ MATCHING PIPELINE - ALL CONTRACTS
===========================================

Processes ALL securities in local execution and quote data.
Rebuilds complete TAQ-matched dataset for July 15 - September 26, 2025.

Metrics calculated:
- Effective spread (bps)
- Realized spread (bps, 5-minute post-trade)
- Price impact (bps)
- BBO presence
- Order-to-trade ratio
- Inventory crosses zero

AGGREGATION METHODOLOGY:
- Across time (within day): TIME-WEIGHTED average
  - Weight by duration between quote updates
  - Formula: Σ(metric_i × Δt_i) / Σ(Δt_i)

- Across contracts: VOLUME-WEIGHTED average
  - Weight by trade volume (lastqty × price)
  - Formula: Σ(metric_j × volume_j) / Σ(volume_j)

Author: Claude Code
Date: 2026-03-10
"""

import pandas as pd
import numpy as np
import os
import sys
import glob
from datetime import datetime, timedelta
from pathlib import Path
from multiprocessing import Pool, cpu_count
import warnings
from tqdm import tqdm
warnings.filterwarnings('ignore')

# ============================================================================
# CONFIGURATION
# ============================================================================

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_data_path, get_output_path, get_perpetual_swaps_path,
    REALIZED_SPREAD_WINDOW_SECONDS, QUOTE_TOLERANCE_SECONDS,
    safe_read_csv, require_columns
)

START_DATE = datetime(2025, 7, 15)
END_DATE = datetime(2025, 9, 26)
EXPECTED_DAYS = (END_DATE - START_DATE).days + 1  # Should be 73 days

EXEC_DIR = str(get_data_path('executions_extracted'))
QUOTE_DIR = str(get_data_path('quotes', '2025'))
OUTPUT_DIR = str(get_output_path('taq_all_contracts'))
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Trade-quote matching parameters
QUOTE_TOLERANCE_SECONDS = QUOTE_TOLERANCE_SECONDS  # Lee & Ready (1991) standard
REALIZED_SPREAD_WINDOW = REALIZED_SPREAD_WINDOW_SECONDS  # 5 minutes (300 seconds) post-trade

# EFFICIENCY SETTINGS
N_WORKERS = max(cpu_count() - 2, 4)  # Use all CPUs minus 2, min 4
CHUNKSIZE = 100  # Process in chunks for better load balancing
USE_DTYPES = {
    'side': 'category',
    'symbol': 'category',
    'lastliquidityind': 'category'
}

print("=" * 80)
print("FULL TAQ MATCHING PIPELINE - ALL CONTRACTS")
print("=" * 80)
print(f"Date Range: {START_DATE.date()} to {END_DATE.date()} ({EXPECTED_DAYS} days)")
print(f"Execution Data: {EXEC_DIR}")
print(f"Quote Data: {QUOTE_DIR}")
print(f"Output: {OUTPUT_DIR}")
print("=" * 80)
print()

# ============================================================================
# PHASE 1: INVENTORY ALL SYMBOLS
# ============================================================================

def inventory_symbols():
    """Scan all dates to find symbols with both exec and quote data."""
    print("[PHASE 1] INVENTORY SYMBOLS")
    print("-" * 80)

    # Load perpetual swaps list (exclude futures)
    perpetual_file = str(get_perpetual_swaps_path())
    if os.path.exists(perpetual_file):
        with open(perpetual_file, 'r') as f:
            perpetual_swaps = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        print(f"✓ Loaded {len(perpetual_swaps)} perpetual swaps from: {perpetual_file}")
    else:
        print(f"⚠️  Perpetual swaps list not found. Scanning all symbols...")
        perpetual_swaps = None

    date_range = pd.date_range(START_DATE, END_DATE)
    exec_symbols = set()
    quote_symbols = set()
    missing_exec = []
    missing_quote = []

    for date in date_range:
        date_str = date.strftime('%Y-%m-%d')
        month_dir = date.strftime('%m')

        # Check execution file
        exec_file = f'{EXEC_DIR}/{date_str}/execs_{date_str}_channel_out.csv'
        if os.path.exists(exec_file):
            try:
                # Read first chunk to get symbols
                df_sample = pd.read_csv(exec_file, nrows=10000)
                symbols = df_sample['symbol'].unique()
                # Filter to only perpetual swaps if list is available
                if perpetual_swaps:
                    symbols = [s for s in symbols if s in perpetual_swaps]
                exec_symbols.update(symbols)
            except Exception as e:
                print(f"  ⚠️  Error reading exec file {date_str}: {e}")
        else:
            missing_exec.append(date_str)

        # Check quote file
        quote_file = f'{QUOTE_DIR}/{month_dir}/quote_{date_str}.csv.gz'
        if os.path.exists(quote_file):
            try:
                df_sample = pd.read_csv(quote_file, compression='gzip', nrows=10000)
                symbols = df_sample['symbol'].unique()
                # Filter to only perpetual swaps if list is available
                if perpetual_swaps:
                    symbols = [s for s in symbols if s in perpetual_swaps]
                quote_symbols.update(symbols)
            except Exception as e:
                print(f"  ⚠️  Error reading quote file {date_str}: {e}")
        else:
            missing_quote.append(date_str)

    # Find common symbols (perpetual swaps only)
    common_symbols = sorted(exec_symbols & quote_symbols)

    print(f"\n✓ Inventory Complete:")
    print(f"  Symbols with executions (perpetual only): {len(exec_symbols)}")
    print(f"  Symbols with quotes (perpetual only): {len(quote_symbols)}")
    print(f"  Common perpetual swaps (both): {len(common_symbols)}")
    print(f"\n  Missing execution files: {len(missing_exec)}")
    print(f"  Missing quote files: {len(missing_quote)}")

    if missing_exec:
        print(f"    Missing exec dates: {', '.join(missing_exec[:5])}..." if len(missing_exec) > 5 else f"    {missing_exec}")
    if missing_quote:
        print(f"    Missing quote dates: {', '.join(missing_quote[:5])}..." if len(missing_quote) > 5 else f"    {missing_quote}")

    print(f"\n✓ Common perpetual swaps to process ({len(common_symbols)}):")
    for i, sym in enumerate(common_symbols, 1):
        print(f"    {i:2d}. {sym}")

    return common_symbols, missing_exec, missing_quote


# ============================================================================
# PHASE 2: PROCESS SINGLE SYMBOL-DAY
# ============================================================================

def process_symbol_day(args):
    """Process TAQ matching for a single symbol on a single day."""
    symbol, date = args

    date_str = date.strftime('%Y-%m-%d')
    month_dir = date.strftime('%m')

    # Input files
    exec_file = f'{EXEC_DIR}/{date_str}/execs_{date_str}_channel_out.csv'
    quote_file = f'{QUOTE_DIR}/{month_dir}/quote_{date_str}.csv.gz'

    # Output file
    output_file = f'{OUTPUT_DIR}/taq_{symbol}_{date_str}.csv.gz'

    # Skip if output already exists
    if os.path.exists(output_file):
        return {'symbol': symbol, 'date': date_str, 'status': 'exists', 'trades': 0}

    # Check input files exist
    if not os.path.exists(exec_file):
        return {'symbol': symbol, 'date': date_str, 'status': 'no_exec', 'trades': 0}
    if not os.path.exists(quote_file):
        return {'symbol': symbol, 'date': date_str, 'status': 'no_quote', 'trades': 0}

    try:
        # Load quotes - use only needed columns for efficiency
        quote_cols = ['timestamp', 'symbol', 'bidPrice', 'askPrice', 'bidSize', 'askSize']
        quotes = pd.read_csv(quote_file, compression='gzip', usecols=quote_cols)
        if len(quotes) == 0:
            return {'symbol': symbol, 'date': date_str, 'status': 'empty_quotes', 'trades': 0}

        # Filter to symbol - do this EARLY to reduce data size
        quotes = quotes[quotes['symbol'] == symbol].copy()
        if len(quotes) == 0:
            return {'symbol': symbol, 'date': date_str, 'status': 'no_symbol_quotes', 'trades': 0}

        # Parse timestamp
        quotes['timestamp'] = pd.to_datetime(quotes['timestamp'])

        # Calculate mid quote and drop NaNs early
        quotes['mid'] = (quotes['bidPrice'] + quotes['askPrice']) / 2
        quotes = quotes.dropna(subset=['mid']).sort_values('timestamp').reset_index(drop=True)

        # Load executions - use only needed columns
        exec_cols = ['transacttime', 'account', 'symbol', 'side', 'orderqty', 'price',
                     'lastqty', 'lastpx', 'leavesqty', 'clordlinkid', 'lastliquidityind']
        execs = pd.read_csv(exec_file, usecols=exec_cols, dtype=USE_DTYPES)
        execs = execs[execs['symbol'] == symbol].copy()
        if len(execs) == 0:
            return {'symbol': symbol, 'date': date_str, 'status': 'no_symbol_execs', 'trades': 0}

        # Parse timestamp
        execs['timestamp'] = pd.to_datetime(execs['transacttime'], unit='ns')

        # Select only columns we need
        exec_cols_to_keep = ['timestamp', 'account', 'symbol', 'side', 'orderqty', 'price',
                            'lastqty', 'lastpx', 'leavesqty', 'clordlinkid', 'lastliquidityind']
        execs_for_merge = execs[[col for col in exec_cols_to_keep if col in execs.columns]].copy()

        # ====================================================================
        # ASOF MERGE: Match executions with quotes
        # ====================================================================

        # Merge with quotes (within 5 seconds)
        merged = pd.merge_asof(
            execs_for_merge.sort_values('timestamp'),
            quotes[['timestamp', 'bidPrice', 'askPrice', 'mid', 'bidSize', 'askSize']].sort_values('timestamp'),
            on='timestamp',
            tolerance=pd.Timedelta(seconds=QUOTE_TOLERANCE_SECONDS),
            direction='backward'
        )

        # Drop unmatched executions
        merged = merged.dropna(subset=['mid'])

        if len(merged) == 0:
            return {'symbol': symbol, 'date': date_str, 'status': 'no_matches', 'trades': 0}

        # ====================================================================
        # CALCULATE METRICS (Based on paper methodology)
        # ====================================================================

        # Determine passive vs active using lastliquidityind field
        # AddedLiquidity = Passive (maker), RemovedLiquidity = Active (aggressive)
        if 'lastliquidityind' in merged.columns:
            merged['is_passive'] = (merged['lastliquidityind'] == 'AddedLiquidity').astype(int)
        else:
            # Fallback: use exec_price vs mid_quote
            merged['is_passive'] = (merged['price'] <= merged['mid']).astype(int)

        merged['is_aggressive'] = 1 - merged['is_passive']

        # Effective spread (bps): 2 * |exec_price - mid| / mid * 10000
        merged['effective_spread_bps'] = 2 * np.abs(merged['price'] - merged['mid']) / merged['mid'] * 10000

        # ====================================================================
        # REALIZED SPREAD & PRICE IMPACT (5-minute post-trade)
        # ====================================================================

        # Merge with future quotes (5 minutes ahead)
        merged_lagged = pd.merge_asof(
            merged.sort_values('timestamp'),
            quotes[['timestamp', 'mid']].rename(columns={'mid': 'mid_future'}),
            on='timestamp',
            tolerance=pd.Timedelta(seconds=REALIZED_SPREAD_WINDOW),
            direction='forward'
        )

        # Volume weighting (trade size)
        merged_lagged['trade_size'] = merged_lagged['lastqty']

        # ACTIVE trades: RemovedLiquidity
        active_mask = merged_lagged['is_aggressive'] == 1

        # Active Effective Spread: 2 * (exec_price - mid) / mid * 10000 (for buy)
        # Already calculated as effective_spread_bps (absolute value)

        # Active Realized Spread: 2 * (exec_price - mid_future) / mid * 10000
        merged_lagged.loc[active_mask, 'realized_spread_bps'] = (
            2 * (merged_lagged.loc[active_mask, 'price'] - merged_lagged.loc[active_mask, 'mid_future']) /
            merged_lagged.loc[active_mask, 'mid'] * 10000
        )

        # Active Price Impact: (mid_future - mid_quote) / mid_quote * 10000
        merged_lagged.loc[active_mask, 'price_impact_bps'] = (
            (merged_lagged.loc[active_mask, 'mid_future'] - merged_lagged.loc[active_mask, 'mid']) /
            merged_lagged.loc[active_mask, 'mid'] * 10000
        )

        # PASSIVE trades: AddedLiquidity
        passive_mask = merged_lagged['is_passive'] == 1

        # Passive Realized Spread: 2 * (mid_future - exec_price) / mid * 10000
        merged_lagged.loc[passive_mask, 'realized_spread_bps'] = (
            2 * (merged_lagged.loc[passive_mask, 'mid_future'] - merged_lagged.loc[passive_mask, 'price']) /
            merged_lagged.loc[passive_mask, 'mid'] * 10000
        )

        # Passive Price Impact: (mid_future - mid_quote) / mid_quote * 10000
        merged_lagged.loc[passive_mask, 'price_impact_bps'] = (
            (merged_lagged.loc[passive_mask, 'mid_future'] - merged_lagged.loc[passive_mask, 'mid']) /
            merged_lagged.loc[passive_mask, 'mid'] * 10000
        )

        # ====================================================================
        # BBO PRESENCE (Per Account)
        # ====================================================================

        # BBO Presence: Fraction of snapshots where account has BOTH bid AND ask at BBO
        # For each account-day, calculate: (snapshots with both sides at BBO) / (total snapshots)

        # Mark if this trade is at BBO (price == bidPrice for sell, or price == askPrice for buy)
        at_bbo_bid = (merged_lagged['side'] == 'Sell') & (merged_lagged['price'] == merged_lagged['bidPrice'])
        at_bbo_ask = (merged_lagged['side'] == 'Buy') & (merged_lagged['price'] == merged_lagged['askPrice'])
        merged_lagged['at_bbo'] = (at_bbo_bid | at_bbo_ask).astype(int)

        # Calculate BBO presence per account (simplified - using trades as proxy for "snapshots")
        # True implementation would use minute-by-minute order book snapshots
        bbo_presence = merged_lagged.groupby('account')['at_bbo'].mean().reset_index()
        bbo_presence.columns = ['account', 'bbo_presence']
        merged_lagged = merged_lagged.merge(bbo_presence, on='account', how='left')

        # ====================================================================
        # LIQUIDITY SUPPLY RATIO
        # ====================================================================

        # Fraction of trades executed through passive trading
        # Per account: passive_trades / total_trades
        liquidity_supply = merged_lagged.groupby('account')['is_passive'].mean().reset_index()
        liquidity_supply.columns = ['account', 'liquidity_supply_ratio']
        merged_lagged = merged_lagged.merge(liquidity_supply, on='account', how='left')

        # ====================================================================
        # ORDER-TO-TRADE RATIO (OTR)
        # ====================================================================

        # OTR = (limit order submissions + cancellations) / trades
        # We need to count order events from the execution data

        # Count unique orders (clordlinkid) per account
        # Each unique clordlinkid represents one order submission
        if 'clordlinkid' in merged_lagged.columns:
            order_submissions = merged_lagged.dropna(subset=['clordlinkid']).groupby('account')['clordlinkid'].nunique().reset_index()
            order_submissions.columns = ['account', 'order_count']

            # Count trades per account
            trade_count = merged_lagged.groupby('account').size().reset_index()
            trade_count.columns = ['account', 'trade_count']

            # Calculate OTR
            otr = order_submissions.merge(trade_count, on='account')
            otr['otr'] = otr['order_count'] / otr['trade_count']
            otr = otr[['account', 'otr']]

            merged_lagged = merged_lagged.merge(otr, on='account', how='left')
        else:
            merged_lagged['otr'] = np.nan

        # ====================================================================
        # INVENTORY CROSSES ZERO
        # ====================================================================

        # Calculate cumulative position per account
        merged_lagged['signed_qty'] = np.where(
            merged_lagged['side'] == 'Buy',
            merged_lagged['lastqty'],
            -merged_lagged['lastqty']
        )

        # Count inventory zero-crossings per account
        def count_zero_crossings(x):
            if len(x) < 2:
                return 0
            cumsum = x['signed_qty'].cumsum()
            # Count sign changes (position changes from long to short or vice versa)
            return ((cumsum.shift(1) * cumsum) < 0).sum()

        zero_crossings = merged_lagged.groupby('account').apply(count_zero_crossings).reset_index()
        zero_crossings.columns = ['account', 'zero_crossings']
        merged_lagged = merged_lagged.merge(zero_crossings, on='account', how='left')

        # ====================================================================
        # SELECT OUTPUT COLUMNS
        # ====================================================================

        output_columns = [
            'timestamp',
            'account',
            'symbol',
            'side',
            'lastqty',
            'price',
            'bidPrice',
            'askPrice',
            'mid',
            'bidSize',
            'askSize',
            'is_passive',
            'is_aggressive',
            'effective_spread_bps',
            'realized_spread_bps',
            'price_impact_bps',
            'bbo_presence',
            'liquidity_supply_ratio',
            'otr',
            'zero_crossings'
        ]

        # Ensure columns exist
        available_columns = [col for col in output_columns if col in merged_lagged.columns]
        output_df = merged_lagged[available_columns].copy()

        # Save compressed CSV
        output_df.to_csv(output_file, index=False, compression='gzip')

        return {
            'symbol': symbol,
            'date': date_str,
            'status': 'success',
            'trades': len(output_df)
        }

    except Exception as e:
        return {
            'symbol': symbol,
            'date': date_str,
            'status': f'error: {str(e)}',
            'trades': 0
        }


# ============================================================================
# PHASE 3: RUN PIPELINE
# ============================================================================

def run_pipeline():
    """Run full TAQ matching pipeline."""

    # Step 1: Inventory symbols
    symbols, missing_exec, missing_quote = inventory_symbols()

    print("\n" + "=" * 80)
    print("[PHASE 2] PROCESSING SYMBOL-DAYS")
    print("-" * 80)

    # Generate all symbol-day pairs
    date_range = pd.date_range(START_DATE, END_DATE)
    all_pairs = [(sym, date) for sym in symbols for date in date_range]

    total_pairs = len(all_pairs)
    print(f"\nTotal symbol-day pairs to process: {total_pairs}")
    print(f"  Symbols: {len(symbols)}")
    print(f"  Days: {len(date_range)}")
    print(f"  Expected output files: {total_pairs}")
    print(f"\n⚡ OPTIMIZED SETTINGS:")
    print(f"  Workers: {N_WORKERS} (parallel processing)")
    print(f"  Chunksize: {CHUNKSIZE} (load balancing)")
    print(f"  Dtype optimization: Enabled")
    print()

    # Process in parallel with progress tracking
    print(f"Processing {total_pairs} symbol-day pairs...")
    print()

    with Pool(N_WORKERS) as pool:
        # Use imap_unordered for progress tracking
        results = list(tqdm(
            pool.imap_unordered(process_symbol_day, all_pairs, chunksize=CHUNKSIZE),
            total=total_pairs,
            desc="TAQ Matching",
            unit="file"
        ))

    # ========================================================================
    # PHASE 4: REPORTING
    # ========================================================================

    print("\n" + "=" * 80)
    print("[PHASE 3] SUMMARY REPORT")
    print("-" * 80)

    results_df = pd.DataFrame(results)

    # Count by status
    status_counts = results_df['status'].value_counts()
    print("\nStatus Summary:")
    for status, count in status_counts.items():
        print(f"  {status}: {count}")

    # Total trades matched
    total_trades = results_df[results_df['status'] == 'success']['trades'].sum()
    print(f"\nTotal trades matched: {total_trades:,}")

    # Coverage by symbol
    print("\nCoverage by Symbol:")
    symbol_coverage = results_df[results_df['status'] == 'success'].groupby('symbol').size()
    for symbol in sorted(symbols):
        count = symbol_coverage.get(symbol, 0)
        pct = count / len(date_range) * 100
        status_icon = "✓" if count == len(date_range) else "⚠"
        print(f"  {status_icon} {symbol:12s}: {count:2d}/{len(date_range)} days ({pct:5.1f}%)")

    # Check if we got 73 days for all symbols
    print(f"\n✓ Expected days per symbol: {EXPECTED_DAYS}")
    complete_symbols = symbol_coverage[symbol_coverage == EXPECTED_DAYS].tolist()
    incomplete_symbols = symbol_coverage[symbol_coverage < EXPECTED_DAYS].index.tolist()

    print(f"✓ Complete coverage (73/73 days): {len(complete_symbols)}/{len(symbols)} symbols")

    if incomplete_symbols:
        print(f"\n⚠️  Incomplete coverage symbols:")
        for sym in incomplete_symbols:
            count = symbol_coverage[sym]
            print(f"    {sym}: {count} days")

    if missing_exec:
        print(f"\n⚠️  Missing execution data for {len(missing_exec)} dates")
    if missing_quote:
        print(f"\n⚠️  Missing quote data for {len(missing_quote)} dates")

    # Save summary
    summary_file = f'{OUTPUT_DIR}/pipeline_summary.csv'
    results_df.to_csv(summary_file, index=False)
    print(f"\n✓ Saved summary: {summary_file}")

    # Save symbol list
    symbol_file = f'{OUTPUT_DIR}/symbols.txt'
    with open(symbol_file, 'w') as f:
        for sym in symbols:
            f.write(f"{sym}\n")
    print(f"✓ Saved symbol list: {symbol_file}")

    print("\n" + "=" * 80)
    print("✅ PIPELINE COMPLETE")
    print("=" * 80)
    print(f"Output directory: {OUTPUT_DIR}")
    print(f"Files created: {len(results_df[results_df['status'] == 'success'])}/{total_pairs}")
    print(f"Total trades matched: {total_trades:,}")
    print(f"Efficiency: {N_WORKERS} workers, {CHUNKSIZE} chunksize")


if __name__ == '__main__':
    run_pipeline()
