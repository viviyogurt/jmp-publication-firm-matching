#!/usr/bin/env python3
"""
Calculate BBO Depth from TAQ files for Figure 1
Using TIME × VOLUME WEIGHTED aggregation (RFS methodology)
"""

import pandas as pd
import numpy as np
from pathlib import Path
import sys
from collections import defaultdict

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import get_output_path, MIGRATION_DATE

TAQ_DIR = get_output_path('taq_all_contracts')
OUTPUT_DIR = Path(__file__).parent.parent.parent / 'paper' / 'fig'
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# 26 contracts from balanced panel
CONTRACTS_26 = [
    'AAVEUSDT', 'ADAUSDT', 'ARBUSDT', 'AVAXUSDT', 'BCHUSDT', 'DOTUSDT',
    'ETHUSD', 'ETHUSDT', 'FILUSDT', 'INJUSDT', 'LDOUSDT', 'LINKUSDT',
    'LTCUSDT', 'NEARUSDT', 'OPUSDT', 'PEPEUSDT', 'SEIUSDT', 'SOLUSD',
    'SOLUSDT', 'SUIUSDT', 'TIAUSDT', 'TRXUSDT', 'UNIUSDT', 'XBTUSD',
    'XBTUSDT', 'XRPUSDT'
]

CONTRACT_SPECS = {
    'XBTUSD':   {'type': 'inverse', 'u2p': None},
    'XBTUSDT':  {'type': 'linear',  'u2p': 1000000},
    'ETHUSDT':  {'type': 'linear',  'u2p': 100000},
    'SOLUSDT':  {'type': 'linear',  'u2p': 10000},
    'BCHUSDT': {'type': 'linear',  'u2p': 100000},
    'LTCUSDT': {'type': 'linear',  'u2p': 10000},
    'AVAXUSDT': {'type': 'linear',  'u2p': 10000},
    'XRPUSDT':  {'type': 'linear',  'u2p': 100},
    'LINKUSDT': {'type': 'linear',  'u2p': 1000},
    'DOTUSDT':  {'type': 'linear',  'u2p': 1000},
    'NEARUSDT': {'type': 'linear',  'u2p': 1000},
    'ADAUSDT':  {'type': 'linear',  'u2p': 100},
    'ETHUSD':   {'type': 'quanto',  'u2p': None, 'mult_sat': 100},
    'SOLUSD':   {'type': 'quanto',  'u2p': None, 'mult_sat': 100},
    'ARBUSDT':  {'type': 'linear',  'u2p': 1000},
    'TIAUSDT':  {'type': 'linear',  'u2p': 1},
    'TRXUSDT':  {'type': 'linear',  'u2p': 100},
    'UNIUSDT':  {'type': 'linear',  'u2p': 100},
    'FILUSDT':  {'type': 'linear',  'u2p': 1},
    'INJUSDT':  {'type': 'linear',  'u2p': 1000},
    'LDOUSDT':  {'type': 'linear',  'u2p': 1},
    'OPUSDT':  {'type': 'linear',  'u2p': 1},
    'PEPEUSDT': {'type': 'linear',  'u2p': 1},
    'SEIUSDT':  {'type': 'linear',  'u2p': 1},
    'SUIUSDT': {'type': 'linear',  'u2p': 1000},
}


def compute_depth_usd(bid_size, ask_size, mid_price, symbol, btc_price):
    """BBO depth = (bid + ask) in USD - vectorized"""
    bid_size = np.array(bid_size)
    ask_size = np.array(ask_size)
    mid_price = np.array(mid_price)
    total = bid_size + ask_size

    result = np.zeros_like(total, dtype=float)

    for sym in CONTRACT_SPECS:
        mask = (symbol == sym)
        if not mask.any():
            continue

        spec = CONTRACT_SPECS[sym]
        if spec.get('type') == 'inverse':
            result[mask] = total[mask].astype(float)
        elif spec.get('type') == 'quanto':
            mult = spec.get('mult_sat', 100)
            result[mask] = total[mask] * mult * 1e-8 * btc_price
        elif spec.get('type') == 'linear':
            u2p = spec.get('u2p', 1)
            result[mask] = total[mask] * mid_price[mask] / u2p

    return result


print("Calculating BBO Depth from TAQ files (TIME × VOLUME WEIGHTED)...")
print("=" * 70)

# Get all TAQ files and group by date
taq_files = sorted(TAQ_DIR.glob('taq_*.csv.gz'))
print(f"Found {len(taq_files)} TAQ files")

# Group files by date
files_by_date = defaultdict(list)

for taq_file in taq_files:
    parts = taq_file.stem.split('_')
    if len(parts) >= 3:
        date_str = parts[2].replace('.csv', '')
        files_by_date[date_str].append(taq_file)

print(f"Found {len(files_by_date)} unique dates")

# Calculate depth for each date using TIME-WEIGHTED aggregation
daily_depth = {}

for date_str, taq_files_list in sorted(files_by_date.items()):
    date = pd.to_datetime(date_str, format='%Y-%m-%d', errors='coerce')
    if pd.isna(date):
        continue

    print(f"Processing {date_str}: {len(taq_files_list)} files...")

    all_timestamps = []
    all_depths = []

    for taq_file in taq_files_list:
        try:
            # Read TAQ file
            df = pd.read_csv(taq_file, compression='gzip')

            # Filter to our 26 contracts
            df = df[df['symbol'].isin(CONTRACTS_26)].copy()

            if len(df) == 0:
                continue

            # Parse timestamp (handle various formats)
            df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True, errors='coerce')
            df = df.dropna(subset=['timestamp'])
            df = df.sort_values('timestamp')

            # Get BTC price for quanto contracts
            xbt = df[df['symbol'] == 'XBTUSD']
            if len(xbt) > 0:
                btc_price = xbt['mid_price'].median()
            else:
                btc_price = 60000

            # Calculate depth in USD
            depth_usd = compute_depth_usd(
                df['bidSize'].values,
                df['askSize'].values,
                df['mid_price'].values,
                df['symbol'].values,
                btc_price
            )

            # Filter out NaN and zeros
            valid_mask = ~np.isnan(depth_usd) & (depth_usd > 0)
            df = df[valid_mask].copy()
            depth_usd = depth_usd[valid_mask]

            if len(df) > 0:
                all_timestamps.extend(df['timestamp'].tolist())
                all_depths.extend(depth_usd.tolist())

        except Exception as e:
            print(f"  Error: {e}")
            continue

    if len(all_depths) > 1:
        # TIME × VOLUME weighted average: weight by time duration and depth value
        timestamps = pd.Series(all_timestamps)
        depths = np.array(all_depths)

        # Sort by timestamp to ensure correct time differences
        sort_idx = timestamps.argsort()
        timestamps = timestamps.iloc[sort_idx].reset_index(drop=True)
        depths = depths[sort_idx]

        # Calculate time weights (duration until next quote)
        time_diffs = timestamps.diff().fillna(pd.Timedelta(seconds=1))
        time_diffs = time_diffs.fillna(pd.Timedelta(seconds=1))

        # Convert to seconds
        time_diffs_sec = time_diffs.dt.total_seconds().values

        # Replace any negative or zero time differences with positive small value
        time_diffs_sec = np.maximum(time_diffs_sec, 0.001)

        # TIME × VOLUME weight: time_duration × depth_value
        # This gives more weight to periods with large depth that persist longer
        tv_weights = time_diffs_sec * depths

        # Normalize weights to sum to 1
        weights = tv_weights / tv_weights.sum()

        # Time × Volume weighted average
        avg_depth_usd = np.average(depths, weights=weights)
        daily_depth[date] = avg_depth_usd / 1e6  # Convert to millions
        print(f"  Depth (time × volume weighted): ${avg_depth_usd:,.0f}")
    else:
        print(f"  Warning: Insufficient depth data")

# Create dataframe
depth_df = pd.DataFrame([
    {'date': date, 'depth_at_bbo_millions': depth}
    for date, depth in sorted(daily_depth.items())
])

if len(depth_df) == 0:
    print("ERROR: No depth data calculated!")
else:
    print(f"\nCalculated depth for {len(depth_df)} days")

    # Save
    output_path = OUTPUT_DIR / 'bbo_depth_time_volume_weighted.csv'
    depth_df.to_csv(output_path, index=False)
    print(f"Saved: {output_path}")

    print("\nDepth statistics (millions USD):")
    print(depth_df['depth_at_bbo_millions'].describe())

    # Pre vs post comparison
    # CRITICAL: Migration date is Aug 23, 2025 (NOT Aug 25)
    pre_mask = (depth_df['date'] >= pd.Timestamp('2025-08-13')) & (depth_df['date'] < pd.Timestamp(MIGRATION_DATE))
    post_mask = (depth_df['date'] >= pd.Timestamp(MIGRATION_DATE)) & (depth_df['date'] <= pd.Timestamp('2025-09-14'))

    pre_avg = depth_df[pre_mask]['depth_at_bbo_millions'].mean()
    post_avg = depth_df[post_mask]['depth_at_bbo_millions'].mean()

    print(f"\nPre-period (Aug 13-22): {pre_avg:.4f}M")
    print(f"Post-period (Aug 23-Sep 14): {post_avg:.4f}M")
    print(f"Change: {post_avg - pre_avg:+.4f}M ({(post_avg/pre_avg - 1)*100:+.1f}%)")
