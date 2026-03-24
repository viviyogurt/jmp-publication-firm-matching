#!/usr/bin/env python3
"""
Calculate BBO Depth from TAQ files for Figure 1
The merged files don't have depth, but the source TAQ files do!
"""

import pandas as pd
import numpy as np
import sys
import glob
from pathlib import Path

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import get_output_path

TAQ_DIR = get_output_path('taq_all_contracts')
OUTPUT_DIR = Path(__file__).parent.parent.parent / 'paper' / 'fig'
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Major contracts
MAJOR_CONTRACTS = ['XBTUSD', 'XBTUSDT', 'ETHUSDT', 'ETHUSD', 'SOLUSDT', 'SOLUSD',
                   'XRPUSDT', 'LTCUSDT', 'BCHUSDT', 'LINKUSDT', 'AVAXUSDT',
                   'DOTUSDT', 'ADAUSDT', 'NEARUSDT']

# Contract specifications for depth calculation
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
}


def compute_depth_usd(bid_size, ask_size, mid_price, symbol, btc_price):
    """BBO depth = (bid + ask) in USD"""
    spec = CONTRACT_SPECS.get(symbol, {})
    total = np.array(bid_size) + np.array(ask_size)

    if spec.get('type') == 'inverse':
        return total.astype(float)
    elif spec.get('type') == 'quanto':
        return total * spec.get('mult_sat', 100) * 1e-8 * btc_price
    elif spec.get('type') == 'linear':
        return total * mid_price / spec.get('u2p', 1)
    return np.zeros_like(total)


print("Calculating BBO Depth from TAQ files...")

# Get all TAQ files
taq_files = sorted(TAQ_DIR.glob('taq_*.csv.gz'))
print(f"Found {len(taq_files)} TAQ files")

# Group by date
daily_depth = {}

for taq_file in taq_files:
    # Extract date from filename: taq_SYMBOL_YYYY-MM-DD.csv.gz
    parts = taq_file.stem.split('_')
    if len(parts) >= 3:
        date_str = parts[2]  # YYYY-MM-DD
        date = pd.to_datetime(date_str, format='%Y-%m-%d', errors='coerce')

        if pd.isna(date):
            continue

        try:
            # Read TAQ file
            df = pd.read_csv(taq_file, compression='gzip')

            # Filter to major contracts
            df = df[df['symbol'].isin(MAJOR_CONTRACTS)].copy()

            if len(df) == 0:
                continue

            # Get BTC price for quanto contracts
            xbt = df[df['symbol'] == 'XBTUSD']
            if len(xbt) > 0:
                btc_price = xbt['mid_price'].median()
            else:
                btc_price = 60000  # fallback

            # Calculate depth in USD
            depth_usd = compute_depth_usd(
                df['bidSize'].values,
                df['askSize'].values,
                df['mid_price'].values,
                df['symbol'].values,
                btc_price
            )

            # Filter out NaN and zeros
            valid_depth = depth_usd[~np.isnan(depth_usd) & (depth_usd > 0)]

            if len(valid_depth) > 0:
                # Average depth across all quotes (time-weighted approximation)
                avg_depth_usd = np.mean(valid_depth)
                daily_depth[date] = avg_depth_usd / 1e6  # Convert to millions

        except Exception as e:
            print(f"Error processing {taq_file.name}: {e}")
            continue

# Create dataframe
depth_df = pd.DataFrame([
    {'date': date, 'depth_at_bbo_millions': depth}
    for date, depth in sorted(daily_depth.items())
])

print(f"Calculated depth for {len(depth_df)} days")

# Save
output_path = OUTPUT_DIR / 'bbo_depth_from_taq.csv'
depth_df.to_csv(output_path, index=False)
print(f"Saved: {output_path}")

print("\nDepth statistics (millions USD):")
print(depth_df['depth_at_bbo_millions'].describe())
