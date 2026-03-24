#!/usr/bin/env python3
"""
HFT vs LFT DiD Analysis - Phase 1: Data Preparation
====================================================

Purpose:
  - Load account-channel-day panel data
  - Create treatment variable (HFT=1, LFT=0)
  - Create treatment × post interaction
  - Calculate control variables
  - Save prepared panel for analysis

Output:
  - /output/hft_lft_did/00_analysis_panel.csv

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import sys
import warnings
warnings.filterwarnings('ignore')

# =============================================================================
# CONFIGURATION
# =============================================================================

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_intermediate_path, get_output_path,
    MIGRATION_DATE, classify_hft,
    safe_read_csv, require_columns
)

DATA_PATH = get_intermediate_path('merged_taq_channel', 'account_channel_day_panel.csv')
OUTPUT_DIR = get_output_path('hft_lft_did')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# =============================================================================
# LOAD DATA
# =============================================================================

print("=" * 80)
print("PHASE 1: DATA PREPARATION")
print("=" * 80)

print(f"\nLoading data from: {DATA_PATH}")

try:
    df = safe_read_csv(DATA_PATH)
    print(f"✓ Loaded {len(df):,} observations")
    print(f"✓ Columns: {list(df.columns)}")
except Exception as e:
    print(f"\n✗ ERROR: Failed to load data: {e}")
    print(f"\n  Please ensure the data file exists:")
    print(f"    - {DATA_PATH}")
    print(f"\n  You may need to:")
    print(f"    1. Run the TAQ pipeline first")
    print(f"    2. Set BMX_INTERMEDIATE_DIR environment variable")
    sys.exit(1)

# =============================================================================
# VERIFY DATA STRUCTURE
# =============================================================================

print("\n" + "-" * 80)
print("DATA VERIFICATION")
print("-" * 80)

# Check required columns
required_cols = [
    'account', 'channel', 'date', 'n_trades', 'daily_volume',
    'effective_spread_bps_mean', 'realized_spread_5min_bps_mean',
    'price_impact_5min_bps_mean', 'maker_share', 'is_lft', 'post'
]

try:
    require_columns(df, required_cols, 'panel data')
    print(f"✓ All required columns present")
except ValueError as e:
    print(f"\n✗ ERROR: {e}")
    sys.exit(1)

# Check date range
df['date'] = pd.to_datetime(df['date'])
date_range = f"{df['date'].min().strftime('%Y-%m-%d')} to {df['date'].max().strftime('%Y-%m-%d')}"
print(f"✓ Date range: {date_range}")

# Check for missing values
missing = df[required_cols].isnull().sum()
if missing.sum() > 0:
    print(f"\n⚠ WARNING: Missing values detected:")
    print(missing[missing > 0])
    print("\nDropping rows with missing values in key variables...")
    df = df.dropna(subset=required_cols)
    print(f"✓ Dropped {len(df):,} observations after dropping missing")

# =============================================================================
# CREATE TREATMENT VARIABLES
# =============================================================================

print("\n" + "-" * 80)
print("TREATMENT VARIABLE CREATION")
print("-" * 80)

# HFT = 1 (api_official, api_ccxt, api_thirdparty)
# LFT = 0 (mobile, web)
df['treatment'] = np.where(df['is_lft'] == 0, 1, 0)

# Treatment × Post interaction
df['treatment_x_post'] = df['treatment'] * df['post']

# Verify treatment groups
hft_count = (df['treatment'] == 1).sum()
lft_count = (df['treatment'] == 0).sum()
hft_pct = hft_count / len(df) * 100

print(f"✓ HFT (Treatment): {hft_count:,} observations ({hft_pct:.1f}%)")
print(f"✓ LFT (Control): {lft_count:,} observations ({100-hft_pct:.1f}%)")

# Treatment by channel
print("\nTreatment by channel:")
treatment_by_channel = df.groupby(['channel', 'treatment']).size().unstack(fill_value=0)
print(treatment_by_channel)

# Treatment by period
print("\nTreatment by period:")
treatment_by_period = df.groupby(['post', 'treatment']).size().unstack(fill_value=0)
treatment_by_period.index = ['Pre-migration', 'Post-migration']
print(treatment_by_period)

# =============================================================================
# CREATE CONTROL VARIABLES
# =============================================================================

print("\n" + "-" * 80)
print("CONTROL VARIABLES")
print("-" * 80)

# Log-transformed volume (add 1 to avoid log(0))
df['log_volume'] = np.log(df['daily_volume'] + 1)

# Log-transformed trade count
df['log_trades'] = np.log(df['n_trades'] + 1)

# Volatility proxy (quoted spread / 100 to convert to percentage)
df['volatility_proxy'] = df['quoted_spread_bps_mean'] / 100

print(f"✓ Created log_volume: mean={df['log_volume'].mean():.2f}, std={df['log_volume'].std():.2f}")
print(f"✓ Created log_trades: mean={df['log_trades'].mean():.2f}, std={df['log_trades'].std():.2f}")
print(f"✓ Created volatility_proxy: mean={df['volatility_proxy'].mean():.4f}, std={df['volatility_proxy'].std():.4f}")

# Check for infinite values
for col in ['log_volume', 'log_trades', 'volatility_proxy']:
    inf_count = np.isinf(df[col]).sum()
    if inf_count > 0:
        print(f"⚠ WARNING: {inf_count} infinite values in {col}, replacing with NaN...")
        df[col] = df[col].replace([np.inf, -np.inf], np.nan)

# =============================================================================
# VERIFY BALANCED PANEL
# =============================================================================

print("\n" + "-" * 80)
print("PANEL BALANCE CHECK")
print("-" * 80)

# Check if accounts appear in both pre and post periods
account_periods = df.groupby('account')['post'].agg(['min', 'max', 'count'])
account_periods.columns = ['has_pre', 'has_post', 'n_days']

balanced_accounts = (
    (account_periods['has_pre'] == 0) &
    (account_periods['has_post'] == 1)
).sum()

total_accounts = df['account'].nunique()
print(f"✓ Total unique accounts: {total_accounts:,}")
print(f"✓ Accounts in both pre and post periods: {balanced_accounts:,} ({balanced_accounts/total_accounts*100:.1f}%)")

# Check channel balance
channel_balance = df.groupby(['channel', 'post']).size().unstack(fill_value=0)
print("\nChannel × Period balance:")
print(channel_balance)

# =============================================================================
# SUMMARY STATISTICS
# =============================================================================

print("\n" + "-" * 80)
print("SUMMARY STATISTICS BY GROUP")
print("-" * 80)

# Group by treatment × post
summary = df.groupby(['treatment', 'post']).agg({
    'n_trades': ['count', 'mean', 'median', 'std'],
    'daily_volume': ['mean', 'median'],
    'effective_spread_bps_mean': ['mean', 'median'],
    'realized_spread_5min_bps_mean': ['mean', 'median'],
    'price_impact_5min_bps_mean': ['mean', 'median'],
    'maker_share': ['mean', 'median'],
})

summary.columns = ['_'.join(col).strip() for col in summary.columns.values]
summary.index = ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']
print(summary.round(2))

# =============================================================================
# SAVE OUTPUT
# =============================================================================

print("\n" + "-" * 80)
print("SAVING OUTPUT")
print("-" * 80)

output_path = OUTPUT_DIR / '00_analysis_panel.csv'
df.to_csv(output_path, index=False)
print(f"✓ Saved analysis panel to: {output_path}")
print(f"✓ File size: {output_path.stat().st_size / 1024 / 1024:.2f} MB")

# Save summary statistics
summary_path = OUTPUT_DIR / '00_summary_by_group.csv'
summary.to_csv(summary_path)
print(f"✓ Saved summary statistics to: {summary_path}")

# =============================================================================
# FINAL CHECKS
# =============================================================================

print("\n" + "=" * 80)
print("DATA PREPARATION COMPLETE")
print("=" * 80)

print(f"\nFinal dataset:")
print(f"  Observations: {len(df):,}")
print(f"  Variables: {len(df.columns)}")
print(f"  Accounts: {df['account'].nunique():,}")
print(f"  Channels: {df['channel'].nunique()}")
print(f"  Date range: {df['date'].min().strftime('%Y-%m-%d')} to {df['date'].max().strftime('%Y-%m-%d')}")
print(f"  Pre-period: {(df['post']==0).sum():,} obs")
print(f"  Post-period: {(df['post']==1).sum():,} obs")

print(f"\nTreatment groups:")
print(f"  HFT: {(df['treatment']==1).sum():,} obs ({df['treatment'].mean()*100:.1f}%)")
print(f"  LFT: {(df['treatment']==0).sum():,} obs ({(1-df['treatment']).mean()*100:.1f}%)")

print("\n✓ Ready for Phase 2: Exploratory Analysis")
