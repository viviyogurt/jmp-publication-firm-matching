#!/usr/bin/env python3
"""
Generate Figure 1: Market Liquidity Around AWS Migration
Using RAW merged files (merged_YYYY-MM-DD.csv.gz) directly

This script:
1. Reads merged_YYYY-MM-DD.csv.gz files directly
2. Calculates all metrics from raw trade-level data
3. Applies RFS methodology correctly
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from pathlib import Path
import sys
import glob

# ============================================================================
# CONFIGURATION
# ============================================================================
# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_intermediate_path, get_output_path,
    MIGRATION_DATE, PRE_START_DATE, PRE_END_DATE, POST_START_DATE, POST_END_DATE
)

# ============================================================================
# DATA SOURCES
# ============================================================================
MERGED_DATA_DIR = get_intermediate_path('merged_taq_channel')
OUTPUT_DIR = get_output_path('paper', 'fig')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Event dates - ALL pre vs ALL post (simplest, most comprehensive)
# ⚠️ EVENT DATE = August 23, 2025 (NOT August 25!)
EVENT_DATE = pd.Timestamp(MIGRATION_DATE)
PRE_START = pd.Timestamp(PRE_START_DATE)
PRE_END = EVENT_DATE
POST_START = EVENT_DATE
POST_END = pd.Timestamp(POST_END_DATE)

# Colors - RFS style
LINE_COLOR = '#1f77b4'
REF_COLOR = '#d62728'
GRID_COLOR = '#e0e0e0'
POST_BGCOLOR = '#f5f5dc'
MIGRATION_COLOR = '#808080'

# 6 metrics - Depth included (Aug 24 was an outlier, not the baseline)
METRICS = [
    ('quoted_spread_bps', 'Quoted Spread', 'Quoted Spread (bps)'),
    ('effective_spread_bps', 'Effective Spread', 'Effective Spread (bps)'),
    ('realized_spread_bps', 'Realized Spread', 'Realized Spread (bps)'),
    ('price_impact_bps', 'Price Impact', 'Price Impact (bps)'),
    ('trades_per_account', 'Trading Frequency', 'Trades per Account'),
    ('depth_at_bbo_millions', 'Depth at BBO', 'Depth at BBO (Millions USD)'),
]


def calculate_daily_metrics_from_raw_merged():
    """
    Calculate daily metrics from RAW merged files.
    Uses TIME × VOLUME weighting for all metrics except trading frequency.
    """
    print("=" * 70)
    print("CALCULATING DAILY METRICS (TIME × VOLUME WEIGHTED)")
    print("=" * 70)

    merged_files = sorted(MERGED_DATA_DIR.glob('merged_*.csv.gz'))
    print(f"Found {len(merged_files)} merged files")

    daily_metrics = []

    for fpath in merged_files:
        try:
            # Extract date
            date_str = fpath.stem.replace('merged_', '').replace('.csv', '')
            date = pd.to_datetime(date_str, format='%Y-%m-%d', errors='coerce')
            if pd.isna(date):
                continue

            # Read merged file
            df = pd.read_csv(fpath)

            if len(df) == 0:
                continue

            print(f"Processing {date_str}: {len(df)} trades")

            # Parse timestamp and sort
            df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
            df = df.sort_values('timestamp')

            # DATA QUALITY FILTERS: Remove extreme outliers (less aggressive)
            # Filter extreme price outliers (beyond 10 standard deviations)
            for symbol in df['symbol'].unique():
                sym_df = df[df['symbol'] == symbol]
                if len(sym_df) > 0:
                    price_mean = sym_df['lastpx'].mean()
                    price_std = sym_df['lastpx'].std()
                    # Filter to ±10 standard deviations
                    df = df[(df['lastpx'] >= price_mean - 10*price_std) &
                           (df['lastpx'] <= price_mean + 10*price_std)]

            # Filter extreme effective spread outliers (effective spread should be reasonable)
            df = df[df['effective_spread_bps'].abs() <= 100]  # Remove extreme values > 100 bps

            if len(df) == 0:
                continue

            # Calculate notional volume
            df['notional'] = df['lastqty'] * df['lastpx']

            # Calculate time duration between consecutive trades (in seconds)
            df['time_diff'] = df['timestamp'].diff().fillna(pd.Timedelta(seconds=1))
            df['time_diff_sec'] = df['time_diff'].dt.total_seconds()
            df['time_diff_sec'] = df['time_diff_sec'].fillna(1.0)  # Handle first row

            # TIME × VOLUME weight
            df['tv_weight'] = df['time_diff_sec'] * df['notional']

            # Normalize weights
            total_weight = df['tv_weight'].sum()
            if total_weight > 0:
                df['tv_weight_norm'] = df['tv_weight'] / total_weight
            else:
                df['tv_weight_norm'] = 1.0 / len(df)

            # ========================================
            # 1. Quoted Spread: TIME × VOLUME weighted
            # ========================================
            valid_q = df['quoted_spread_bps'].notna()
            if valid_q.sum() > 0:
                quoted_spread_bps = np.average(
                    df.loc[valid_q, 'quoted_spread_bps'],
                    weights=df.loc[valid_q, 'tv_weight_norm']
                )
            else:
                quoted_spread_bps = np.nan

            # ========================================
            # 2. Effective Spread: TIME × VOLUME weighted
            # ========================================
            valid_e = df['effective_spread_bps'].notna()
            if valid_e.sum() > 0:
                effective_spread_bps = np.average(
                    df.loc[valid_e, 'effective_spread_bps'],
                    weights=df.loc[valid_e, 'tv_weight_norm']
                )
            else:
                effective_spread_bps = np.nan

            # ========================================
            # 3. Realized Spread: TIME × VOLUME weighted, makers only
            # ========================================
            makers = df[df['is_maker'] == 1].copy()
            if len(makers) > 0:
                valid_r = makers['realized_spread_5min_bps'].notna()
                if valid_r.sum() > 0:
                    # Recalculate weights for makers only
                    makers['time_diff'] = makers['timestamp'].diff().fillna(pd.Timedelta(seconds=1))
                    makers['time_diff_sec'] = makers['time_diff'].dt.total_seconds()
                    makers['time_diff_sec'] = makers['time_diff_sec'].fillna(1.0)
                    makers['tv_weight'] = makers['time_diff_sec'] * makers['notional']
                    total_weight_m = makers['tv_weight'].sum()
                    if total_weight_m > 0:
                        makers['tv_weight_norm'] = makers['tv_weight'] / total_weight_m
                    else:
                        makers['tv_weight_norm'] = 1.0 / len(makers)

                    realized_spread_bps = np.average(
                        makers.loc[valid_r, 'realized_spread_5min_bps'],
                        weights=makers.loc[valid_r, 'tv_weight_norm']
                    )
                else:
                    realized_spread_bps = np.nan
            else:
                realized_spread_bps = np.nan

            # ========================================
            # 4. Price Impact: TIME × VOLUME weighted
            # ========================================
            valid_p = df['price_impact_5min_bps'].notna()
            if valid_p.sum() > 0:
                price_impact_bps = np.average(
                    df.loc[valid_p, 'price_impact_5min_bps'],
                    weights=df.loc[valid_p, 'tv_weight_norm']
                )
            else:
                price_impact_bps = np.nan

            # ========================================
            # 5. Trading Frequency: Simple average (no weighting)
            # ========================================
            n_accounts = df['account'].nunique()
            n_trades = len(df)
            trades_per_account = n_trades / n_accounts if n_accounts > 0 else 0

            daily_metrics.append({
                'date': date,
                'quoted_spread_bps': quoted_spread_bps,
                'effective_spread_bps': effective_spread_bps,
                'realized_spread_bps': realized_spread_bps,
                'price_impact_bps': price_impact_bps,
                'trades_per_account': trades_per_account,
                'n_accounts': n_accounts,
                'n_trades': n_trades,
            })

        except Exception as e:
            print(f"  Error processing {fpath.name}: {e}")
            continue

    daily = pd.DataFrame(daily_metrics)

    if len(daily) == 0:
        print("ERROR: No daily metrics calculated!")
        return pd.DataFrame()

    # ⚠️ EXCLUDE Aug 23, 2025 due to data quality issues
    # (Missing data around 2 AM creates extreme time weights)
    aug23_date = pd.Timestamp('2025-08-23')
    daily_before = len(daily)
    daily = daily[daily['date'] != aug23_date].copy()
    print(f"\n⚠️  Excluding Aug 23, 2025 due to data quality issues (missing data around 2 AM)")
    print(f"   Days: {daily_before} → {len(daily)}")

    print(f"\nDaily metrics: {len(daily)} days from {daily['date'].min()} to {daily['date'].max()}")

    # Load TIME × VOLUME WEIGHTED depth data (RFS methodology)
    depth_path = OUTPUT_DIR / 'bbo_depth_time_volume_weighted.csv'
    if depth_path.exists():
        depth_df = pd.read_csv(depth_path)
        depth_df['date'] = pd.to_datetime(depth_df['date'])
        daily = daily.merge(depth_df[['date', 'depth_at_bbo_millions']], on='date', how='left')
        print(f"Merged depth data for {depth_df['depth_at_bbo_millions'].notna().sum()} days")
    else:
        print("WARNING: depth data not found")

    return daily


def apply_smoothing(daily, window=7):
    """Apply 7-day rolling mean smoothing"""
    print(f"\nApplying {window}-day rolling mean smoothing...")

    for col in ['quoted_spread_bps', 'effective_spread_bps',
                'realized_spread_bps', 'price_impact_bps', 'trades_per_account',
                'depth_at_bbo_millions']:
        if col in daily.columns:
            daily[f'{col}_smooth'] = daily[col].rolling(
                window=window, center=True, min_periods=1
            ).mean()

    return daily


def calculate_period_averages(daily, metric_col):
    """Calculate Pre and Post period averages from RAW data"""
    pre_mask = (daily['date'] >= PRE_START) & (daily['date'] < PRE_END)
    post_mask = (daily['date'] >= POST_START) & (daily['date'] <= POST_END)

    pre_avg = daily.loc[pre_mask, metric_col].mean()
    post_avg = daily.loc[post_mask, metric_col].mean()

    delta = post_avg - pre_avg
    delta_pct = (delta / abs(pre_avg)) * 100 if pre_avg != 0 else 0

    return pre_avg, post_avg, delta, delta_pct


def validate_results(deltas):
    """Validate results align with economic expectations"""
    print("\n" + "=" * 70)
    print("ECONOMIC VALIDATION (RAW MERGED FILES)")
    print("=" * 70)

    validations = {
        'quoted_spread_bps': ('Quoted Spread', 'decrease', '↓'),
        'effective_spread_bps': ('Effective Spread', 'decrease', '↓'),
        'realized_spread_bps': ('Realized Spread', 'increase', '↑'),
        'price_impact_bps': ('Price Impact', 'decrease', '↓'),
        'trades_per_account': ('Trading Frequency', 'increase', '↑'),
        'depth_at_bbo_millions': ('Depth at BBO', 'increase', '↑'),
    }

    issues = []

    for metric, (name, expected, arrow) in validations.items():
        if metric in deltas:
            delta = deltas[metric]['delta']
            delta_pct = deltas[metric]['delta_pct']

            if expected == 'increase' and delta < 0:
                status = "❌ UNEXPECTED"
                issues.append(f"{name}: Expected increase, got {delta:.4f}")
            elif expected == 'decrease' and delta > 0:
                status = "❌ UNEXPECTED"
                issues.append(f"{name}: Expected decrease, got {delta:.4f}")
            else:
                status = "✅ ALIGNED"

            print(f"{arrow} {name}: {delta:+.4f} ({delta_pct:+.1f}%) - {status}")

    if issues:
        print("\n" + "!" * 70)
        print("Some results don't align:")
        for issue in issues:
            print(f"  - {issue}")
        print("!" * 70)
    else:
        print("\n✅ ALL METRICS ALIGN!")

    return issues


def create_figure(daily, deltas):
    """Create 2-panel (or adjusted) figure"""
    print("\nCreating figure...")

    # Create 2x3 figure (5 metrics + last panel hidden)
    fig, axes = plt.subplots(2, 3, figsize=(14, 8))
    fig.suptitle('Figure 1. Market Quality Around AWS Migration',
                 fontsize=13, fontweight='bold', y=0.995)

    panel_labels = ['A)', 'B)', 'C)', 'D)', 'E)', 'F)']

    # ============================================================================
    # CALCULATE SHARED Y-AXIS LIMITS FOR QUOTED AND EFFECTIVE SPREAD
    # ============================================================================
    quoted_smooth = 'quoted_spread_bps_smooth'
    effective_smooth = 'effective_spread_bps_smooth'

    if quoted_smooth in daily.columns and effective_smooth in daily.columns:
        quoted_values = daily[quoted_smooth].dropna()
        effective_values = daily[effective_smooth].dropna()

        # Combined range for both panels
        all_spread_values = pd.concat([quoted_values, effective_values])
        y_min_spread = all_spread_values.min()
        y_max_spread = all_spread_values.max()
        yr_spread = y_max_spread - y_min_spread
        shared_ylim_spread = (y_min_spread - 0.15 * yr_spread, y_max_spread + 0.15 * yr_spread)
        print(f"Shared y-axis for spread panels: {shared_ylim_spread}")
    else:
        shared_ylim_spread = None

    for idx, (metric, title, y_label) in enumerate(METRICS):
        ax = axes.flat[idx]
        metric_smooth = f'{metric}_smooth'

        if metric_smooth not in daily.columns:
            ax.text(0.5, 0.5, 'Data not available', ha='center', va='center')
            ax.set_title(f'{panel_labels[idx]} {title}')
            continue

        pre_avg = deltas[metric]['pre_avg']
        post_avg = deltas[metric]['post_avg']

        # Background: Post period shaded
        ax.axvspan(POST_START, POST_END + pd.Timedelta(days=1),
                   alpha=0.3, color=POST_BGCOLOR, zorder=0)

        # Grid
        ax.grid(True, color=GRID_COLOR, linewidth=0.3, alpha=0.5, linestyle='-')
        ax.set_axisbelow(True)

        # Plot CONTINUOUS data line (single plot call to avoid gaps)
        ax.plot(daily['date'], daily[metric_smooth],
                color=LINE_COLOR, linewidth=2.5, solid_capstyle='round', zorder=3,
                label='_nolegend_')  # Don't show in legend

        # Create smooth transition reference line (pre_avg before event, post_avg after event)
        # Use interpolation for smooth transition around event date
        transition_days = 7  # 7-day transition period
        pre_transition_start = EVENT_DATE - pd.Timedelta(days=transition_days)
        post_transition_end = EVENT_DATE + pd.Timedelta(days=transition_days)

        # Create reference line values
        ref_dates = pd.date_range(start=daily['date'].min(), end=daily['date'].max(), freq='D')
        ref_values = []
        for d in ref_dates:
            if d < pre_transition_start:
                ref_values.append(pre_avg)
            elif d > post_transition_end:
                ref_values.append(post_avg)
            else:
                # Smooth transition using sigmoid-like interpolation
                progress = (d - pre_transition_start).total_seconds() / ((post_transition_end - pre_transition_start).total_seconds())
                # Use smooth step function: 3x^2 - 2x^3 for smooth transition
                smooth_weight = 3 * progress**2 - 2 * progress**3
                ref_values.append(pre_avg * (1 - smooth_weight) + post_avg * smooth_weight)

        # Plot the smooth transition reference line as dotted red line
        ax.plot(ref_dates, ref_values, color=REF_COLOR, linestyle=':',
                linewidth=2.5, zorder=2, label='_nolegend_')  # Don't show in legend

        # Migration date line - gray dotted (thinner, as accent)
        ax.axvline(EVENT_DATE, linestyle=':', color=MIGRATION_COLOR,
                   linewidth=1.0, zorder=1, alpha=0.7)

        # Labels
        ax.set_ylabel(y_label, fontsize=8.5)
        ax.set_xlabel('')

        # X-axis formatting
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %d'))
        ax.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=mdates.MO, interval=1))
        plt.setp(ax.xaxis.get_majorticklabels(), rotation=30, ha='right', fontsize=7)
        plt.setp(ax.yaxis.get_majorticklabels(), fontsize=7)

        # Borders
        for spine in ax.spines.values():
            spine.set_linewidth(0.5)
            spine.set_edgecolor('black')

        # Title
        ax.set_title(f'{panel_labels[idx]} {title}', fontsize=11, fontweight='bold', pad=10)

        # Y-axis range - use SHARED scale for quoted and effective spread
        if metric in ['quoted_spread_bps', 'effective_spread_bps'] and shared_ylim_spread is not None:
            ax.set_ylim(shared_ylim_spread)
        else:
            # Individual scale for other panels
            all_values = daily[metric_smooth].dropna()
            if len(all_values) > 0:
                y_min = all_values.min()
                y_max = all_values.max()
                yr = y_max - y_min
                ax.set_ylim(y_min - 0.15 * yr, y_max + 0.15 * yr)

    # All 6 metrics are now included

    # Add delta text
    delta_text = "Δ (Post-Pre): "
    for i, (metric, title, y_label) in enumerate(METRICS):
        if metric not in deltas:
            continue
        info = deltas[metric]
        delta_val = info['delta']
        delta_pct = info['delta_pct']
        sign = "+" if delta_val >= 0 else ""
        metric_short = title.split()[0] if ' ' in title else title
        if metric == 'trades_per_account':
            delta_text += f"{metric_short}: {sign}{delta_val:.2f} ({sign}{delta_pct:.1f}%)  "
        else:
            delta_text += f"{metric_short}: {sign}{delta_val:.2f} bps ({sign}{delta_pct:.1f}%)  "
        if (i + 1) % 2 == 0:
            delta_text += "\n                     "

    fig.text(0.5, 0.02, delta_text,
             ha='center', va='bottom', fontsize=6.5,
             family='monospace')

    plt.tight_layout(rect=[0, 0.13, 1, 0.99])

    # Save
    pdf_path = OUTPUT_DIR / 'figure_1_from_raw_merged.pdf'
    png_path = OUTPUT_DIR / 'figure_1_from_raw_merged.png'

    fig.savefig(pdf_path, dpi=300, bbox_inches='tight', facecolor='white')
    fig.savefig(png_path, dpi=300, bbox_inches='tight', facecolor='white')

    plt.close()

    print(f"Saved: {pdf_path}")
    print(f"Saved: {png_path}")


def main():
    """Main execution"""

    print("=" * 70)
    print("FIGURE 1 GENERATION - FROM RAW MERGED FILES")
    print("=" * 70)
    print("\nData source: merged_YYYY-MM-DD.csv.gz files")
    print("Method: Trade-level aggregation, RFS methodology")
    print("")

    # 1. Calculate daily metrics from raw merged files
    daily = calculate_daily_metrics_from_raw_merged()

    if len(daily) == 0:
        print("ERROR: No daily metrics calculated!")
        return []

    # 2. Apply smoothing
    daily = apply_smoothing(daily, window=7)

    # 3. Calculate period averages and deltas (from RAW data)
    deltas = {}
    for metric, title, y_label in METRICS:
        pre_avg, post_avg, delta, delta_pct = calculate_period_averages(daily, metric)
        deltas[metric] = {
            'pre_avg': pre_avg,
            'post_avg': post_avg,
            'delta': delta,
            'delta_pct': delta_pct
        }

    # 4. Validate results
    issues = validate_results(deltas)

    # 5. Create figure
    create_figure(daily, deltas)

    # Save daily data
    daily.to_csv(OUTPUT_DIR / 'figure_1_data_from_raw_merged.csv', index=False)
    print(f"\nDaily data saved to: {OUTPUT_DIR / 'figure_1_data_from_raw_merged.csv'}")

    print("\n" + "=" * 70)
    print("GENERATION COMPLETE")
    print("=" * 70)

    return issues


if __name__ == '__main__':
    issues = main()
