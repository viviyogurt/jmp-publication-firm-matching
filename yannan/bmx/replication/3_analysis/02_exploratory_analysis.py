#!/usr/bin/env python3
"""
HFT vs LFT DiD Analysis - Phase 2: Exploratory Data Analysis
=============================================================

Purpose:
  - Understand data distributions
  - Identify outliers and anomalies
  - Visualize time series patterns
  - Generate summary statistics by group

Output:
  - /output/hft_lft_did/01_summary_stats.csv
  - /output/hft_lft_did/01_distributions/
  - /output/hft_lft_did/01_time_series/

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import sys
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats
import warnings
warnings.filterwarnings('ignore')

# Set plotting style
plt.style.use('default')
sns.set_palette("husl")

# =============================================================================
# CONFIGURATION
# =============================================================================

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import get_output_path, safe_read_csv, require_columns

INPUT_PATH = get_output_path('hft_lft_did', '00_analysis_panel.csv')
OUTPUT_DIR = get_output_path('hft_lft_did')
DIST_DIR = OUTPUT_DIR / '01_distributions'
TS_DIR = OUTPUT_DIR / '01_time_series'

for dir_path in [DIST_DIR, TS_DIR]:
    dir_path.mkdir(parents=True, exist_ok=True)

# Outcome variables for analysis
OUTCOMES = [
    'effective_spread_bps_mean',
    'realized_spread_5min_bps_mean',
    'price_impact_5min_bps_mean',
    'maker_share',
    'daily_volume',
    'n_trades'
]

# =============================================================================
# LOAD DATA
# =============================================================================

print("=" * 80)
print("PHASE 2: EXPLORATORY DATA ANALYSIS")
print("=" * 80)

print(f"\nLoading data from: {INPUT_PATH}")

try:
    df = safe_read_csv(INPUT_PATH)
    require_columns(df, ['account', 'date', 'treatment', 'post', 'maker_share'],
                     'analysis panel')
    df['date'] = pd.to_datetime(df['date'])
    print(f"✓ Loaded {len(df):,} observations")
    print(f"✓ Date range: {df['date'].min().strftime('%Y-%m-%d')} to {df['date'].max().strftime('%Y-%m-%d')}")
except Exception as e:
    print(f"\n✗ ERROR: Failed to load data: {e}")
    print(f"\n  Please ensure the data file exists:")
    print(f"    - {INPUT_PATH}")
    print(f"\n  You may need to run 01_prepare_hft_lft_panel.py first")
    sys.exit(1)

# =============================================================================
# 1. SUMMARY STATISTICS BY GROUP
# =============================================================================

print("\n" + "-" * 80)
print("1. SUMMARY STATISTICS BY GROUP")
print("-" * 80)

# Create group labels
df['group'] = df.apply(
    lambda x: f"{'HFT' if x['treatment'] == 1 else 'LFT'}_{'Post' if x['post'] == 1 else 'Pre'}",
    axis=1
)

# Calculate detailed summary by group
summary_stats = []

for outcome in OUTCOMES:
    for group in ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']:
        group_data = df[df['group'] == group][outcome].dropna()

        stats_dict = {
            'variable': outcome,
            'group': group,
            'n': len(group_data),
            'mean': group_data.mean(),
            'median': group_data.median(),
            'std': group_data.std(),
            'min': group_data.min(),
            'max': group_data.max(),
            'p1': group_data.quantile(0.01),
            'p5': group_data.quantile(0.05),
            'p25': group_data.quantile(0.25),
            'p75': group_data.quantile(0.75),
            'p95': group_data.quantile(0.95),
            'p99': group_data.quantile(0.99),
            'skewness': stats.skew(group_data),
            'kurtosis': stats.kurtosis(group_data)
        }
        summary_stats.append(stats_dict)

summary_df = pd.DataFrame(summary_stats)

# Save summary statistics
summary_path = OUTPUT_DIR / '01_summary_stats.csv'
summary_df.to_csv(summary_path, index=False)
print(f"✓ Saved summary statistics to: {summary_path}")

# Display key stats
print("\nKey summary statistics (mean by group):")
key_cols = ['variable', 'group', 'n', 'mean', 'median', 'std', 'p5', 'p95']
print(summary_df[key_cols].round(2).to_string(index=False))

# =============================================================================
# 2. DISTRIBUTION ANALYSIS
# =============================================================================

print("\n" + "-" * 80)
print("2. DISTRIBUTION ANALYSIS")
print("-" * 80)

for outcome in OUTCOMES:
    print(f"\nAnalyzing: {outcome}")

    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    fig.suptitle(f'Distribution Analysis: {outcome}', fontsize=14, fontweight='bold')

    # Colors
    colors = {'LFT_Pre': '#1f77b4', 'LFT_Post': '#ff7f0e',
              'HFT_Pre': '#2ca02c', 'HFT_Post': '#d62728'}

    # 1. Histograms by group
    ax = axes[0, 0]
    for group in ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']:
        data = df[df['group'] == group][outcome].dropna()
        ax.hist(data, bins=50, alpha=0.5, label=group, color=colors[group], density=True)
    ax.set_xlabel(outcome)
    ax.set_ylabel('Density')
    ax.set_title('Histograms by Group')
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)

    # 2. Q-Q plots (HFT only)
    ax = axes[0, 1]
    for period, color in [('Pre', '#2ca02c'), ('Post', '#d62728')]:
        group = f'HFT_{period}'
        data = df[df['group'] == group][outcome].dropna()
        if len(data) > 0:
            stats.probplot(data, dist="norm", plot=ax)
            # Get the last line added (the scatter plot)
            lines = ax.get_lines()
            if len(lines) >= 2:
                lines[-2].set_color(color)
                lines[-2].set_label(f'HFT {period}')
    ax.set_title('Q-Q Plot: HFT Groups')
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)

    # 3. Box plots
    ax = axes[1, 0]
    groups_order = ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']
    box_data = [df[df['group'] == g][outcome].dropna() for g in groups_order]
    bp = ax.boxplot(box_data, labels=groups_order, patch_artist=True)
    for patch, group in zip(bp['boxes'], groups_order):
        patch.set_facecolor(colors[group])
        patch.set_alpha(0.6)
    ax.set_ylabel(outcome)
    ax.set_title('Box Plot Comparison')
    ax.grid(alpha=0.3, axis='y')
    plt.setp(ax.xaxis.get_majorticklabels(), rotation=45, ha='right')

    # 4. Skewness and kurtosis
    ax = axes[1, 1]
    ax.axis('off')
    summary_text = f"Distribution Statistics: {outcome}\n\n"
    for group in groups_order:
        group_summary = summary_df[(summary_df['variable'] == outcome) &
                                  (summary_df['group'] == group)]
        if len(group_summary) > 0:
            row = group_summary.iloc[0]
            summary_text += f"{group}:\n"
            summary_text += f"  Skewness: {row['skewness']:.2f}\n"
            summary_text += f"  Kurtosis: {row['kurtosis']:.2f}\n"
            summary_text += f"  Mean: {row['mean']:.2f}\n"
            summary_text += f"  Median: {row['median']:.2f}\n\n"
    ax.text(0.1, 0.5, summary_text, fontsize=10, family='monospace',
            verticalalignment='center')

    plt.tight_layout()
    plt.savefig(DIST_DIR / f'{outcome}_distributions.png', dpi=150, bbox_inches='tight')
    plt.close()

    print(f"  ✓ Saved: {outcome}_distributions.png")

print(f"\n✓ All distribution plots saved to: {DIST_DIR}")

# =============================================================================
# 3. TIME SERIES ANALYSIS
# =============================================================================

print("\n" + "-" * 80)
print("3. TIME SERIES ANALYSIS")
print("-" * 80)

# Calculate daily means by treatment
daily_means = df.groupby(['date', 'treatment']).agg({
    'effective_spread_bps_mean': 'mean',
    'realized_spread_5min_bps_mean': 'mean',
    'price_impact_5min_bps_mean': 'mean',
    'maker_share': 'mean',
    'daily_volume': 'sum',
    'n_trades': 'sum'
}).reset_index()

# Add migration date line
migration_date = pd.to_datetime('2025-08-23')

for outcome in OUTCOMES:
    print(f"\nPlotting time series: {outcome}")

    fig, ax = plt.subplots(figsize=(14, 6))

    # Plot each treatment group
    for treatment_value, label, color in [(0, 'LFT (Control)', '#1f77b4'),
                                           (1, 'HFT (Treatment)', '#d62728')]:
        group_data = daily_means[daily_means['treatment'] == treatment_value].sort_values('date')

        # Raw data
        ax.plot(group_data['date'], group_data[outcome],
                marker='o', markersize=3, alpha=0.4, color=color, linewidth=1)

        # 3-day moving average
        ma3 = group_data[outcome].rolling(window=3, center=True).mean()
        ax.plot(group_data['date'], ma3,
                linewidth=2.5, label=f'{label} (3-day MA)', color=color)

    # Migration date line
    ax.axvline(migration_date, color='black', linestyle='--',
               linewidth=2, label='AWS Migration (Aug 23)')

    ax.set_xlabel('Date', fontsize=12)
    ax.set_ylabel(outcome, fontsize=12)
    ax.set_title(f'Daily Means: {outcome}', fontsize=14, fontweight='bold')
    ax.legend(fontsize=10, loc='best')
    ax.grid(alpha=0.3)
    plt.xticks(rotation=45, ha='right')
    plt.tight_layout()

    plt.savefig(TS_DIR / f'{outcome}_time_series.png', dpi=150, bbox_inches='tight')
    plt.close()

    print(f"  ✓ Saved: {outcome}_time_series.png")

print(f"\n✓ All time series plots saved to: {TS_DIR}")

# =============================================================================
# 4. OUTLIER ANALYSIS
# =============================================================================

print("\n" + "-" * 80)
print("4. OUTLIER ANALYSIS")
print("-" * 80)

outlier_summary = []

for outcome in OUTCOMES:
    print(f"\nAnalyzing outliers: {outcome}")

    for group in ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']:
        group_data = df[df['group'] == group][outcome].dropna()

        # Calculate outlier thresholds
        p1, p5, p95, p99 = group_data.quantile([0.01, 0.05, 0.95, 0.99])
        iqr = group_data.quantile(0.75) - group_data.quantile(0.25)
        lower_bound = group_data.quantile(0.25) - 1.5 * iqr
        upper_bound = group_data.quantile(0.75) + 1.5 * iqr

        # Count outliers
        n_below_p1 = (group_data < p1).sum()
        n_above_p99 = (group_data > p99).sum()
        n_below_p5 = (group_data < p5).sum()
        n_above_p95 = (group_data > p95).sum()
        n_iqr_outliers = ((group_data < lower_bound) | (group_data > upper_bound)).sum()

        outlier_summary.append({
            'variable': outcome,
            'group': group,
            'n_total': len(group_data),
            'n_below_p1': n_below_p1,
            'n_above_p99': n_above_p99,
            'n_below_p5': n_below_p5,
            'n_above_p95': n_above_p95,
            'n_iqr_outliers': n_iqr_outliers,
            'pct_below_p1': n_below_p1 / len(group_data) * 100,
            'pct_above_p99': n_above_p99 / len(group_data) * 100,
            'pct_iqr_outliers': n_iqr_outliers / len(group_data) * 100
        })

outlier_df = pd.DataFrame(outlier_summary)

# Save outlier summary
outlier_path = OUTPUT_DIR / '01_outlier_analysis.csv'
outlier_df.to_csv(outlier_path, index=False)
print(f"\n✓ Saved outlier analysis to: {outlier_path}")

# Display outlier summary
print("\nOutlier Analysis Summary:")
display_cols = ['variable', 'group', 'n_total', 'pct_below_p1', 'pct_above_p99', 'pct_iqr_outliers']
print(outlier_df[display_cols].round(2).to_string(index=False))

# =============================================================================
# 5. KEY INSIGHTS
# =============================================================================

print("\n" + "=" * 80)
print("KEY INSIGHTS FROM EXPLORATORY ANALYSIS")
print("=" * 80)

print("\n1. Sample Characteristics:")
print(f"   - Total observations: {len(df):,}")
print(f"   - HFT group: {(df['treatment']==1).sum():,} ({df['treatment'].mean()*100:.1f}%)")
print(f"   - LFT group: {(df['treatment']==0).sum():,} ({(1-df['treatment']).mean()*100:.1f}%)")
print(f"   - Pre-period: {(df['post']==0).sum():,}")
print(f"   - Post-period: {(df['post']==1).sum():,}")

print("\n2. Distribution Patterns:")
for outcome in OUTCOMES[:3]:  # Focus on spread metrics
    print(f"\n   {outcome}:")
    for group in ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']:
        row = summary_df[(summary_df['variable'] == outcome) &
                         (summary_df['group'] == group)].iloc[0]
        print(f"     {group}: mean={row['mean']:.2f}, skew={row['skewness']:.2f}")

print("\n3. Outlier Prevalence:")
high_outlier_vars = outlier_df.groupby('variable')['pct_iqr_outliers'].mean().sort_values(ascending=False)
print("   Variables with most outliers (IQR method):")
for var, pct in high_outlier_vars.head(3).items():
    print(f"     {var}: {pct:.1f}%")

print("\n4. Recommendations for Trimming:")
for outcome in OUTCOMES:
    for group in ['LFT_Pre', 'LFT_Post', 'HFT_Pre', 'HFT_Post']:
        row = outlier_df[(outlier_df['variable'] == outcome) &
                         (outlier_df['group'] == group)].iloc[0]
        if row['pct_iqr_outliers'] > 5:
            print(f"   - {outcome} ({group}): {row['pct_iqr_outliers']:.1f}% outliers, consider 5/95 trim")

print("\n✓ Phase 2 Complete: All exploratory analyses saved")
print(f"\nOutput directory: {OUTPUT_DIR}")
