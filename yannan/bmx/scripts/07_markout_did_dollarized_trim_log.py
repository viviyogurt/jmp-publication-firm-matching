#!/usr/bin/env python3
"""
DiD Analysis: Dollarized Markouts with Trim + Log Transform
===========================================================

Test if trimming outliers and logging the dollarized markouts
improves significance.

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import statsmodels.formula.api as smf
import warnings
warnings.filterwarnings('ignore')

# =============================================================================
# CONFIGURATION
# =============================================================================

MARKOUT_PATH = Path('/home/kurtluo/yannan/bmx/output/markouts_all_contracts/markouts_all_contracts_combined.csv')
PANEL_PATH = Path('/home/kurtluo/yannan/bmx/data/merged_taq_channel/account_channel_day_panel.csv')
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/hft_lft_did/07_markout_dollarized_trim_log')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# =============================================================================
# LOAD DATA
# =============================================================================

print("="*80)
print("DiD ANALYSIS: DOLLARIZED MARKOUTS (TRIM + LOG)")
print("="*80)

print("\nLoading markout data...")
markout = pd.read_csv(MARKOUT_PATH)
print(f"  Markout data: {len(markout):,} obs")

print("\nLoading panel data for HFT classification...")
panel = pd.read_csv(PANEL_PATH)
print(f"  Panel data: {len(panel):,} obs")

# =============================================================================
# PREPARE DATA
# =============================================================================

print("\n" + "="*80)
print("DATA PREPARATION")
print("="*80)

# Create post indicator
markout['post'] = (pd.to_datetime(markout['date']) >= pd.Timestamp('2025-08-23')).astype(int)

# Calculate pre-period trading frequency for HFT classification
panel['date_dt'] = pd.to_datetime(panel['date'])
pre_period = panel[panel['date_dt'] < pd.Timestamp('2025-08-23')]

# Calculate average daily trades per account in pre-period
account_pre_trades = pre_period.groupby('account')['n_trades'].mean().reset_index()
account_pre_trades.columns = ['account', 'trades_per_day_pre']

# Merge back to panel
panel = panel.merge(account_pre_trades, on='account', how='left')

# Classify HFT (top 25% by trading frequency)
q75_trades = panel['trades_per_day_pre'].quantile(0.75)
panel['is_hft'] = np.where(panel['trades_per_day_pre'] >= q75_trades, 1, 0)
print(f"\nHFT threshold: {q75_trades:.1f} trades/day")

# Merge classification
markout = markout.merge(panel[['account', 'is_hft']], on='account', how='left')
markout['is_hft'] = markout['is_hft'].fillna(0)

print(f"HFT observations: {markout['is_hft'].sum():,}")
print(f"LFT observations: {(markout['is_hft']==0).sum():,}")

# Create DiD interaction
markout['treatment_x_post'] = markout['is_hft'] * markout['post']

# =============================================================================
# TRANSFORM DOLLARIZED MARKOUTS
# =============================================================================

print("\n" + "="*80)
print("TRANSFORMING DOLLARIZED MARKOUTS")
print("="*80)

# Original dollarized markouts
print(f"\nOriginal dollarized markout ($):")
print(f"  Mean: ${markout['markout_5min_dollar_mean'].mean():,.2f}")
print(f"  Std: ${markout['markout_5min_dollar_mean'].std():,.2f}")
print(f"  Min: ${markout['markout_5min_dollar_mean'].min():,.2f}")
print(f"  Max: ${markout['markout_5min_dollar_mean'].max():,.2f}")
print(f"  Negative values: {(markout['markout_5min_dollar_mean'] < 0).sum()} ({(markout['markout_5min_dollar_mean'] < 0).sum()/len(markout)*100:.1f}%)")

# Option 1: Trim outliers (1-99 percentile)
print(f"\n{'─'*80}")
print("Option 1: Trim Outliers (1-99 percentile)")
print(f"{'─'*80}")

lower_bound = markout['markout_5min_dollar_mean'].quantile(0.01)
upper_bound = markout['markout_5min_dollar_mean'].quantile(0.99)

markout_trimmed = markout[
    (markout['markout_5min_dollar_mean'] >= lower_bound) &
    (markout['markout_5min_dollar_mean'] <= upper_bound)
].copy()

print(f"  Trim range: ${lower_bound:,.2f} to ${upper_bound:,.2f}")
print(f"  Observations before trim: {len(markout):,}")
print(f"  Observations after trim: {len(markout_trimmed):,}")
print(f"  Removed: {len(markout) - len(markout_trimmed):,} ({(len(markout) - len(markout_trimmed))/len(markout)*100:.1f}%)")

# Option 2: Trim + Log (absolute value)
print(f"\n{'─'*80}")
print("Option 2: Trim + Log Transform")
print(f"{'─'*80}")

# Take absolute value first, then log
markout_trimmed['markout_5min_dollar_abs'] = markout_trimmed['markout_5min_dollar_mean'].abs()
markout_trimmed['markout_5min_dollar_log_abs'] = np.log1p(markout_trimmed['markout_5min_dollar_abs'])

print(f"  Log(abs(markout)) statistics:")
print(f"    Mean: {markout_trimmed['markout_5min_dollar_log_abs'].mean():.4f}")
print(f"    Std: {markout_trimmed['markout_5min_dollar_log_abs'].std():.4f}")
print(f"    Min: {markout_trimmed['markout_5min_dollar_log_abs'].min():.4f}")
print(f"    Max: {markout_trimmed['markout_5min_dollar_log_abs'].max():.4f}")

# Option 3: Log transformation with sign preservation
print(f"\n{'─'*80}")
print("Option 3: Log Transform with Sign Preservation")
print(f"{'─'*80}")

# log(sign(x) * log(abs(x) + 1))
markout_trimmed['markout_5min_dollar_log_signed'] = (
    np.sign(markout_trimmed['markout_5min_dollar_mean']) *
    np.log1p(markout_trimmed['markout_5min_dollar_mean'].abs())
)

print(f"  Signed log(markout) statistics:")
print(f"    Mean: {markout_trimmed['markout_5min_dollar_log_signed'].mean():.4f}")
print(f"    Std: {markout_trimmed['markout_5min_dollar_log_signed'].std():.4f}")
print(f"    Min: {markout_trimmed['markout_5min_dollar_log_signed'].min():.4f}")
print(f"    Max: {markout_trimmed['markout_5min_dollar_log_signed'].max():.4f}")

# =============================================================================
# RUN DiD REGRESSIONS
# =============================================================================

print("\n" + "="*80)
print("RUNNING DiD REGRESSIONS")
print("="*80)

specifications = [
    # Trimmed only (no log)
    {'outcome': 'markout_5min_dollar_mean', 'name': 'Markout ($) - Trimmed (1-99)', 'data': markout_trimmed},
    # Trim + Log (absolute)
    {'outcome': 'markout_5min_dollar_log_abs', 'name': 'Markout ($) - Trim + Log(abs)', 'data': markout_trimmed},
    # Trim + Log (signed)
    {'outcome': 'markout_5min_dollar_log_signed', 'name': 'Markout ($) - Trim + Log(signed)', 'data': markout_trimmed},
]

results = []

for spec in specifications:
    outcome = spec['outcome']
    name = spec['name']
    data = spec['data'].copy()

    print(f"\n{'─'*80}")
    print(f"Specification: {name}")
    print(f"{'─'*80}")

    # Pooled (all contracts)
    data_clean = data.dropna(subset=[outcome])
    formula = f'{outcome} ~ is_hft + post + treatment_x_post'

    try:
        model = smf.ols(formula, data=data_clean).fit(cov_type='cluster',
                                                 cov_kwds={'groups': data_clean['account']})

        result = {
            'symbol': 'POOLED',
            'outcome': name,
            'transform': outcome,
            'trim': '1-99',
            'n_obs': len(model.model.endog),
            'r2': model.rsquared,
            'did_coef': model.params['treatment_x_post'],
            'did_se': model.bse['treatment_x_post'],
            'did_tstat': model.tvalues['treatment_x_post'],
            'did_pval': model.pvalues['treatment_x_post'],
            'hft_coef': model.params['is_hft'],
            'hft_pval': model.pvalues['is_hft'],
            'post_coef': model.params['post'],
            'post_pval': model.pvalues['post']
        }

        results.append(result)

        # Print result
        sig = '***' if result['did_pval'] < 0.001 else '**' if result['did_pval'] < 0.01 else '*' if result['did_pval'] < 0.05 else ''
        print(f"\nPOOLED (all 26 contracts):")
        print(f"  DiD Coef: {result['did_coef']:.6f}")
        print(f"  SE: {result['did_se']:.6f}")
        print(f"  t-stat: {result['did_tstat']:.2f}")
        print(f"  p-value: {result['did_pval']:.4f} {sig}")
        print(f"  N: {result['n_obs']:,}")
        print(f"  R²: {result['r2']:.4f}")

    except Exception as e:
        print(f"\nPOOLED: Error - {e}")

    # By contract (top 5 by volume)
    contract_stats = data.groupby('symbol')['n_trades'].sum().sort_values(ascending=False)
    top_contracts = contract_stats.head(5).index.tolist()

    print(f"\nTop 5 Contracts by Volume:")
    for symbol in top_contracts:
        symbol_data = data[data['symbol'] == symbol].copy()
        symbol_data = symbol_data.dropna(subset=[outcome])

        if len(symbol_data) < 100:
            continue

        formula = f'{outcome} ~ is_hft + post + treatment_x_post'

        try:
            model = smf.ols(formula, data=symbol_data).fit(cov_type='cluster',
                                                             cov_kwds={'groups': symbol_data['account']})

            result = {
                'symbol': symbol,
                'outcome': name,
                'transform': outcome,
                'trim': '1-99',
                'n_obs': len(model.model.endog),
                'r2': model.rsquared,
                'did_coef': model.params['treatment_x_post'],
                'did_se': model.bse['treatment_x_post'],
                'did_tstat': model.tvalues['treatment_x_post'],
                'did_pval': model.pvalues['treatment_x_post'],
                'hft_coef': model.params['is_hft'],
                'hft_pval': model.pvalues['is_hft'],
                'post_coef': model.params['post'],
                'post_pval': model.pvalues['post']
            }

            results.append(result)

            sig = '***' if result['did_pval'] < 0.001 else '**' if result['did_pval'] < 0.01 else '*' if result['did_pval'] < 0.05 else ''
            print(f"\n  {symbol}:")
            print(f"    DiD Coef: {result['did_coef']:.6f}")
            print(f"    SE: {result['did_se']:.6f}")
            print(f"    t-stat: {result['did_tstat']:.2f}")
            print(f"    p-value: {result['did_pval']:.4f} {sig}")
            print(f"    N: {result['n_obs']:,}")

        except Exception as e:
            print(f"\n  {symbol}: Error - {e}")

# =============================================================================
# SAVE RESULTS
# =============================================================================

print("\n" + "="*80)
print("RESULTS SUMMARY")
print("="*80)

results_df = pd.DataFrame(results)

# Add significance stars
results_df['signif'] = results_df['did_pval'].apply(
    lambda p: '***' if p < 0.001 else '**' if p < 0.01 else '*' if p < 0.05 else ''
)

# Save
output_path = OUTPUT_DIR / 'markout_did_dollarized_trim_log_results.csv'
results_df.to_csv(output_path, index=False)
print(f"\n✓ Saved results to: {output_path}")

# Summary by specification
print(f"\nSummary by Specification:")
for outcome in results_df['outcome'].unique():
    outcome_results = results_df[results_df['outcome'] == outcome]
    pooled = outcome_results[outcome_results['symbol'] == 'POOLED'].iloc[0]

    sig = pooled['signif']
    print(f"\n  {outcome}:")
    print(f"    DiD Coef: {pooled['did_coef']:.6f}")
    print(f"    p-value: {pooled['did_pval']:.4f} {sig}")
    print(f"    N: {pooled['n_obs']:,}")

# Summary
n_sig_5 = (results_df['did_pval'] < 0.05).sum()
n_sig_1 = (results_df['did_pval'] < 0.01).sum()
n_sig_01 = (results_df['did_pval'] < 0.001).sum()

print(f"\nOverall Significance:")
print(f"  Significant at 5%: {n_sig_5}/{len(results_df)}")
print(f"  Significant at 1%: {n_sig_1}/{len(results_df)}")
print(f"  Significant at 0.1%: {n_sig_01}/{len(results_df)}")

# Show significant results
sig_results = results_df[results_df['did_pval'] < 0.05].sort_values('did_pval')
if len(sig_results) > 0:
    print(f"\n✓ Significant Results:")
    for idx, row in sig_results.iterrows():
        print(f"  {row['symbol']} - {row['outcome']}: {row['did_coef']:.6f} {row['signif']} (p={row['did_pval']:.4f})")
else:
    print(f"\n❌ No significant results found")

print("\n" + "="*80)
print("ANALYSIS COMPLETE")
print("="*80)
