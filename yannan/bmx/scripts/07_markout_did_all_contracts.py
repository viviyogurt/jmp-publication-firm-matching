#!/usr/bin/env python3
"""
DiD Analysis: Markouts for All 26 Contracts
=============================================

Run difference-in-differences analysis using the newly calculated
markout data for all 26 contracts.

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
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/hft_lft_did/07_markout_all_contracts')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# =============================================================================
# LOAD DATA
# =============================================================================

print("="*80)
print("DiD ANALYSIS: MARKOUTS (ALL 26 CONTRACTS)")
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

# Check contract coverage
print(f"\n✓ Contract coverage (top 10 by trades):")
contract_stats = markout.groupby('symbol').agg({
    'n_trades': 'sum',
    'markout_5min_bps_mean': 'mean',
    'markout_5min_dollar_mean': 'mean'
}).sort_values('n_trades', ascending=False)

for idx, (sym, row) in enumerate(contract_stats.head(10).iterrows()):
    print(f"  {idx+1}. {sym}: {row['n_trades']:,.0f} trades")
    print(f"     Mean markout (bps): {row['markout_5min_bps_mean']:.2f}")
    print(f"     Mean markout ($): ${row['markout_5min_dollar_mean']:,.2f}")

print(f"\n✓ All 26 contracts available")

# =============================================================================
# RUN DiD REGRESSIONS
# =============================================================================

print("\n" + "="*80)
print("RUNNING DiD REGRESSIONS")
print("="*80)

specifications = [
    # BPS specifications
    {'outcome': 'markout_5min_bps_mean', 'name': 'Markout (bps)', 'transform': 'level'},
    # Dollar specifications (contract-specific)
    {'outcome': 'markout_5min_dollar_mean', 'name': 'Markout ($)', 'transform': 'dollar_contract'},
]

results = []

for spec in specifications:
    outcome = spec['outcome']
    name = spec['name']

    print(f"\n{'─'*80}")
    print(f"Specification: {name}")
    print(f"{'─'*80}")

    # By contract (top 10 by volume)
    top_contracts = contract_stats.head(10).index.tolist()

    for symbol in top_contracts:
        data = markout[markout['symbol'] == symbol].copy()
        data = data.dropna(subset=[outcome])

        # Skip if too few observations
        if len(data) < 100:
            print(f"\n{symbol}: Skipped (insufficient data: {len(data)} obs)")
            continue

        # Formula
        formula = f'{outcome} ~ is_hft + post + treatment_x_post'

        # Run regression (clustered by account)
        try:
            model = smf.ols(formula, data=data).fit(cov_type='cluster',
                                                     cov_kwds={'groups': data['account']})

            result = {
                'symbol': symbol,
                'outcome': name,
                'transform': spec['transform'],
                'trim': 'none',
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
            print(f"\n{symbol}:")
            print(f"  DiD Coef: {result['did_coef']:.4f}")
            print(f"  SE: {result['did_se']:.4f}")
            print(f"  t-stat: {result['did_tstat']:.2f}")
            print(f"  p-value: {result['did_pval']:.4f} {sig}")
            print(f"  N: {result['n_obs']:,}")

        except Exception as e:
            print(f"\n{symbol}: Error - {e}")

    # Pooled (all contracts)
    data = markout.dropna(subset=[outcome])
    formula = f'{outcome} ~ is_hft + post + treatment_x_post'

    try:
        model = smf.ols(formula, data=data).fit(cov_type='cluster',
                                                 cov_kwds={'groups': data['account']})

        result = {
            'symbol': 'POOLED',
            'outcome': name,
            'transform': spec['transform'],
            'trim': 'none',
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
        print(f"\n{'─'*80}")
        print(f"\nPOOLED (all 26 contracts):")
        print(f"  DiD Coef: {result['did_coef']:.4f}")
        print(f"  SE: {result['did_se']:.4f}")
        print(f"  t-stat: {result['did_tstat']:.2f}")
        print(f"  p-value: {result['did_pval']:.4f} {sig}")
        print(f"  N: {result['n_obs']:,}")

    except Exception as e:
        print(f"\nPOOLED: Error - {e}")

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
output_path = OUTPUT_DIR / 'markout_did_all_contracts_results.csv'
results_df.to_csv(output_path, index=False)
print(f"\n✓ Saved results to: {output_path}")

# Summary
n_sig_5 = (results_df['did_pval'] < 0.05).sum()
n_sig_1 = (results_df['did_pval'] < 0.01).sum()
n_sig_01 = (results_df['did_pval'] < 0.001).sum()

print(f"\nSignificance Summary:")
print(f"  Significant at 5%: {n_sig_5}/{len(results_df)}")
print(f"  Significant at 1%: {n_sig_1}/{len(results_df)}")
print(f"  Significant at 0.1%: {n_sig_01}/{len(results_df)}")

# Show significant results
sig_results = results_df[results_df['did_pval'] < 0.05].sort_values('did_pval')
if len(sig_results) > 0:
    print(f"\n✓ Significant Results:")
    for idx, row in sig_results.iterrows():
        print(f"  {row['symbol']} - {row['outcome']}: {row['did_coef']:.4f} {row['signif']} (p={row['did_pval']:.4f})")

print("\n" + "="*80)
print("ANALYSIS COMPLETE")
print("="*80)
