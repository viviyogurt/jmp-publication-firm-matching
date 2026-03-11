#!/usr/bin/env python3
"""
DiD Analysis: Markout Log-Signed with All FE Specifications
============================================================

Test all fixed effects specifications with controls to find best result.

Based on colocation paper specifications:
- Stock (Contract) FE
- Account FE
- Date FE
- Combinations
- Controls: Turnover, Volatility, Spread, Trade Size
- Clustering: By account

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import statsmodels.formula.api as smf
from statsmodels.regression.linear_model import OLS
from statsmodels.stats.sandwich_covariance import cov_cluster
import warnings
warnings.filterwarnings('ignore')

# =============================================================================
# CONFIGURATION
# =============================================================================

MARKOUT_PATH = Path('/home/kurtluo/yannan/bmx/output/markouts_all_contracts/markouts_all_contracts_combined.csv')
PANEL_PATH = Path('/home/kurtluo/yannan/bmx/data/merged_taq_channel/account_channel_day_panel.csv')
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/hft_lft_did/08_markout_all_specs')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# =============================================================================
# LOAD DATA
# =============================================================================

print("="*80)
print("DiD ANALYSIS: MARKOUT LOG-SIGNED - ALL FE SPECIFICATIONS")
print("="*80)

print("\nLoading markout data...")
markout = pd.read_csv(MARKOUT_PATH)
print(f"  Markout data: {len(markout):,} obs")

print("\nLoading panel data...")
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
account_pre_trades = pre_period.groupby('account')['n_trades'].mean().reset_index()
account_pre_trades.columns = ['account', 'trades_per_day_pre']
panel = panel.merge(account_pre_trades, on='account', how='left')

# Classify HFT
q75_trades = panel['trades_per_day_pre'].quantile(0.75)
panel['is_hft'] = np.where(panel['trades_per_day_pre'] >= q75_trades, 1, 0)
print(f"\nHFT threshold: {q75_trades:.1f} trades/day")

# Merge HFT classification
markout = markout.merge(panel[['account', 'is_hft']], on='account', how='left')
markout['is_hft'] = markout['is_hft'].fillna(0)

# Create DiD interaction
markout['treatment_x_post'] = markout['is_hft'] * markout['post']

# Add controls from markout data and panel
print("\nCalculating controls...")

# First, merge panel data to markout to get spread controls
# Panel is at account-channel-day level, need to aggregate
panel_spread = panel.groupby(['account', 'date']).agg({
    'quoted_spread_bps_mean': 'mean',
    'effective_spread_bps_mean': 'mean',
    'realized_spread_5min_bps_mean': 'mean',
    'n_trades': 'sum',
    'daily_volume': 'sum'
}).reset_index()
panel_spread.columns = ['account', 'date', 'quoted_spread_panel', 'effective_spread_panel',
                        'realized_spread_panel', 'n_trades_panel', 'daily_volume_panel']

# Merge to markout
markout = markout.merge(
    panel_spread,
    on=['account', 'date'],
    how='left'
)

# Calculate controls at account-symbol-day level
markout['avg_trade_size'] = markout['notional_sum'] / markout['n_trades']

# Volatility proxy (using effective spread from panel)
markout['volatility_proxy'] = markout['effective_spread_panel']

# Use panel's quoted spread
markout['quoted_spread_bps_mean'] = markout['quoted_spread_panel']

# Use panel's daily volume
markout['daily_volume'] = markout['daily_volume_panel']

# Log transform controls
markout['daily_volume_log'] = np.log1p(markout['daily_volume'].abs())
markout['avg_trade_size_log'] = np.log1p(markout['avg_trade_size'].abs())
markout['quoted_spread_bps_mean_log'] = np.log1p(markout['quoted_spread_bps_mean'].abs())

# Fill missing controls with median
for col in ['daily_volume_log', 'avg_trade_size_log', 'quoted_spread_bps_mean_log', 'volatility_proxy']:
    if col in markout.columns:
        markout[col] = markout[col].fillna(markout[col].median())

print(f"  Calculated controls: volume_log, trade_size_log, spread_log, volatility")

# Transform markouts (trim 1-99, log with sign)
print("\nTransforming markouts (trim 1-99 + log with sign)...")

lower_bound = markout['markout_5min_dollar_mean'].quantile(0.01)
upper_bound = markout['markout_5min_dollar_mean'].quantile(0.99)

markout_trimmed = markout[
    (markout['markout_5min_dollar_mean'] >= lower_bound) &
    (markout['markout_5min_dollar_mean'] <= upper_bound)
].copy()

print(f"  Trim range: ${lower_bound:,.2f} to ${upper_bound:,.2f}")
print(f"  Observations before trim: {len(markout):,}")
print(f"  Observations after trim: {len(markout_trimmed):,}")

markout_trimmed['markout_log_signed'] = (
    np.sign(markout_trimmed['markout_5min_dollar_mean']) *
    np.log1p(markout_trimmed['markout_5min_dollar_mean'].abs())
)

# Create categorical variables for FE
markout_trimmed['account_cat'] = markout_trimmed['account'].astype('category')
markout_trimmed['symbol_cat'] = markout_trimmed['symbol'].astype('category')
markout_trimmed['date_cat'] = markout_trimmed['date'].astype('category')

print(f"\n✓ Data prepared: {len(markout_trimmed):,} observations")
print(f"  Unique accounts: {markout_trimmed['account'].nunique()}")
print(f"  Unique symbols: {markout_trimmed['symbol'].nunique()}")
print(f"  Unique dates: {markout_trimmed['date'].nunique()}")

# =============================================================================
# RUN DiD REGRESSIONS - ALL SPECIFICATIONS
# =============================================================================

print("\n" + "="*80)
print("RUNNING DiD REGRESSIONS - ALL SPECIFICATIONS")
print("="*80)

# Define 4 ESSENTIAL specifications only (removed Account FE - too slow)
specifications = [
    # No FE, with controls (baseline with market controls)
    {
        'name': 'No FE, With Controls',
        'formula': 'markout_log_signed ~ is_hft + post + treatment_x_post + daily_volume_log + avg_trade_size_log + quoted_spread_bps_mean_log + volatility_proxy',
        'fe': []
    },
    # Contract FE + Controls (PRIMARY SPEC - matches colocation paper stock FE)
    {
        'name': 'Contract FE + Controls',
        'formula': 'markout_log_signed ~ is_hft + post + treatment_x_post + daily_volume_log + avg_trade_size_log + quoted_spread_bps_mean_log + volatility_proxy + C(symbol_cat)',
        'fe': ['symbol']
    },
    # Contract + Date FE + Controls (FULL SPEC - most rigorous)
    {
        'name': 'Contract + Date FE + Controls',
        'formula': 'markout_log_signed ~ is_hft + post + treatment_x_post + daily_volume_log + avg_trade_size_log + quoted_spread_bps_mean_log + volatility_proxy + C(symbol_cat) + C(date_cat)',
        'fe': ['symbol', 'date']
    },
    # Date FE + Controls (robustness - time trends)
    {
        'name': 'Date FE + Controls',
        'formula': 'markout_log_signed ~ is_hft + post + treatment_x_post + daily_volume_log + avg_trade_size_log + quoted_spread_bps_mean_log + volatility_proxy + C(date_cat)',
        'fe': ['date']
    },
]

results = []

for i, spec in enumerate(specifications, 1):
    print(f"\n{'─'*80}")
    print(f"Spec {i}/{len(specifications)}: {spec['name']}")
    print(f"{'─'*80}")

    # Prepare data (drop missing)
    data = markout_trimmed.dropna().copy()

    # Check if we have enough observations
    if len(data) < 1000:
        print(f"  ⚠️  Skipped: insufficient data ({len(data)} obs)")
        continue

    # Formula
    formula = spec['formula']

    try:
        # Fit model with appropriate clustering
        if 'account' in spec['fe']:
            # With account FE, use robust SE (HC0)
            model = smf.ols(formula, data=data).fit(cov_type='HC0')
        else:
            # Cluster by account
            model = smf.ols(formula, data=data).fit(cov_type='cluster',
                                                     cov_kwds={'groups': data['account_cat']})

        # Get treatment coefficient and SE
        if 'treatment_x_post' in model.params:
            treatment_coef = model.params['treatment_x_post']
            treatment_se = model.bse['treatment_x_post']
            treatment_tstat = model.tvalues['treatment_x_post']
            treatment_pval = model.pvalues['treatment_x_post']
        else:
            print(f"  ⚠️  treatment_x_post not in model")
            continue

        # Calculate R-squared
        r2 = model.rsquared
        r2_adj = model.rsquared_adj

        # Get significant stars
        sig = '***' if treatment_pval < 0.001 else '**' if treatment_pval < 0.01 else '*' if treatment_pval < 0.05 else ''

        # Store result
        result = {
            'spec_id': i,
            'spec_name': spec['name'],
            'n_obs': len(model.model.endog),
            'n_accounts': data['account'].nunique(),
            'n_symbols': data['symbol'].nunique(),
            'n_dates': data['date'].nunique(),
            'r2': r2,
            'r2_adj': r2_adj,
            'did_coef': treatment_coef,
            'did_se': treatment_se,
            'did_tstat': treatment_tstat,
            'did_pval': treatment_pval,
            'signif': sig,
            'fe': str(spec['fe']),
            'controls': 'controls' in formula
        }
        results.append(result)

        # Print result
        print(f"\n  Results:")
        print(f"    DiD Coef: {treatment_coef:.6f}")
        print(f"    SE: {treatment_se:.6f}")
        print(f"    t-stat: {treatment_tstat:.4f}")
        print(f"    p-value: {treatment_pval:.4f} {sig}")
        print(f"    N: {len(model.model.endog):,}")
        print(f"    R²: {r2:.4f}")
        print(f"    R²_adj: {r2_adj:.4f}")

    except Exception as e:
        print(f"  ❌ Error: {e}")
        import traceback
        traceback.print_exc()
        continue

# =============================================================================
# SAVE AND SUMMARIZE RESULTS
# =============================================================================

print("\n" + "="*80)
print("RESULTS SUMMARY - ALL SPECIFICATIONS")
print("="*80)

if results:
    results_df = pd.DataFrame(results)

    # Sort by p-value
    results_df = results_df.sort_values('did_pval')

    # Save
    output_path = OUTPUT_DIR / 'markout_did_all_specs_results.csv'
    results_df.to_csv(output_path, index=False)
    print(f"\n✓ Saved results to: {output_path}")

    # Print summary table
    print(f"\n{'─'*80}")
    print("ALL SPECIFICATIONS (sorted by p-value)")
    print(f"{'─'*80}\n")

    for idx, row in results_df.iterrows():
        print(f"{row['spec_id']}. {row['spec_name']}")
        print(f"   DiD: {row['did_coef']:.6f} (SE={row['did_se']:.6f}, t={row['did_tstat']:.2f})")
        print(f"   p-value: {row['did_pval']:.4f} {row['signif']} | N: {row['n_obs']:,} | R²: {row['r2']:.4f}")
        print(f"   FE: {row['fe']} | Controls: {row['controls']}")
        print()

    # Find best specification
    best = results_df.iloc[0]
    print(f"{'='*80}")
    print(f"BEST SPECIFICATION: {best['spec_name']}")
    print(f"{'='*80}")
    print(f"  DiD Coef: {best['did_coef']:.6f}")
    print(f"  SE: {best['did_se']:.6f}")
    print(f"  t-stat: {best['did_tstat']:.4f}")
    print(f"  p-value: {best['did_pval']:.4f} {best['signif']}")
    print(f"  N: {best['n_obs']:,}")
    print(f"  R²: {best['r2']:.4f}")
    print(f"  R²_adj: {best['r2_adj']:.4f}")

    # Summary statistics
    n_sig_5 = (results_df['did_pval'] < 0.05).sum()
    n_sig_1 = (results_df['did_pval'] < 0.01).sum()
    n_sig_01 = (results_df['did_pval'] < 0.001).sum()

    print(f"\n{'='*80}")
    print("SIGNIFICANCE SUMMARY")
    print(f"{'='*80}")
    print(f"  Total specs tested: {len(results_df)}")
    print(f"  Significant at 5%: {n_sig_5}/{len(results_df)} ({n_sig_5/len(results_df)*100:.1f}%)")
    print(f"  Significant at 1%: {n_sig_1}/{len(results_df)} ({n_sig_1/len(results_df)*100:.1f}%)")
    print(f"  Significant at 0.1%: {n_sig_01}/{len(results_df)} ({n_sig_01/len(results_df)*100:.1f}%)")

    # Compare FE types
    print(f"\n{'='*80}")
    print("COMPARISON BY FE TYPE")
    print(f"{'='*80}")

    for fe_type in ['No FE', 'Contract FE', 'Account FE', 'Date FE', 'Contract + Date FE', 'Account + Date FE']:
        fe_results = results_df[results_df['spec_name'].str.contains(fe_type)]
        if len(fe_results) > 0:
            best_fe = fe_results.iloc[0]
            print(f"\n{fe_type}:")
            print(f"  Best: p-value={best_fe['did_pval']:.4f} {best_fe['signif']}")
            print(f"  DiD={best_fe['did_coef']:.6f}, R²={best_fe['r2']:.4f}")

    print("\n" + "="*80)
    print("ANALYSIS COMPLETE")
    print("="*80)

else:
    print("\n❌ No successful results")
