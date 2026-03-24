#!/usr/bin/env python3
"""
HFT vs LFT DiD Analysis - Phase 3: Main DiD Analysis
=====================================================

Purpose:
  - Run comprehensive DiD regressions across all specifications
  - 72 regressions: 6 outcomes × 3 transforms × 3 trims × 4 FE specs
  - Extract and save all regression results

Output:
  - /output/hft_lft_did/03_regression_results.csv (all 72 specs)
  - /output/hft_lft_did/03_coefficient_summary.csv
  - /output/hft_lft_did/03_preferred_specs.csv

Author: Claude Code
Date: 2026-03-11
"""

import pandas as pd
import numpy as np
from pathlib import Path
import sys
import statsmodels.formula.api as smf
from statsmodels.iolib.summary2 import summary_col
import warnings
warnings.filterwarnings('ignore')

# =============================================================================
# CONFIGURATION
# =============================================================================

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import get_output_path, safe_read_csv, require_columns

INPUT_PATH = get_output_path('hft_lft_did', '00_analysis_panel.csv')
OUTPUT_DIR = get_output_path('hft_lft_did')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Outcome variables
OUTCOMES = [
    'effective_spread_bps_mean',
    'realized_spread_5min_bps_mean',
    'price_impact_5min_bps_mean',
    'maker_share',
    'daily_volume',
    'n_trades'
]

# Specification matrix
TRANSFORMS = ['level', 'log']
TRIMS = ['none', '1-99', '5-95']
FE_SPECS = ['none', 'account', 'date', 'both']

# Control variables
CONTROLS_VARLIST = ['log_volume', 'volatility_proxy']

# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def trim_outliers(data, y_var, method):
    """
    Trim outliers by treatment × post groups.

    Parameters:
    -----------
    data : DataFrame
        Input data
    y_var : str
        Variable to trim
    method : str
        'none', '1-99', or '5-95'

    Returns:
    --------
    DataFrame : Data with outliers removed
    """
    if method == 'none':
        return data.copy()

    lower_pct, upper_pct = method.split('-')
    lower = int(lower_pct) / 100
    upper = int(upper_pct) / 100

    result = data.copy()

    # Trim within each treatment × post group
    for treatment in [0, 1]:
        for post in [0, 1]:
            mask = (result['treatment'] == treatment) & (result['post'] == post)
            group_data = result.loc[mask, y_var]

            if len(group_data) > 0:
                lower_bound = group_data.quantile(lower)
                upper_bound = group_data.quantile(upper)

                keep_mask = (~mask) | ((result[y_var] >= lower_bound) & (result[y_var] <= upper_bound))
                result = result[keep_mask].copy()

    return result


def apply_fixed_effects(data, fe_type):
    """
    Apply fixed effects by within-transformation.

    Parameters:
    -----------
    data : DataFrame
        Input data
    fe_type : str
        'none', 'account', 'date', or 'both'

    Returns:
    --------
    DataFrame : Demeaned data
    """
    if fe_type == 'none':
        return data.copy()

    result = data.copy()

    # Columns to exclude from demeaning
    exclude_cols = ['account', 'channel', 'date', 'post', 'treatment', 'is_lft', 'group']

    if fe_type == 'account':
        for col in result.columns:
            if col not in exclude_cols and pd.api.types.is_numeric_dtype(result[col]):
                result[col] = result[col] - result.groupby('account')[col].transform('mean')

    elif fe_type == 'date':
        for col in result.columns:
            if col not in exclude_cols and pd.api.types.is_numeric_dtype(result[col]):
                result[col] = result[col] - result.groupby('date')[col].transform('mean')

    elif fe_type == 'both':
        # First account FE, then date FE
        for col in result.columns:
            if col not in exclude_cols and pd.api.types.is_numeric_dtype(result[col]):
                result[col] = result[col] - result.groupby('account')[col].transform('mean')
                result[col] = result[col] - result.groupby('date')[col].transform('mean')

    return result


def build_formula(y_var, transform, fe, controls):
    """
    Build regression formula.

    Parameters:
    -----------
    y_var : str
        Outcome variable
    transform : str
        'level' or 'log'
    fe : str
        Fixed effects type
    controls : bool
        Include controls

    Returns:
    --------
    str : Regression formula
    """
    # Transform outcome
    if transform == 'log':
        y = f'np.log({y_var} + 1)'
    else:
        y = y_var

    # Base formula
    formula = f'{y} ~ treatment + post + treatment_x_post'

    # Add controls (but not post for log transforms as it's time-invariant)
    if controls and fe in ['none', 'account']:
        formula += ' + log_volume + volatility_proxy'
    elif controls and fe in ['date', 'both']:
        # Date FE absorbs time-varying controls
        formula += ' + log_volume'

    return formula


def run_regression(data, formula, cluster_var):
    """
    Run OLS regression with clustered standard errors.

    Parameters:
    -----------
    data : DataFrame
        Regression data
    formula : str
        Regression formula
    cluster_var : str
        Clustering variable

    Returns:
    --------
    statsmodels results object
    """
    try:
        model = smf.ols(formula, data=data).fit(cov_type='cluster',
                                                 cov_kwds={'groups': data[cluster_var]})
        return model
    except Exception as e:
        print(f"  ⚠ Regression failed: {e}")
        return None


def extract_results(model, spec_info):
    """
    Extract key statistics from regression results.

    Parameters:
    -----------
    model : statsmodels results
        Fitted model
    spec_info : dict
        Specification details

    Returns:
    --------
    dict : Extracted results
    """
    if model is None:
        return {**spec_info, 'n_obs': 0, 'r2': np.nan, 'did_coef': np.nan,
                'did_se': np.nan, 'did_tstat': np.nan, 'did_pval': np.nan}

    results = {
        **spec_info,
        'n_obs': int(model.nobs),
        'r2': model.rsquared,
        'did_coef': model.params.get('treatment_x_post', np.nan),
        'did_se': model.bse.get('treatment_x_post', np.nan),
        'did_tstat': model.tvalues.get('treatment_x_post', np.nan),
        'did_pval': model.pvalues.get('treatment_x_post', np.nan)
    }

    # Add other coefficients
    for param in ['treatment', 'post', 'log_volume', 'volatility_proxy']:
        if param in model.params:
            results[f'{param}_coef'] = model.params[param]
            results[f'{param}_pval'] = model.pvalues[param]

    return results

# =============================================================================
# LOAD DATA
# =============================================================================

print("=" * 80)
print("PHASE 3: MAIN DiD ANALYSIS")
print("=" * 80)

print(f"\nLoading data from: {INPUT_PATH}")

try:
    df = safe_read_csv(INPUT_PATH)
    require_columns(df, ['account', 'date', 'treatment', 'post'], 'analysis panel')
    df['date'] = pd.to_datetime(df['date'])
    print(f"✓ Loaded {len(df):,} observations")
except Exception as e:
    print(f"\n✗ ERROR: Failed to load data: {e}")
    print(f"\n  Please ensure the data file exists:")
    print(f"    - {INPUT_PATH}")
    print(f"\n  You may need to run 01_prepare_hft_lft_panel.py first")
    sys.exit(1)

# =============================================================================
# RUN REGRESSIONS
# =============================================================================

print("\n" + "-" * 80)
print("RUNNING 72 REGRESSIONS")
print("-" * 80)

all_results = []
spec_counter = 0
total_specs = len(OUTCOMES) * len(TRANSFORMS) * len(TRIMS) * len(FE_SPECS)

for outcome in OUTCOMES:
    print(f"\n{'='*60}")
    print(f"Outcome: {outcome}")
    print(f"{'='*60}")

    for transform in TRANSFORMS:
        for trim in TRIMS:
            for fe in FE_SPECS:
                spec_counter += 1

                # Specification info
                spec_info = {
                    'outcome': outcome,
                    'transform': transform,
                    'trim': trim,
                    'fe': fe,
                    'spec_id': spec_counter
                }

                print(f"\n[{spec_counter}/{total_specs}] {transform} | {trim} trim | {fe} FE")

                # 1. Trim outliers
                data_trimmed = trim_outliers(df, outcome, trim)
                n_before = len(df)
                n_after = len(data_trimmed)
                print(f"  Trim: {n_before:,} → {n_after:,} obs ({(n_after/n_before)*100:.1f}% retained)")

                # 2. Apply fixed effects
                data_fe = apply_fixed_effects(data_trimmed, fe)

                # 3. Build formula
                controls = True
                formula = build_formula(outcome, transform, fe, controls)
                print(f"  Formula: {formula[:80]}...")

                # 4. Run regression
                cluster_var = 'account' if fe in ['none', 'account'] else 'date'
                model = run_regression(data_fe, formula, cluster_var)

                # 5. Extract results
                results = extract_results(model, spec_info)
                results['n_after_trim'] = n_after
                results['n_retained_pct'] = n_after / n_before * 100
                all_results.append(results)

                # Print key result
                if model is not None:
                    sig = '***' if results['did_pval'] < 0.01 else '**' if results['did_pval'] < 0.05 else '*' if results['did_pval'] < 0.1 else ''
                    print(f"  ✓ DiD: {results['did_coef']:.4f} ({results['did_se']:.4f}) t={results['did_tstat']:.2f} {sig}")
                else:
                    print(f"  ✗ Regression failed")

# =============================================================================
# COMPILE RESULTS
# =============================================================================

print("\n" + "-" * 80)
print("COMPILING RESULTS")
print("-" * 80)

results_df = pd.DataFrame(all_results)

# Save all results
all_results_path = OUTPUT_DIR / '03_regression_results.csv'
results_df.to_csv(all_results_path, index=False)
print(f"✓ Saved all {len(results_df)} results to: {all_results_path}")

# =============================================================================
# CREATE SUMMARY TABLES
# =============================================================================

print("\n" + "-" * 80)
print("CREATING SUMMARY TABLES")
print("-" * 80)

# 1. Summary by outcome and transform
summary_cols = ['outcome', 'transform', 'trim', 'fe', 'n_obs', 'did_coef',
                'did_se', 'did_tstat', 'did_pval']
summary_table = results_df[summary_cols].copy()
summary_table['significant'] = summary_table['did_pval'] < 0.05

summary_path = OUTPUT_DIR / '03_coefficient_summary.csv'
summary_table.to_csv(summary_path, index=False)
print(f"✓ Saved coefficient summary to: {summary_path}")

# 2. Preferred specifications
preferred_specs = [
    {'outcome': 'effective_spread_bps_mean', 'transform': 'level', 'trim': '1-99', 'fe': 'account'},
    {'outcome': 'effective_spread_bps_mean', 'transform': 'log', 'trim': '1-99', 'fe': 'account'},
    {'outcome': 'effective_spread_bps_mean', 'transform': 'level', 'trim': '5-95', 'fe': 'both'},
]

# Actually, let's create preferred specs for ALL outcomes
preferred_results = []
for outcome in OUTCOMES:
    for pref_num, (transform, trim, fe) in enumerate([
        ('level', '1-99', 'account'),      # Spec 1: Level + 1/99 + Account FE
        ('log', '1-99', 'account'),        # Spec 2: Log + 1/99 + Account FE
        ('level', '5-95', 'both'),         # Spec 3: Level + 5/95 + Both FE
    ], 1):
        pref = results_df[
            (results_df['outcome'] == outcome) &
            (results_df['transform'] == transform) &
            (results_df['trim'] == trim) &
            (results_df['fe'] == fe)
        ].copy()

        if len(pref) > 0:
            pref['preferred_spec'] = pref_num
            preferred_results.append(pref)

preferred_df = pd.concat(preferred_results, ignore_index=True)

preferred_path = OUTPUT_DIR / '03_preferred_specs.csv'
preferred_df.to_csv(preferred_path, index=False)
print(f"✓ Saved preferred specs ({len(preferred_df)} rows) to: {preferred_path}")

# =============================================================================
# DISPLAY KEY RESULTS
# =============================================================================

print("\n" + "=" * 80)
print("KEY RESULTS SUMMARY")
print("=" * 80)

print("\n1. Preferred Specifications by Outcome:")
print("-" * 80)

for outcome in OUTCOMES:
    print(f"\n{outcome}:")
    outcome_prefs = preferred_df[preferred_df['outcome'] == outcome]

    for _, row in outcome_prefs.iterrows():
        spec_name = f"Spec {int(row['preferred_spec'])}: {row['transform']} + {row['trim']} + {row['fe']} FE"
        sig = '***' if row['did_pval'] < 0.01 else '**' if row['did_pval'] < 0.05 else '*' if row['did_pval'] < 0.1 else ''
        print(f"  {spec_name}")
        print(f"    DiD: {row['did_coef']:.4f} (SE={row['did_se']:.4f}, t={row['did_tstat']:.2f}) {sig}")
        print(f"    N={row['n_obs']:,}, R²={row['r2']:.3f}")

print("\n2. Significance Summary:")
print("-" * 80)

sig_summary = results_df.groupby('outcome').agg({
    'did_pval': lambda x: (x < 0.01).sum(),
    'spec_id': 'count'
}).rename(columns={'did_pval': 'n_significant_1pct', 'spec_id': 'n_specs'})

sig_summary['pct_significant'] = sig_summary['n_significant_1pct'] / sig_summary['n_specs'] * 100
print(sig_summary.round(2))

print("\n3. Top 10 Most Significant Results:")
print("-" * 80)

top_results = results_df.sort_values('did_pval').head(10)
for _, row in top_results.iterrows():
    sig = '***' if row['did_pval'] < 0.01 else '**' if row['did_pval'] < 0.05 else '*' if row['did_pval'] < 0.1 else ''
    print(f"{row['outcome'][:30]:30s} | {row['transform']:5s} | {row['trim']:5s} | {row['fe']:6s} | "
          f"DiD={row['did_coef']:8.4f} (t={row['did_tstat']:6.2f}) {sig}")

print("\n4. Results by Transformation:")
print("-" * 80)

for transform in TRANSFORMS:
    transform_df = results_df[results_df['transform'] == transform]
    n_sig = (transform_df['did_pval'] < 0.05).sum()
    n_total = len(transform_df)
    print(f"{transform:6s}: {n_sig}/{n_total} significant ({n_sig/n_total*100:.1f}%)")

print("\n5. Results by Trimming Method:")
print("-" * 80)

for trim in TRIMS:
    trim_df = results_df[results_df['trim'] == trim]
    n_sig = (trim_df['did_pval'] < 0.05).sum()
    n_total = len(trim_df)
    print(f"{trim:5s}: {n_sig}/{n_total} significant ({n_sig/n_total*100:.1f}%)")

print("\n6. Results by Fixed Effects:")
print("-" * 80)

for fe in FE_SPECS:
    fe_df = results_df[results_df['fe'] == fe]
    n_sig = (fe_df['did_pval'] < 0.05).sum()
    n_total = len(fe_df)
    print(f"{fe:6s}: {n_sig}/{n_total} significant ({n_sig/n_total*100:.1f}%)")

# =============================================================================
# FINAL CHECKS
# =============================================================================

print("\n" + "=" * 80)
print("PHASE 3 COMPLETE")
print("=" * 80)

print(f"\nTotal regressions run: {len(results_df)}")
print(f"Significant at 5% level: {(results_df['did_pval'] < 0.05).sum()} ({(results_df['did_pval'] < 0.05).sum()/len(results_df)*100:.1f}%)")
print(f"Significant at 1% level: {(results_df['did_pval'] < 0.01).sum()} ({(results_df['did_pval'] < 0.01).sum()/len(results_df)*100:.1f}%)")

print(f"\nOutput files:")
print(f"  - All results: {all_results_path}")
print(f"  - Summary: {summary_path}")
print(f"  - Preferred specs: {preferred_path}")

print("\n✓ Ready for Phase 4: Robustness Checks")
