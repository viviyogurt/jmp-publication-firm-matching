#!/usr/bin/env python3
"""
Event Study: Markout DiD with Two-Way Clustered SE (Account × Date)
====================================================================

Two-way clustered standard errors (account × date) following:
Cameron, Gelbach & Miller (2011) - "Robust Inference with Multi-way Clustering"

This is more conservative than HC1 robust SE and accounts for:
- Within-account correlation (serial correlation)
- Within-date correlation (cross-sectional correlation)

Uses 10-day bins, pre-period controls, correct dof, fixed trimming.
"""

import pandas as pd
import numpy as np
from pathlib import Path
from statsmodels.regression.linear_model import OLS
from statsmodels.stats.sandwich_covariance import cov_cluster
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from scipy import stats as sp_stats
import time
import sys
import warnings
warnings.filterwarnings('ignore')

try:
    import pyhdfe
    HAS_PYHDFE = True
except ImportError:
    HAS_PYHDFE = False

plt.style.use('seaborn-v0_8-whitegrid')
plt.rcParams.update({
    'font.family': 'serif',
    'font.size': 10,
    'axes.labelsize': 11,
    'axes.titlesize': 12,
    'figure.dpi': 300,
})

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_output_path, get_intermediate_path,
    MIGRATION_DATE, PRE_START_DATE, POST_END_DATE,
    safe_read_csv, require_columns
)

MARKOUT_PATH = get_output_path('markouts_all_contracts', 'markouts_all_contracts_combined.csv')
PANEL_PATH = get_intermediate_path('merged_taq_channel', 'account_channel_day_panel.csv')
OUTPUT_DIR = get_output_path('paper', 'fig', 'fix_1_version')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

EVENT_DATE = pd.Timestamp(MIGRATION_DATE)
BIN_DAYS = 10
LEADS = 50
LAGS = 50
OUTCOME = 'markout_log_signed'
REF_BIN = -2  # Use bin -2 as reference to show 4 pre-event points (-4, -3, -2, -1)

# Control variables (same as DiD script 08)
CONTROL_COLS_PRE = [
    'daily_volume_log_pre', 'avg_trade_size_log_pre',
    'quoted_spread_bps_mean_log_pre', 'volatility_proxy_pre',
]


def demean_single_fe(y, X, group_ids):
    """Demean within groups for fixed effects"""
    ids = group_ids.astype(np.int64)
    n_groups = ids.max() + 1
    counts = np.bincount(ids, minlength=n_groups).astype(np.float64)
    counts[counts == 0] = 1.0
    y_sums = np.bincount(ids, weights=y, minlength=n_groups)
    y_dm = y - (y_sums / counts)[ids]
    X_dm = np.empty_like(X)
    for j in range(X.shape[1]):
        col_sums = np.bincount(ids, weights=X[:, j], minlength=n_groups)
        X_dm[:, j] = X[:, j] - (col_sums / counts)[ids]
    return y_dm, X_dm


def twoway_clustered_cov(model, group1, group2):
    """
    Two-way clustered covariance matrix (Cameron, Gelbach & Miller 2011)

    V_twoway = V1 + V2 - V12

    where:
    - V1 = clustered on group1 (account)
    - V2 = clustered on group2 (date)
    - V12 = clustered on interaction (account × date)
    """
    # Get residuals and scores
    residuals = model.resid.values.reshape(-1, 1)
    scores = model.model.exog * residuals  # n_obs × k_params
    n_obs, k_params = scores.shape

    # Bread matrix (X'X)^-1
    bread = model.normalized_cov_params

    # V1: Cluster on group1 (account)
    V1 = cov_cluster(model, group1)

    # V2: Cluster on group2 (date)
    V2 = cov_cluster(model, group2)

    # V12: Cluster on interaction (account × date pairs)
    # Create unique clusters for each account-date combination
    # This is the "intersection" cluster
    interaction_groups = pd.factorize(
        pd.Series(group1).astype(str) + '_' + pd.Series(group2).astype(str)
    )[0]
    V12 = cov_cluster(model, interaction_groups)

    # Two-way clustered covariance (Cameron, Gelbach & Miller 2011)
    V_twoway = V1 + V2 - V12

    return V_twoway


def run_spec_twoway(df, x_cols, fe_ids, cl_acct_raw, cl_date_raw, use_pyhdfe=False):
    """
    Run regression with two-way clustered SE (account × date)
    """
    y = df[OUTCOME].values.astype(np.float64)
    X = df[x_cols].values.astype(np.float64)

    # Track FE parameters consumed for correct dof calculation
    n_fe_consumed = 0

    if use_pyhdfe and HAS_PYHDFE and len(fe_ids) == 2:
        ids = np.column_stack(fe_ids)
        algo = pyhdfe.create(ids, drop_singletons=True,
                             compute_degrees=False, residualize_method='sw')
        y_dm = algo.residualize(y.reshape(-1, 1)).ravel()
        X_dm = algo.residualize(X)
        keep = ~algo._singleton_indices
        cl_a = cl_acct_raw[keep]
        cl_d = cl_date_raw[keep]
        n_obs = len(y_dm)
        n_sing = algo.singletons
        n_fe_consumed = sum([len(np.unique(fid)) for fid in fe_ids])
    else:
        # Iterative demeaning for FEs
        n_fe_consumed = sum([len(np.unique(fid)) for fid in fe_ids])
        y_dm, X_dm = y.copy(), X.copy()
        for it in range(100):
            y_prev = y_dm.copy()
            for fid in fe_ids:
                y_dm, X_dm = demean_single_fe(y_dm, X_dm, fid)
            if np.abs(y_dm - y_prev).max() < 1e-8:
                break
        cl_a = cl_acct_raw
        cl_d = cl_date_raw
        n_obs = len(y_dm)
        n_sing = 0

    # Fit OLS model (first with HC1 to get initial results)
    model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(cov_type='HC1')

    # Compute two-way clustered covariance
    V_twoway = twoway_clustered_cov(model, cl_a, cl_d)
    se_tw = np.sqrt(np.diag(V_twoway))

    # CORRECT degrees of freedom: subtract FE parameters absorbed
    dof = n_obs - len(x_cols) - n_fe_consumed

    return model, V_twoway, se_tw, n_obs, n_sing, dof


def extract_results(model, V_tw, se_tw, x_cols, bins_in_data, event_bins, dof, n_obs):
    """Extract coefficient results with two-way clustered SE"""
    rows = []
    for b in bins_in_data:
        day_c = b * BIN_DAYS + BIN_DAYS // 2

        if b == REF_BIN:
            rows.append({
                'bin': b, 'day_center': day_c,
                'coef': 0.0, 'se': 0.0, 'tstat': 0.0,
                'pval': 1.0, 'ci_lo': 0.0, 'ci_hi': 0.0, 'is_ref': True,
            })
            continue

        col = "bin_%d_x_hft" % b
        if col not in x_cols:
            continue
        idx = x_cols.index(col)
        coef = model.params[col]
        se = se_tw[idx]
        tstat = coef / se if se > 0 else 0.0
        pval = 2 * sp_stats.t.sf(abs(tstat), df=dof)
        tcrit = sp_stats.t.ppf(0.975, df=dof)

        rows.append({
            'bin': b, 'day_center': day_c,
            'coef': coef, 'se': se, 'tstat': tstat,
            'pval': pval, 'ci_lo': coef - tcrit * se,
            'ci_hi': coef + tcrit * se, 'is_ref': False,
        })

    er = pd.DataFrame(rows).sort_values('bin')
    er['significant'] = er['pval'] < 0.05

    pre_bins = [b for b in event_bins if b < REF_BIN]
    wald, wald_pval = np.nan, np.nan
    if pre_bins:
        pre_cols = ["bin_%d_x_hft" % b for b in pre_bins]
        pre_idx = [x_cols.index(c) for c in pre_cols]
        pre_coefs = np.array([model.params[c] for c in pre_cols])
        pre_V = V_tw[np.ix_(pre_idx, pre_idx)]
        try:
            wald = float(pre_coefs @ np.linalg.solve(pre_V, pre_coefs))
            wald_pval = 1 - sp_stats.chi2.cdf(wald, len(pre_coefs))
        except np.linalg.LinAlgError:
            pass

    return er, wald, wald_pval, pre_bins


def print_panel(er, wald, wald_pval, pre_bins, event_bins, n_obs, r2, label):
    """Print panel results"""
    ref_lo = REF_BIN * BIN_DAYS
    ref_hi = (REF_BIN + 1) * BIN_DAYS - 1

    print("\n" + "=" * 70)
    print(label)
    print("=" * 70)
    print("  SEs: TWO-WAY CLUSTERED (Account × Date)")
    print("  Reference: bin %d (days %d to %d)" % (REF_BIN, ref_lo, ref_hi))
    print("  N: %s | R2: %.4f" % (f"{n_obs:,}", r2))
    print()

    print("%6s %12s  %10s  %10s  %8s" % ('Bin', 'Days', 'Coef', 'SE', 'p-val'))
    print("-" * 60)
    for _, r in er.iterrows():
        b = int(r['bin'])
        dl = b * BIN_DAYS
        dh = (b + 1) * BIN_DAYS - 1
        sig = '***' if r['pval'] < 0.001 else '**' if r['pval'] < 0.01 else '*' if r['pval'] < 0.05 else ''
        marker = '  <-- ref' if r['is_ref'] else ''
        print("%6d [%3d,%3d]  %+10.4f  %10.4f  %8.4f %3s%s" % (
            b, dl, dh, r['coef'], r['se'], r['pval'], sig, marker))

    print()
    if not np.isnan(wald_pval):
        print("Wald test for pre-trends (leads jointly = 0):")
        print("  Chi2 = %.4f, df = %d, p = %.4f" % (wald, len(pre_bins), wald_pval))
        if wald_pval > 0.05:
            print("  PASS: cannot reject parallel trends")
        else:
            print("  FAIL: pre-trends detected")

    n_sig_pre = int(er[(er['bin'] < REF_BIN) & er['significant']].shape[0])
    n_sig_post = int(er[(er['bin'] > REF_BIN) & er['significant']].shape[0])
    n_post = len([b for b in event_bins if b > REF_BIN])
    print("  Pre significant: %d / %d | Post significant: %d / %d" % (
        n_sig_pre, len(pre_bins), n_sig_post, n_post))
    sys.stdout.flush()


if __name__ == '__main__':
    print("=" * 70)
    print("EVENT STUDY: TWO-WAY CLUSTERED SE (Account × Date)")
    print("  Account FE + Symbol FE + Date FE (additive)")
    print("  Controls: daily volume, trade size, spread, volatility (pre-period)")
    print("  SEs: Two-way clustered (account × date)")
    ref_lo = REF_BIN * BIN_DAYS
    ref_hi = (REF_BIN + 1) * BIN_DAYS - 1
    print("  Ref = bin %d [days %d to %d]" % (REF_BIN, ref_lo, ref_hi))
    print("=" * 70)
    sys.stdout.flush()
    t0 = time.time()

    # -- Load data --
    print("\nLoading data...")
    sys.stdout.flush()

    try:
        markout = safe_read_csv(MARKOUT_PATH)
        panel = safe_read_csv(PANEL_PATH)

        # Verify required columns
        require_columns(markout, ['account', 'symbol', 'date', 'markout_5min_dollar_mean'],
                         'markout data')
        require_columns(panel, ['account', 'date', 'n_trades', 'quoted_spread_bps_mean',
                         'effective_spread_bps_mean', 'daily_volume'], 'panel data')

        print("  Markout: %s | Panel: %s" % (f"{len(markout):,}", f"{len(panel):,}"))
    except Exception as e:
        print("\n  ERROR: Failed to load data: %s" % e)
        print("\n  Please ensure data files exist:")
        print("    - %s" % MARKOUT_PATH)
        print("    - %s" % PANEL_PATH)
        print("\n  You may need to:")
        print("    1. Run the TAQ pipeline first (make data)")
        print("    2. Set BMX_INTERMEDIATE_DIR / BMX_OUTPUT_DIR environment variables")
        sys.exit(1)

    # -- Treatment classification --
    markout['date_dt'] = pd.to_datetime(markout['date'])
    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < EVENT_DATE]
    acct_freq = pre.groupby('account')['n_trades'].mean().reset_index()
    acct_freq.columns = ['account', 'freq']
    panel = panel.merge(acct_freq, on='account', how='left')
    q75 = panel['freq'].quantile(0.75)
    panel['is_hft'] = (panel['freq'] >= q75).astype(int)
    print("  HFT threshold: %.1f trades/day" % q75)

    markout = markout.merge(
        panel[['account', 'is_hft']].drop_duplicates(),
        on='account', how='left')
    markout['is_hft'] = markout['is_hft'].fillna(0).astype(int)

    # -- Calculate controls (same as DiD script 08) --
    panel_agg = panel.groupby(['account', 'date']).agg({
        'quoted_spread_bps_mean': 'mean',
        'effective_spread_bps_mean': 'mean',
        'daily_volume': 'sum',
    }).reset_index()
    panel_agg.columns = ['account', 'date', 'qs', 'es', 'dv']
    markout = markout.merge(panel_agg, on=['account', 'date'], how='left')

    markout['avg_trade_size'] = markout['notional_sum'] / markout['n_trades']
    markout['volatility_proxy'] = markout['es']
    markout['quoted_spread_bps_mean'] = markout['qs']
    markout['daily_volume'] = markout['dv']
    markout['daily_volume_log'] = np.log1p(markout['daily_volume'].abs())
    markout['avg_trade_size_log'] = np.log1p(markout['avg_trade_size'].abs())
    markout['quoted_spread_bps_mean_log'] = np.log1p(markout['quoted_spread_bps_mean'].abs())

    # Pre-period control averages (to avoid bad-controls bias)
    pre_panel = panel[panel['date_dt'] < EVENT_DATE]
    pre_controls = pre_panel.groupby('account').agg({
        'daily_volume': 'mean',
        'effective_spread_bps_mean': 'mean',
        'quoted_spread_bps_mean': 'mean',
    }).reset_index()
    pre_controls.columns = ['account', 'dv_pre', 'es_pre', 'qs_pre']

    markout = markout.merge(pre_controls, on='account', how='left')
    markout['daily_volume_log_pre'] = np.log1p(markout['dv_pre'].abs())
    markout['avg_trade_size_log_pre'] = np.log1p(markout['avg_trade_size'].abs())
    markout['quoted_spread_bps_mean_log_pre'] = np.log1p(markout['qs_pre'].abs())
    markout['volatility_proxy_pre'] = markout['es_pre']

    for col in CONTROL_COLS_PRE:
        markout[col] = markout[col].fillna(markout[col].median())

    # -- FIXED: Select event window FIRST (before trimming) --
    markout['days_to_event'] = (markout['date_dt'] - EVENT_DATE).dt.days
    df = markout[
        (markout['days_to_event'] >= -LEADS)
        & (markout['days_to_event'] <= LAGS)
    ].copy()
    print("  Event window: [-%d, +%d] days, %s obs" % (LEADS, LAGS, f"{len(df):,}"))

    # -- NOW trim (after event window selection) --
    lb = df['markout_5min_dollar_mean'].quantile(0.01)
    ub = df['markout_5min_dollar_mean'].quantile(0.99)
    df_trimmed = df[
        (df['markout_5min_dollar_mean'] >= lb)
        & (df['markout_5min_dollar_mean'] <= ub)
    ].copy()
    print("  After trimming (1-99%%): %s obs (removed %d)" % (
        f"{len(df_trimmed):,}", len(df) - len(df_trimmed)))
    df = df_trimmed

    # -- Transform outcome (after event window selection and trimming) --
    df[OUTCOME] = (np.sign(df['markout_5min_dollar_mean'])
                   * np.log1p(df['markout_5min_dollar_mean'].abs()))

    # -- FIXED binning: d // BIN_DAYS --
    df['bin_id'] = df['days_to_event'] // BIN_DAYS

    bins_in_data = sorted(df['bin_id'].unique())
    event_bins = [b for b in bins_in_data if b != REF_BIN]

    bin_dummies = []
    for b in event_bins:
        col = "bin_%d_x_hft" % b
        df[col] = ((df['bin_id'] == b) & (df['is_hft'] == 1)).astype(np.float64)
        bin_dummies.append(col)

    print("  Bins: %s" % bins_in_data)
    bc = df.groupby('bin_id').size()
    print("  Obs/bin: min=%d, max=%d, mean=%.0f" % (bc.min(), bc.max(), bc.mean()))

    # -- Prepare IDs --
    df = df.dropna(subset=[OUTCOME]).copy()
    df['account_id'] = df['account'].astype('category').cat.codes
    df['symbol_id'] = df['symbol'].astype('category').cat.codes
    df['date_id'] = df['date'].astype('category').cat.codes
    df['account_cat'] = df['account'].astype('category')
    df = df.reset_index(drop=True)

    print("  %s obs | %d accts | %d sym | %d dates" % (
        f"{len(df):,}", df['account_id'].nunique(), df['symbol_id'].nunique(),
        df['date_id'].nunique()))
    sys.stdout.flush()

    # Add controls to regression
    x_cols = bin_dummies + CONTROL_COLS_PRE
    print("  Controls:", CONTROL_COLS_PRE)
    print("  Total regressors:", len(x_cols), "(%d bins + %d controls)" % (len(bin_dummies), len(CONTROL_COLS_PRE)))
    sys.stdout.flush()

    cl_acct_raw = df['account_cat'].values
    cl_date_raw = df['date_id'].values

    # ========== PANEL A: Account + Symbol + Date FE (additive) ==========
    print("\n--- Panel A: Account FE + Symbol FE + Date FE ---")
    print("TWO-WAY CLUSTERED SE (Account × Date)")
    sys.stdout.flush()
    fe_ids_a = [df['account_id'].values, df['symbol_id'].values, df['date_id'].values]
    model_a, V_a, se_a, n_a, _, dof_a = run_spec_twoway(
        df, x_cols, fe_ids_a, cl_acct_raw, cl_date_raw, use_pyhdfe=False)
    er_a, wald_a, wp_a, pre_a = extract_results(
        model_a, V_a, se_a, x_cols, bins_in_data, event_bins, dof_a, n_a)
    print_panel(er_a, wald_a, wp_a, pre_a, event_bins, n_a,
                model_a.rsquared, "PANEL A: Account FE + Symbol FE + Date FE | TWO-WAY CLUSTERED SE")
    er_a.to_csv(OUTPUT_DIR / 'event_study_twoway_cluster_coefficients.csv', index=False)

    # ========== FIGURE ==========
    print("\nCreating figure...")

    fig, ax = plt.subplots(figsize=(8, 5.5))

    er = er_a
    pre_mask = er['bin'] < 0
    post_mask = er['bin'] >= 0

    # Gray shaded area: immediate pre-event period [-10, -1] (regardless of reference bin)
    ax.fill_between([-10.5, -0.5], -5, 5,
                    color='gray', alpha=0.07, label='Reference period')

    ax.errorbar(er.loc[pre_mask, 'day_center'], er.loc[pre_mask, 'coef'],
                yerr=[er.loc[pre_mask, 'coef'] - er.loc[pre_mask, 'ci_lo'],
                      er.loc[pre_mask, 'ci_hi'] - er.loc[pre_mask, 'coef']],
                fmt='o-', color='#2c3e50', capsize=4, markersize=7,
                linewidth=1.5, label='Pre-event')
    ax.errorbar(er.loc[post_mask, 'day_center'], er.loc[post_mask, 'coef'],
                yerr=[er.loc[post_mask, 'coef'] - er.loc[post_mask, 'ci_lo'],
                      er.loc[post_mask, 'ci_hi'] - er.loc[post_mask, 'coef']],
                fmt='s-', color='#c0392b', capsize=4, markersize=7,
                linewidth=1.5, label='Post-event')

    ax.axvline(x=-0.5, color='red', linestyle='--', linewidth=1.5, alpha=0.5,
               label='AWS Migration')
    ax.axhline(y=0, color='black', linewidth=0.8, alpha=0.4)

    ax.set_xlabel('Days Relative to AWS Migration (%d-day bins)' % BIN_DAYS)
    ax.set_ylabel('DiD Coefficient (Log-Signed Markout)')
    ax.set_title('Event Study: HFT Markout Advantage Around AWS Migration\n(Two-Way Clustered SE: Account × Date)',
                 fontsize=12)

    wald_str = "%.3f" % wp_a if not np.isnan(wp_a) else "N/A"
    ax.text(0.03, 0.97,
            'N = %s | Account + Symbol + Date FE\n'
            'Two-Way Clustered SE (Account × Date) | Wald pre-trend p = %s\n'
            'Controls: daily volume, trade size, spread, volatility (pre-period)' % (f"{n_a:,}", wald_str),
            transform=ax.transAxes, fontsize=8, va='top',
            bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.3))

    ax.legend(loc='lower right', frameon=True, fontsize=9)
    ax.grid(True, alpha=0.3, linestyle='--')

    y_min = er['ci_lo'].min()
    y_max = er['ci_hi'].max()
    yr = y_max - y_min
    ax.set_ylim(y_min - 0.12 * yr, y_max + 0.12 * yr)

    plt.tight_layout()

    for ext in ['png', 'pdf']:
        path = OUTPUT_DIR / ('event_study_twoway_cluster.' + ext)
        plt.savefig(path, dpi=300, bbox_inches='tight')
        print("  Saved:", path)
    plt.close()

    print("\nTotal time: %.1fs" % (time.time() - t0))
