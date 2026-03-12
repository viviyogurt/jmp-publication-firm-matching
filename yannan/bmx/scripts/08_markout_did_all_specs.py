#!/usr/bin/env python3
"""
DiD Analysis: Markout Log-Signed with All 8 FE Specifications
=============================================================

Every spec includes: is_hft (treat), post, treatment_x_post, and controls.
FE combos: all 2^3 = 8 combinations of {Symbol, Account, Date} FE.

Strategy:
  - No FE: OLS with constant
  - Single FE: numpy bincount demeaning (fast, no pyhdfe needed)
  - 2+ FEs: pyhdfe Somaini-Wolak residualization
  - All specs clustered by account
  - 8 specs run in parallel via ProcessPoolExecutor

Server: 96 cores, 754 GB RAM -- data shared via parquet temp file.
"""

import pandas as pd
import numpy as np
from pathlib import Path
from statsmodels.regression.linear_model import OLS
from concurrent.futures import ProcessPoolExecutor, as_completed
import time
import sys
import warnings
warnings.filterwarnings('ignore')

try:
    import pyhdfe
    HAS_PYHDFE = True
except ImportError:
    HAS_PYHDFE = False

MARKOUT_PATH = Path('/home/kurtluo/yannan/bmx/output/markouts_all_contracts/markouts_all_contracts_combined.csv')
PANEL_PATH = Path('/home/kurtluo/yannan/bmx/data/merged_taq_channel/account_channel_day_panel.csv')
OUTPUT_DIR = Path('/home/kurtluo/yannan/bmx/output/hft_lft_did/08_markout_all_specs')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

DID_COLS = ['is_hft', 'post', 'treatment_x_post']
CONTROL_COLS = [
    'daily_volume_log', 'avg_trade_size_log',
    'quoted_spread_bps_mean_log', 'volatility_proxy',
]
X_COLS = DID_COLS + CONTROL_COLS
OUTCOME = 'markout_log_signed'

FE_COMBINATIONS = [
    ([], 'No FE'),
    (['symbol'], 'Symbol FE'),
    (['account'], 'Account FE'),
    (['date'], 'Date FE'),
    (['symbol', 'account'], 'Symbol + Account FE'),
    (['symbol', 'date'], 'Symbol + Date FE'),
    (['account', 'date'], 'Account + Date FE'),
    (['symbol', 'account', 'date'], 'Symbol + Account + Date FE'),
]


def demean_single_fe(y, X, group_ids):
    """Within-group demeaning via numpy bincount -- O(n) per column."""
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


def run_spec(spec_id, fe_list, fe_name, data_path):
    """Run one DiD specification in a worker process."""
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs = len(data)
    y = data[OUTCOME].values.astype(np.float64)
    X = data[X_COLS].values.astype(np.float64)
    cluster_ids = data['account_cat'].values

    if len(fe_list) == 0:
        X_aug = np.column_stack([np.ones(n_obs), X])
        col_names = ['const'] + list(X_COLS)
        model = OLS(y, pd.DataFrame(X_aug, columns=col_names)).fit(
            cov_type='cluster', cov_kwds={'groups': cluster_ids})

    elif len(fe_list) == 1:
        fe_col = fe_list[0] + '_id'
        y_dm, X_dm = demean_single_fe(y, X, data[fe_col].values)
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=list(X_COLS))).fit(
            cov_type='cluster', cov_kwds={'groups': cluster_ids})

    elif len(fe_list) == 2:
        import pyhdfe as _pyhdfe
        n_levels = {
            'symbol': int(data['symbol_id'].nunique()),
            'account': int(data['account_id'].nunique()),
            'date': int(data['date_id'].nunique()),
        }
        fe_order = sorted(fe_list, key=lambda x: n_levels[x])
        ids = np.column_stack([data[f + '_id'].values for f in fe_order])
        algo = _pyhdfe.create(
            ids, drop_singletons=True,
            compute_degrees=False, residualize_method='sw')
        y_r = algo.residualize(y.reshape(-1, 1)).ravel()
        X_r = algo.residualize(X)
        n_obs = len(y_r)
        keep_mask = ~algo._singleton_indices
        cl = cluster_ids[keep_mask]
        model = OLS(y_r, pd.DataFrame(X_r, columns=list(X_COLS))).fit(
            cov_type='cluster', cov_kwds={'groups': cl})

    else:
        # 3 FEs: iterative demeaning (pyhdfe sw only supports 2)
        fe_cols = [f + '_id' for f in fe_list]
        y_dm = y.copy()
        X_dm = X.copy()
        for iteration in range(50):
            max_change = 0.0
            for fc in fe_cols:
                gids = data[fc].values
                y_prev = y_dm.copy()
                y_dm, X_dm = demean_single_fe(y_dm, X_dm, gids)
                max_change = max(max_change, np.abs(y_dm - y_prev).max())
            if max_change < 1e-8:
                break
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=list(X_COLS))).fit(
            cov_type='cluster', cov_kwds={'groups': cluster_ids})

    pval = model.pvalues['treatment_x_post']
    if pval < 0.001:
        sig = '***'
    elif pval < 0.01:
        sig = '**'
    elif pval < 0.05:
        sig = '*'
    else:
        sig = ''

    return {
        'spec_id': spec_id,
        'spec_name': fe_name,
        'n_obs': n_obs,
        'n_accounts': int(data['account_id'].nunique()),
        'n_symbols': int(data['symbol_id'].nunique()),
        'n_dates': int(data['date_id'].nunique()),
        'r2': model.rsquared,
        'r2_adj': model.rsquared_adj,
        'did_coef': model.params['treatment_x_post'],
        'did_se': model.bse['treatment_x_post'],
        'did_tstat': model.tvalues['treatment_x_post'],
        'did_pval': pval,
        'signif': sig,
        'fe': str(fe_list),
        'controls': True,
        'elapsed_sec': time.time() - t0,
    }


# =====================================================================
# MAIN
# =====================================================================

if __name__ == '__main__':
    print("=" * 80)
    print("DiD: MARKOUT LOG-SIGNED - 8 FE SPECS (PARALLEL + HDFE)")
    print("=" * 80)
    print("pyhdfe available:", HAS_PYHDFE)
    sys.stdout.flush()
    t_start = time.time()

    # -- Load --------------------------------------------------------
    print("\nLoading data...")
    sys.stdout.flush()
    markout = pd.read_csv(MARKOUT_PATH)
    panel = pd.read_csv(PANEL_PATH)
    print("  Markout:", f"{len(markout):,}", "| Panel:", f"{len(panel):,}")
    sys.stdout.flush()

    # -- Treatment & post -------------------------------------------
    markout['post'] = (
        pd.to_datetime(markout['date']) >= pd.Timestamp('2025-08-23')
    ).astype(int)

    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < pd.Timestamp('2025-08-23')]
    acct_freq = pre.groupby('account')['n_trades'].mean().reset_index()
    acct_freq.columns = ['account', 'freq']
    panel = panel.merge(acct_freq, on='account', how='left')
    q75 = panel['freq'].quantile(0.75)
    panel['is_hft'] = (panel['freq'] >= q75).astype(int)
    print("  HFT threshold:", f"{q75:.1f}", "trades/day")
    sys.stdout.flush()

    markout = markout.merge(
        panel[['account', 'is_hft']].drop_duplicates(),
        on='account', how='left',
    )
    markout['is_hft'] = markout['is_hft'].fillna(0).astype(int)
    markout['treatment_x_post'] = markout['is_hft'] * markout['post']

    # -- Controls ---------------------------------------------------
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
    markout['avg_trade_size_log'] = np.log1p(
        markout['avg_trade_size'].abs())
    markout['quoted_spread_bps_mean_log'] = np.log1p(
        markout['quoted_spread_bps_mean'].abs())

    for col in CONTROL_COLS:
        markout[col] = markout[col].fillna(markout[col].median())

    # -- Trim & transform -------------------------------------------
    lb = markout['markout_5min_dollar_mean'].quantile(0.01)
    ub = markout['markout_5min_dollar_mean'].quantile(0.99)
    df = markout[
        (markout['markout_5min_dollar_mean'] >= lb)
        & (markout['markout_5min_dollar_mean'] <= ub)
    ].copy()
    df[OUTCOME] = (
        np.sign(df['markout_5min_dollar_mean'])
        * np.log1p(df['markout_5min_dollar_mean'].abs())
    )

    # -- FE id columns ----------------------------------------------
    df['account_cat'] = df['account'].astype('category')
    df['symbol_id'] = df['symbol'].astype('category').cat.codes
    df['account_id'] = df['account_cat'].cat.codes
    df['date_id'] = df['date'].astype('category').cat.codes

    keep = (
        [OUTCOME] + list(X_COLS)
        + ['symbol_id', 'account_id', 'date_id', 'account_cat']
    )
    df = df.dropna(subset=[OUTCOME] + list(X_COLS))[keep]
    df = df.reset_index(drop=True)

    n_accts = df['account_id'].nunique()
    n_syms = df['symbol_id'].nunique()
    n_dates = df['date_id'].nunique()
    print("  Ready:", f"{len(df):,}", "obs |",
          n_accts, "accts |", n_syms, "syms |", n_dates, "dates")
    sys.stdout.flush()

    # -- Write temp parquet for workers -----------------------------
    tmp = OUTPUT_DIR / '_tmp_data.parquet'
    df.to_parquet(tmp, index=False)
    del markout, panel, df

    t_prep = time.time() - t_start
    print("  Prep time:", f"{t_prep:.1f}s")
    print()
    sys.stdout.flush()

    # -- Run 8 specs in parallel ------------------------------------
    print("=" * 80)
    print("RUNNING 8 SPECS IN PARALLEL")
    print("=" * 80)
    sys.stdout.flush()

    results = []
    with ProcessPoolExecutor(max_workers=8) as pool:
        futs = {}
        for i, (fe_list, fe_name) in enumerate(FE_COMBINATIONS, 1):
            f = pool.submit(run_spec, i, fe_list, fe_name, str(tmp))
            futs[f] = (i, fe_name)

        for fut in as_completed(futs):
            sid, sname = futs[fut]
            try:
                r = fut.result()
                results.append(r)
                line = (
                    "  [%d/8] %-30s DiD=%+.6f (SE=%.6f) p=%.4f%-3s "
                    "R2adj=%.4f [%.1fs]"
                ) % (
                    r['spec_id'], r['spec_name'],
                    r['did_coef'], r['did_se'],
                    r['did_pval'], r['signif'],
                    r['r2_adj'], r['elapsed_sec'],
                )
                print(line)
            except Exception as e:
                print("  [%d/8] %s: FAILED - %s" % (sid, sname, e))
                import traceback
                traceback.print_exc()
            sys.stdout.flush()

    tmp.unlink(missing_ok=True)

    # -- Save & display results -------------------------------------
    print()
    print("=" * 80)
    print("RESULTS")
    print("=" * 80)
    print()

    rdf = pd.DataFrame(results).sort_values('spec_id')
    out = OUTPUT_DIR / 'markout_did_all_specs_results.csv'
    rdf.to_csv(out, index=False)
    print("Saved:", out)
    print()

    print(
        "%3s  %-30s  %11s  %10s  %8s %3s  %8s  %5s"
        % ('#', 'Specification', 'DiD coef', 'SE',
           'p-value', '', 'R2_adj', 'Time')
    )
    print("-" * 90)
    for _, r in rdf.iterrows():
        print(
            "%3d  %-30s  %+11.6f  %10.6f  %8.4f %3s  %8.4f  %4.0fs"
            % (r['spec_id'], r['spec_name'],
               r['did_coef'], r['did_se'],
               r['did_pval'], r['signif'],
               r['r2_adj'], r['elapsed_sec'])
        )

    n_sig5 = int((rdf['did_pval'] < 0.05).sum())
    n_sig1 = int((rdf['did_pval'] < 0.01).sum())
    n_total = len(rdf)
    print()
    print("Significant at 5%%: %d/%d" % (n_sig5, n_total))
    print("Significant at 1%%: %d/%d" % (n_sig1, n_total))
    print("Total wall time: %.1fs" % (time.time() - t_start))
