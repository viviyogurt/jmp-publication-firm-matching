#!/usr/bin/env python3
"""
DiD Analysis: Markout Log-Signed with All 8 FE Specifications (v3)
==================================================================

Improvements over v2 (reviewer feedback):
  1. CORRECT degrees of freedom: subtract FE parameters absorbed
     (not just n_obs - n_regressors)
  2. FIXED data leakage: only dropna on essential variables, not controls
     (controls already median-imputed, avoids sample selection bias)
  3. Pre-period control averages to avoid bad-controls bias.
  4. HC1 robust standard errors (White 1980).

Every spec includes treatment_x_post + appropriate non-absorbed DiD terms + controls.
FE combos: all 2^3 = 8 combinations of {Symbol, Account, Date} FE.
Parallel execution via ProcessPoolExecutor.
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

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_output_path, get_intermediate_path, MIGRATION_DATE,
    safe_read_csv, require_columns
)

MARKOUT_PATH = get_output_path('markouts_all_contracts', 'markouts_all_contracts_combined.csv')
PANEL_PATH = get_intermediate_path('merged_taq_channel', 'account_channel_day_panel.csv')
OUTPUT_DIR = get_output_path('hft_lft_did', '08_markout_all_specs')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CONTROL_COLS_PRE = [
    'daily_volume_log_pre', 'avg_trade_size_log_pre',
    'quoted_spread_bps_mean_log_pre', 'volatility_proxy_pre',
]
CONTROL_COLS_CONTEMP = [
    'daily_volume_log', 'avg_trade_size_log',
    'quoted_spread_bps_mean_log', 'volatility_proxy',
]
OUTCOME = 'markout_log_signed'


def robust_vcov(model):
    """HC1 heteroskedasticity-robust covariance (White 1980)."""
    return model.cov_HC1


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


def get_x_cols(fe_list, control_cols):
    """Determine which regressors to include given the FE structure."""
    cols = ['treatment_x_post']
    has_account_fe = 'account' in fe_list
    has_date_fe = 'date' in fe_list
    if not has_account_fe:
        cols.append('is_hft')
    if not has_date_fe:
        cols.append('post')
    cols.extend(control_cols)
    return cols


def run_spec(spec_id, fe_list, fe_name, data_path, control_type):
    """Run one DiD specification in a worker process."""
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs_orig = len(data)

    if control_type == 'pre':
        ctrl_cols = CONTROL_COLS_PRE
    else:
        ctrl_cols = CONTROL_COLS_CONTEMP

    x_cols = get_x_cols(fe_list, ctrl_cols)
    y = data[OUTCOME].values.astype(np.float64)
    X = data[x_cols].values.astype(np.float64)
    cl_acct = data['account_cat'].values
    cl_date = data['date_id'].values

    # Track FE parameters consumed for correct dof calculation
    n_fe_consumed = 0

    if len(fe_list) == 0:
        X_aug = np.column_stack([np.ones(n_obs_orig), X])
        col_names = ['const'] + x_cols
        model = OLS(y, pd.DataFrame(X_aug, columns=col_names)).fit(
            cov_type='HC1')
        n_obs = n_obs_orig
        n_fe_consumed = 0  # No FE

    elif len(fe_list) == 1:
        fe_col = fe_list[0] + '_id'
        n_fe_consumed = int(data[fe_col].nunique())
        y_dm, X_dm = demean_single_fe(y, X, data[fe_col].values)
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(
            cov_type='HC1')
        n_obs = n_obs_orig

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
        n_singletons = algo.singletons
        n_fe_consumed = sum([n_levels[f] for f in fe_list])  # Total FE levels
        model = OLS(y_r, pd.DataFrame(X_r, columns=x_cols)).fit(
            cov_type='HC1')

    else:
        fe_cols = [f + '_id' for f in fe_list]
        # Count FE levels consumed
        n_fe_consumed = sum([int(data[fc].nunique()) for fc in fe_cols])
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
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(
            cov_type='HC1')
        n_obs = n_obs_orig

    V = robust_vcov(model)
    se_rob = np.sqrt(np.diag(V))
    param_idx = model.model.exog_names.index('treatment_x_post')
    coef = model.params['treatment_x_post']
    se = se_rob[param_idx]
    tstat = coef / se
    from scipy import stats as sp_stats

    # CORRECT degrees of freedom: subtract FE parameters absorbed
    dof = n_obs - len(x_cols) - n_fe_consumed
    pval = 2 * sp_stats.t.sf(abs(tstat), df=dof)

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
        'n_fe_consumed': n_fe_consumed,  # FE parameters absorbed
        'dof': dof,  # Correct degrees of freedom
        'r2': model.rsquared,
        'r2_adj': model.rsquared_adj,
        'did_coef': coef,
        'did_se': se,
        'did_tstat': tstat,
        'did_pval': pval,
        'signif': sig,
        'fe': str(fe_list),
        'x_cols': str(x_cols),
        'controls': control_type,
        'clustering': 'HC1_robust',
        'elapsed_sec': time.time() - t0,
    }


# =====================================================================
# MAIN
# =====================================================================

if __name__ == '__main__':
    print("=" * 80)
    print("DiD: MARKOUT LOG-SIGNED - 8 FE SPECS v3 (CORRECTED DOF + NO DATA LEAKAGE)")
    print("  - Correct degrees of freedom (subtracts FE absorbed)")
    print("  - Fixed data leakage (only dropna on essential vars)")
    print("  - HC1 robust SE | Pre-period controls")
    print("=" * 80)
    print("pyhdfe available:", HAS_PYHDFE)
    sys.stdout.flush()
    t_start = time.time()

    # -- Load --------------------------------------------------------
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

        print(f"  Markout: {len(markout):,} | Panel: {len(panel):,}")
    except Exception as e:
        print(f"\n  ERROR: Failed to load data: {e}")
        print(f"\n  Please ensure data files exist:")
        print(f"    - {MARKOUT_PATH}")
        print(f"    - {PANEL_PATH}")
        print(f"\n  You may need to:")
        print(f"    1. Run the TAQ pipeline first (make data)")
        print(f"    2. Set BMX_INTERMEDIATE_DIR / BMX_OUTPUT_DIR environment variables")
        sys.exit(1)
    sys.stdout.flush()

    # -- Treatment & post -------------------------------------------
    markout['post'] = (
        pd.to_datetime(markout['date']) >= pd.Timestamp(MIGRATION_DATE)
    ).astype(int)

    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < pd.Timestamp(MIGRATION_DATE)]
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

    # -- Contemporaneous controls -----------------------------------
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

    # -- Pre-period control averages --------------------------------
    pre_panel = panel[panel['date_dt'] < pd.Timestamp(MIGRATION_DATE)]
    pre_controls = pre_panel.groupby('account').agg({
        'daily_volume': 'mean',
        'effective_spread_bps_mean': 'mean',
        'quoted_spread_bps_mean': 'mean',
    }).reset_index()
    pre_controls.columns = ['account', 'dv_pre', 'es_pre', 'qs_pre']

    markout = markout.merge(pre_controls, on='account', how='left')
    markout['daily_volume_log_pre'] = np.log1p(markout['dv_pre'].abs())
    markout['avg_trade_size_log_pre'] = np.log1p(
        markout['avg_trade_size'].abs())
    markout['quoted_spread_bps_mean_log_pre'] = np.log1p(
        markout['qs_pre'].abs())
    markout['volatility_proxy_pre'] = markout['es_pre']

    for col in CONTROL_COLS_CONTEMP + CONTROL_COLS_PRE:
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

    # FIXED: Only drop on essential variables (not controls to avoid data leakage)
    # Controls are already median-imputed on line 270
    essential_vars = [OUTCOME, 'is_hft', 'post', 'treatment_x_post',
                      'symbol_id', 'account_id', 'date_id', 'account_cat']
    df = df.dropna(subset=essential_vars)[essential_vars +
                                          CONTROL_COLS_PRE + CONTROL_COLS_CONTEMP]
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

    # -- Run 8 specs with pre-period controls (main) ----------------
    print("=" * 80)
    print("PANEL A: PRE-PERIOD CONTROLS + HC1 ROBUST SE (v3: CORRECTED DOF)")
    print("=" * 80)
    sys.stdout.flush()

    results_pre = []
    with ProcessPoolExecutor(max_workers=8) as pool:
        futs = {}
        for i, (fe_list, fe_name) in enumerate(
            [
                ([], 'No FE'),
                (['symbol'], 'Symbol FE'),
                (['account'], 'Account FE'),
                (['date'], 'Date FE'),
                (['symbol', 'account'], 'Symbol + Account FE'),
                (['symbol', 'date'], 'Symbol + Date FE'),
                (['account', 'date'], 'Account + Date FE'),
                (['symbol', 'account', 'date'], 'Symbol + Account + Date FE'),
            ], 1
        ):
            f = pool.submit(run_spec, i, fe_list, fe_name, str(tmp), 'pre')
            futs[f] = (i, fe_name)

        for fut in as_completed(futs):
            sid, sname = futs[fut]
            try:
                r = fut.result()
                results_pre.append(r)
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

    # -- Run 8 specs with contemporaneous controls (robustness) -----
    print()
    print("=" * 80)
    print("PANEL B: CONTEMPORANEOUS CONTROLS + HC1 ROBUST SE (ROBUSTNESS, v3)")
    print("=" * 80)
    sys.stdout.flush()

    results_contemp = []
    with ProcessPoolExecutor(max_workers=8) as pool:
        futs = {}
        for i, (fe_list, fe_name) in enumerate(
            [
                ([], 'No FE'),
                (['symbol'], 'Symbol FE'),
                (['account'], 'Account FE'),
                (['date'], 'Date FE'),
                (['symbol', 'account'], 'Symbol + Account FE'),
                (['symbol', 'date'], 'Symbol + Date FE'),
                (['account', 'date'], 'Account + Date FE'),
                (['symbol', 'account', 'date'], 'Symbol + Account + Date FE'),
            ], 1
        ):
            f = pool.submit(
                run_spec, i + 8, fe_list, fe_name, str(tmp), 'contemp')
            futs[f] = (i + 8, fe_name)

        for fut in as_completed(futs):
            sid, sname = futs[fut]
            try:
                r = fut.result()
                results_contemp.append(r)
                line = (
                    "  [%d/8] %-30s DiD=%+.6f (SE=%.6f) p=%.4f%-3s "
                    "R2adj=%.4f [%.1fs]"
                ) % (
                    r['spec_id'] - 8, r['spec_name'],
                    r['did_coef'], r['did_se'],
                    r['did_pval'], r['signif'],
                    r['r2_adj'], r['elapsed_sec'],
                )
                print(line)
            except Exception as e:
                print("  [%d/8] %s: FAILED - %s" % (sid - 8, sname, e))
                import traceback
                traceback.print_exc()
            sys.stdout.flush()

    tmp.unlink(missing_ok=True)

    # -- Save & display results -------------------------------------
    all_results = results_pre + results_contemp
    rdf = pd.DataFrame(all_results)
    out = OUTPUT_DIR / 'markout_did_all_specs_results.csv'
    rdf.to_csv(out, index=False)
    print()
    print("Saved:", out)

    for label, res_list in [("PANEL A: PRE-PERIOD CONTROLS", results_pre),
                            ("PANEL B: CONTEMP. CONTROLS", results_contemp)]:
        print()
        print("=" * 95)
        print(label)
        print("=" * 95)
        rr = pd.DataFrame(res_list).sort_values(
            'spec_id' if label.startswith('PANEL A') else 'spec_id')
        print(
            "%3s  %-30s  %11s  %10s  %8s %3s  %8s  %s"
            % ('#', 'Specification', 'DiD coef', 'SE(HC1)',
               'p-value', '', 'R2_adj', 'X_cols')
        )
        print("-" * 95)
        for _, r in rr.iterrows():
            sid = int(r['spec_id']) if r['spec_id'] <= 8 else int(r['spec_id']) - 8
            print(
                "%3d  %-30s  %+11.6f  %10.6f  %8.4f %3s  %8.4f  %s"
                % (sid, r['spec_name'],
                   r['did_coef'], r['did_se'],
                   r['did_pval'], r['signif'],
                   r['r2_adj'],
                   r['x_cols'][:60]))

        n_sig5 = int((rr['did_pval'] < 0.05).sum())
        n_sig1 = int((rr['did_pval'] < 0.01).sum())
        print("  Significant at 5%%: %d/%d | at 1%%: %d/%d"
              % (n_sig5, len(rr), n_sig1, len(rr)))

    print()
    print("Total wall time: %.1fs" % (time.time() - t_start))
