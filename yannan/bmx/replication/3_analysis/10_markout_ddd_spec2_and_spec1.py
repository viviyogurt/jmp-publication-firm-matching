#!/usr/bin/env python3
"""
Markout DDD: Spec 2 (full sample) then Spec 1 (HFT-only)
========================================================

Spec 2 — saturated interactions (reference cell: LFT + mobile):
  markout_log_signed ~ sum_{cells != ref} (1{cell} x post) + FE + controls
  Cells: (LFT,MM), (LFT,IT), (HFT,mobile), (HFT,MM), (HFT,IT); ref = (LFT,mobile).

  Key contrast for MM vs IT among HFT: coef(hft_mm_post) - coef(hft_it_post).

Spec 1 — HFT subsample (reference: HFT + mobile), same as prior 10_ script:
  markout_log_signed ~ mm_post + arb_post + FE + controls
  DDD = coef(mm_post) - coef(arb_post).

Aligned with 08_markout_did_all_specs.py: outcome, HFT rule, controls, 8 FE, HC1, dof.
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
    import pyhdfe  # noqa: F401
    HAS_PYHDFE = True
except ImportError:
    HAS_PYHDFE = False

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_output_path, get_intermediate_path,
    MIGRATION_DATE, safe_read_csv, require_columns
)

MARKOUT_PATH = get_output_path(
    'markouts_all_contracts',
    'markouts_all_contracts_combined.csv'
)
PANEL_PATH = get_intermediate_path(
    'merged_taq_channel',
    'account_channel_day_panel.csv'
)
OUTPUT_DIR = get_output_path('hft_lft_did', '10_markout_ddd_spec2_spec1')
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

CHANNEL_MM = 'api_official'
CHANNEL_IT = 'api_thirdparty'
CHANNEL_CONTROL = 'mobile'

POST5 = [
    'lft_mm_post', 'lft_it_post', 'hft_mob_post', 'hft_mm_post', 'hft_it_post',
]
CELL5 = ['lft_mm', 'lft_it', 'hft_mob', 'hft_mm', 'hft_it']

EVENT_DATE = pd.Timestamp(MIGRATION_DATE)


def robust_vcov(model):
    return model.cov_HC1


def demean_single_fe(y, X, group_ids):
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


def get_x_cols_spec2(fe_list, control_cols):
    cols = list(POST5)
    has_account_fe = 'account' in fe_list
    has_date_fe = 'date' in fe_list
    if not has_account_fe:
        cols.extend(CELL5)
    if not has_date_fe:
        cols.append('post')
    cols.extend(control_cols)
    return cols


def get_x_cols_spec1(fe_list, control_cols):
    cols = ['mm_post', 'arb_post']
    has_account_fe = 'account' in fe_list
    has_date_fe = 'date' in fe_list
    if not has_account_fe:
        cols.extend(['is_mm', 'is_arb'])
    if not has_date_fe:
        cols.append('post')
    cols.extend(control_cols)
    return cols


def _sig(p):
    if p < 0.001:
        return '***'
    if p < 0.01:
        return '**'
    if p < 0.05:
        return '*'
    return ''


def _combo_se(V, exog_names, names, w):
    idx = [exog_names.index(n) for n in names]
    sub = V[np.ix_(idx, idx)]
    w = np.asarray(w, dtype=np.float64)
    return float(np.sqrt(w @ sub @ w))


def run_spec_spec2(spec_id, fe_list, fe_name, data_path, control_type):
    from scipy import stats as sp_stats
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs_orig = len(data)

    ctrl_cols = CONTROL_COLS_PRE if control_type == 'pre' else CONTROL_COLS_CONTEMP
    x_cols = get_x_cols_spec2(fe_list, ctrl_cols)
    y = data[OUTCOME].values.astype(np.float64)
    X = data[x_cols].values.astype(np.float64)
    n_fe_consumed = 0

    if len(fe_list) == 0:
        X_aug = np.column_stack([np.ones(n_obs_orig), X])
        col_names = ['const'] + x_cols
        model = OLS(y, pd.DataFrame(X_aug, columns=col_names)).fit(cov_type='HC1')
        n_obs = n_obs_orig
    elif len(fe_list) == 1:
        fe_col = fe_list[0] + '_id'
        n_fe_consumed = int(data[fe_col].nunique())
        y_dm, X_dm = demean_single_fe(y, X, data[fe_col].values)
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(cov_type='HC1')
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
        n_fe_consumed = sum([n_levels[f] for f in fe_list])
        model = OLS(y_r, pd.DataFrame(X_r, columns=x_cols)).fit(cov_type='HC1')
    else:
        fe_cols = [f + '_id' for f in fe_list]
        n_fe_consumed = sum([int(data[fc].nunique()) for fc in fe_cols])
        y_dm = y.copy()
        X_dm = X.copy()
        for _ in range(50):
            max_change = 0.0
            for fc in fe_cols:
                gids = data[fc].values
                y_prev = y_dm.copy()
                y_dm, X_dm = demean_single_fe(y_dm, X_dm, gids)
                max_change = max(max_change, np.abs(y_dm - y_prev).max())
            if max_change < 1e-8:
                break
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(cov_type='HC1')
        n_obs = n_obs_orig

    V = robust_vcov(model)
    en = model.model.exog_names
    dof = n_obs - len(x_cols) - n_fe_consumed

    out = {
        'spec_id': spec_id,
        'spec_name': fe_name,
        'n_obs': n_obs,
        'n_accounts': int(data['account_id'].nunique()),
        'n_symbols': int(data['symbol_id'].nunique()),
        'n_dates': int(data['date_id'].nunique()),
        'n_fe_consumed': n_fe_consumed,
        'dof': dof,
        'r2': model.rsquared,
        'r2_adj': model.rsquared_adj,
        'fe': str(fe_list),
        'x_cols': str(x_cols),
        'controls': control_type,
        'clustering': 'HC1_robust',
        'elapsed_sec': time.time() - t0,
        'model': 'spec2_full_sample',
    }

    for k in POST5:
        coef = float(model.params[k])
        se = float(np.sqrt(V[en.index(k), en.index(k)]))
        tstat = coef / se if se > 0 else np.nan
        pval = 2 * sp_stats.t.sf(abs(tstat), df=dof)
        out[f'{k}_coef'] = coef
        out[f'{k}_se'] = se
        out[f'{k}_pval'] = pval

    se_hft_mm_it = _combo_se(V, en, ['hft_mm_post', 'hft_it_post'], [1.0, -1.0])
    c_hft_mm_it = (
        float(model.params['hft_mm_post']) - float(model.params['hft_it_post'])
    )
    t_hft = c_hft_mm_it / se_hft_mm_it if se_hft_mm_it > 0 else np.nan
    p_hft = 2 * sp_stats.t.sf(abs(t_hft), df=dof)
    out['hft_mm_minus_it_coef'] = c_hft_mm_it
    out['hft_mm_minus_it_se'] = se_hft_mm_it
    out['hft_mm_minus_it_pval'] = p_hft
    out['hft_mm_minus_it_sig'] = _sig(p_hft)

    return out


def run_spec_spec1(spec_id, fe_list, fe_name, data_path, control_type):
    from scipy import stats as sp_stats
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs_orig = len(data)

    ctrl_cols = CONTROL_COLS_PRE if control_type == 'pre' else CONTROL_COLS_CONTEMP
    x_cols = get_x_cols_spec1(fe_list, ctrl_cols)
    y = data[OUTCOME].values.astype(np.float64)
    X = data[x_cols].values.astype(np.float64)
    n_fe_consumed = 0

    if len(fe_list) == 0:
        X_aug = np.column_stack([np.ones(n_obs_orig), X])
        col_names = ['const'] + x_cols
        model = OLS(y, pd.DataFrame(X_aug, columns=col_names)).fit(cov_type='HC1')
        n_obs = n_obs_orig
    elif len(fe_list) == 1:
        fe_col = fe_list[0] + '_id'
        n_fe_consumed = int(data[fe_col].nunique())
        y_dm, X_dm = demean_single_fe(y, X, data[fe_col].values)
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(cov_type='HC1')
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
        n_fe_consumed = sum([n_levels[f] for f in fe_list])
        model = OLS(y_r, pd.DataFrame(X_r, columns=x_cols)).fit(cov_type='HC1')
    else:
        fe_cols = [f + '_id' for f in fe_list]
        n_fe_consumed = sum([int(data[fc].nunique()) for fc in fe_cols])
        y_dm = y.copy()
        X_dm = X.copy()
        for _ in range(50):
            max_change = 0.0
            for fc in fe_cols:
                gids = data[fc].values
                y_prev = y_dm.copy()
                y_dm, X_dm = demean_single_fe(y_dm, X_dm, gids)
                max_change = max(max_change, np.abs(y_dm - y_prev).max())
            if max_change < 1e-8:
                break
        model = OLS(y_dm, pd.DataFrame(X_dm, columns=x_cols)).fit(cov_type='HC1')
        n_obs = n_obs_orig

    V = robust_vcov(model)
    en = model.model.exog_names
    dof = n_obs - len(x_cols) - n_fe_consumed

    coef_mm = float(model.params['mm_post'])
    coef_arb = float(model.params['arb_post'])
    idx_mm = en.index('mm_post')
    idx_arb = en.index('arb_post')
    sub = V[np.ix_([idx_mm, idx_arb], [idx_mm, idx_arb])]
    w = np.array([1.0, -1.0])
    ddd_coef = coef_mm - coef_arb
    ddd_se = float(np.sqrt(w @ sub @ w))
    t_ddd = ddd_coef / ddd_se if ddd_se > 0 else np.nan
    p_ddd = 2 * sp_stats.t.sf(abs(t_ddd), df=dof)

    se_mm = float(np.sqrt(V[idx_mm, idx_mm]))
    se_arb = float(np.sqrt(V[idx_arb, idx_arb]))
    p_mm = 2 * sp_stats.t.sf(abs(coef_mm / se_mm) if se_mm > 0 else np.nan, df=dof)
    p_arb = 2 * sp_stats.t.sf(abs(coef_arb / se_arb) if se_arb > 0 else np.nan, df=dof)

    return {
        'spec_id': spec_id,
        'spec_name': fe_name,
        'n_obs': n_obs,
        'n_accounts': int(data['account_id'].nunique()),
        'n_symbols': int(data['symbol_id'].nunique()),
        'n_dates': int(data['date_id'].nunique()),
        'n_fe_consumed': n_fe_consumed,
        'dof': dof,
        'r2': model.rsquared,
        'r2_adj': model.rsquared_adj,
        'mm_post_coef': coef_mm,
        'mm_post_se': se_mm,
        'mm_post_pval': p_mm,
        'arb_post_coef': coef_arb,
        'arb_post_se': se_arb,
        'arb_post_pval': p_arb,
        'ddd_coef': ddd_coef,
        'ddd_se': ddd_se,
        'ddd_pval': p_ddd,
        'ddd_signif': _sig(p_ddd),
        'fe': str(fe_list),
        'x_cols': str(x_cols),
        'controls': control_type,
        'clustering': 'HC1_robust',
        'elapsed_sec': time.time() - t0,
        'model': 'spec1_hft_only',
    }


def build_estimation_frames(markout, panel):
    """Return (df_spec2, df_spec1) after same prep as 08 + interaction columns."""
    markout['post'] = (
        pd.to_datetime(markout['date']) >= EVENT_DATE
    ).astype(int)

    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < EVENT_DATE]
    acct_freq = pre.groupby('account')['n_trades'].mean().reset_index()
    acct_freq.columns = ['account', 'freq']
    panel = panel.merge(acct_freq, on='account', how='left')
    q75 = panel['freq'].quantile(0.75)
    panel['is_hft'] = (panel['freq'] >= q75).astype(int)

    markout = markout.merge(
        panel[['account', 'is_hft']].drop_duplicates(),
        on='account', how='left',
    )
    markout['is_hft'] = markout['is_hft'].fillna(0).astype(int)

    keep_ch = {CHANNEL_MM, CHANNEL_IT, CHANNEL_CONTROL}
    markout = markout[markout['channel'].isin(keep_ch)].copy()

    markout['is_mm'] = (markout['channel'] == CHANNEL_MM).astype(int)
    markout['is_arb'] = (markout['channel'] == CHANNEL_IT).astype(int)
    markout['is_mobile'] = (markout['channel'] == CHANNEL_CONTROL).astype(int)

    ih = markout['is_hft'].astype(int)
    imm = markout['is_mm'].astype(int)
    iar = markout['is_arb'].astype(int)
    imob = markout['is_mobile'].astype(int)
    po = markout['post'].astype(int)

    markout['lft_mm'] = (1 - ih) * imm
    markout['lft_it'] = (1 - ih) * iar
    markout['hft_mob'] = ih * imob
    markout['hft_mm'] = ih * imm
    markout['hft_it'] = ih * iar

    markout['lft_mm_post'] = markout['lft_mm'] * po
    markout['lft_it_post'] = markout['lft_it'] * po
    markout['hft_mob_post'] = markout['hft_mob'] * po
    markout['hft_mm_post'] = markout['hft_mm'] * po
    markout['hft_it_post'] = markout['hft_it'] * po

    markout['mm_post'] = imm * po
    markout['arb_post'] = iar * po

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
    markout['quoted_spread_bps_mean_log'] = np.log1p(
        markout['quoted_spread_bps_mean'].abs())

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
    markout['quoted_spread_bps_mean_log_pre'] = np.log1p(
        markout['qs_pre'].abs())
    markout['volatility_proxy_pre'] = markout['es_pre']

    for col in CONTROL_COLS_CONTEMP + CONTROL_COLS_PRE:
        markout[col] = markout[col].fillna(markout[col].median())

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

    df['account_cat'] = df['account'].astype('category')
    df['symbol_id'] = df['symbol'].astype('category').cat.codes
    df['account_id'] = df['account_cat'].cat.codes
    df['date_id'] = df['date'].astype('category').cat.codes

    base_cols = (
        [OUTCOME, 'is_hft', 'post', 'is_mm', 'is_arb', 'is_mobile']
        + POST5 + CELL5
        + ['mm_post', 'arb_post']
        + ['symbol_id', 'account_id', 'date_id', 'account_cat']
    )
    df = df.dropna(subset=[c for c in base_cols if c in df.columns])[
        base_cols + CONTROL_COLS_PRE + CONTROL_COLS_CONTEMP
    ]
    df = df.reset_index(drop=True)

    df_spec2 = df
    df_spec1 = df[df['is_hft'] == 1].reset_index(drop=True)
    return df_spec2, df_spec1


def run_panel(runner, tmp_path, fe_specs, offset, control_type):
    results = []
    with ProcessPoolExecutor(max_workers=8) as pool:
        futs = {}
        for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
            sid = i + offset
            f = pool.submit(runner, sid, fe_list, fe_name, str(tmp_path), control_type)
            futs[f] = (sid, fe_name)
        for fut in as_completed(futs):
            sid, sname = futs[fut]
            try:
                results.append(fut.result())
            except Exception as e:
                print('  spec_id=%s %s: FAILED - %s' % (sid, sname, e))
                import traceback
                traceback.print_exc()
    return results


if __name__ == '__main__':
    print('=' * 80)
    print('SPEC 2 (full sample, LFT+mobile ref) then SPEC 1 (HFT-only, mobile ref)')
    print('  Outcome:', OUTCOME)
    print('  HC1 | FE dof | 8 FE grids')
    print('=' * 80)
    print('pyhdfe:', HAS_PYHDFE)
    sys.stdout.flush()
    t_start = time.time()

    print('\nLoading...')

    try:
        markout = safe_read_csv(MARKOUT_PATH)
        panel = safe_read_csv(PANEL_PATH)

        # Verify required columns
        require_columns(markout, ['account', 'symbol', 'date', 'markout_5min_dollar_mean'],
                         'markout data')
        require_columns(panel, ['account', 'date', 'n_trades', 'channel',
                         'quoted_spread_bps_mean', 'effective_spread_bps_mean'], 'panel data')

    except Exception as e:
        print('\n  ERROR: Failed to load data:', e)
        print('\n  Please ensure data files exist:')
        print('    -', MARKOUT_PATH)
        print('    -', PANEL_PATH)
        print('\n  You may need to:')
        print('    1. Run the TAQ pipeline first (make data)')
        print('    2. Set BMX_INTERMEDIATE_DIR / BMX_OUTPUT_DIR environment variables')
        sys.exit(1)

    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < EVENT_DATE]
    acct_freq = pre.groupby('account')['n_trades'].mean().reset_index()
    acct_freq.columns = ['account', 'freq']
    panel_m = panel.merge(acct_freq, on='account', how='left')
    q75 = panel_m['freq'].quantile(0.75)
    print(
        '  Markout rows:', f'{len(markout):,}',
        '| HFT q75 (same as 08, panel-weighted):', f'{q75:.1f}', 'trades/day',
    )
    sys.stdout.flush()

    df2, df1 = build_estimation_frames(markout, panel)
    del markout, panel
    print(
        '  Spec 2 sample:', f'{len(df2):,}', 'obs |',
        df2['is_hft'].mean() * 100, '% HFT',
    )
    print(
        '  Spec 1 sample:', f'{len(df1):,}', 'obs (HFT only)',
    )
    sys.stdout.flush()

    tmp2 = OUTPUT_DIR / '_tmp_spec2.parquet'
    tmp1 = OUTPUT_DIR / '_tmp_spec1.parquet'
    df2.to_parquet(tmp2, index=False)
    df1.to_parquet(tmp1, index=False)
    del df2, df1

    fe_specs = [
        ([], 'No FE'),
        (['symbol'], 'Symbol FE'),
        (['account'], 'Account FE'),
        (['date'], 'Date FE'),
        (['symbol', 'account'], 'Symbol + Account FE'),
        (['symbol', 'date'], 'Symbol + Date FE'),
        (['account', 'date'], 'Account + Date FE'),
        (['symbol', 'account', 'date'], 'Symbol + Account + Date FE'),
    ]

    # ----- Spec 2 -----
    print()
    print('=' * 80)
    print('SPEC 2 — FULL SAMPLE (pre-period controls)')
    print('=' * 80)
    sys.stdout.flush()
    r2_pre = run_panel(run_spec_spec2, tmp2, fe_specs, 0, 'pre')
    for r in sorted(r2_pre, key=lambda x: x['spec_id']):
        print(
            '  [%d/8] %-32s HFT_MM-IT=%+.5f (SE=%.5f) p=%.4f %s R2adj=%.4f'
            % (
                r['spec_id'], r['spec_name'],
                r['hft_mm_minus_it_coef'], r['hft_mm_minus_it_se'],
                r['hft_mm_minus_it_pval'], r['hft_mm_minus_it_sig'],
                r['r2_adj'],
            )
        )
    sys.stdout.flush()

    print()
    print('=' * 80)
    print('SPEC 2 — FULL SAMPLE (contemporaneous controls)')
    print('=' * 80)
    r2_co = run_panel(run_spec_spec2, tmp2, fe_specs, 8, 'contemp')
    for r in sorted(r2_co, key=lambda x: x['spec_id']):
        print(
            '  [%d/8] %-32s HFT_MM-IT=%+.5f (SE=%.5f) p=%.4f %s R2adj=%.4f'
            % (
                r['spec_id'] - 8, r['spec_name'],
                r['hft_mm_minus_it_coef'], r['hft_mm_minus_it_se'],
                r['hft_mm_minus_it_pval'], r['hft_mm_minus_it_sig'],
                r['r2_adj'],
            )
        )
    sys.stdout.flush()

    df2s = pd.DataFrame(r2_pre + r2_co)
    out2 = OUTPUT_DIR / 'markout_ddd_spec2_full_sample_results.csv'
    df2s.to_csv(out2, index=False)
    print('\nSaved:', out2)

    # ----- Spec 1 -----
    print()
    print('=' * 80)
    print('SPEC 1 — HFT ONLY (pre-period controls)')
    print('=' * 80)
    r1_pre = run_panel(run_spec_spec1, tmp1, fe_specs, 0, 'pre')
    for r in sorted(r1_pre, key=lambda x: x['spec_id']):
        print(
            '  [%d/8] %-32s DDD=%+.5f (SE=%.5f) p=%.4f %s R2adj=%.4f'
            % (
                r['spec_id'], r['spec_name'],
                r['ddd_coef'], r['ddd_se'],
                r['ddd_pval'], r['ddd_signif'],
                r['r2_adj'],
            )
        )
    sys.stdout.flush()

    print()
    print('=' * 80)
    print('SPEC 1 — HFT ONLY (contemporaneous controls)')
    print('=' * 80)
    r1_co = run_panel(run_spec_spec1, tmp1, fe_specs, 8, 'contemp')
    for r in sorted(r1_co, key=lambda x: x['spec_id']):
        print(
            '  [%d/8] %-32s DDD=%+.5f (SE=%.5f) p=%.4f %s R2adj=%.4f'
            % (
                r['spec_id'] - 8, r['spec_name'],
                r['ddd_coef'], r['ddd_se'],
                r['ddd_pval'], r['ddd_signif'],
                r['r2_adj'],
            )
        )
    sys.stdout.flush()

    tmp2.unlink(missing_ok=True)
    tmp1.unlink(missing_ok=True)

    df1s = pd.DataFrame(r1_pre + r1_co)
    out1 = OUTPUT_DIR / 'markout_ddd_spec1_hft_only_results.csv'
    df1s.to_csv(out1, index=False)
    print('\nSaved:', out1)

    print()
    print('Total wall time: %.1fs' % (time.time() - t_start))
    print()
    print('Spec 2: reference = LFT + mobile. Five coeffs = cell x post vs that ref.')
    print('  hft_mm_minus_it = coef(hft_mm_post) - coef(hft_it_post).')
    print('Spec 1: HFT only, reference = HFT + mobile. DDD = mm_post - arb_post.')
