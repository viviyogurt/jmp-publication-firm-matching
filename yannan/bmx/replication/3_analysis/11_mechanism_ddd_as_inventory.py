#!/usr/bin/env python3
"""
Mechanism DDD: adverse selection (price impact) vs inventory (crossings, BBO)
==============================================================================

Same Spec 1 / Spec 2 design as 10_markout_ddd_spec2_and_spec1.py, but outcomes
from account_channel_day_panel_enhanced merged onto markout rows (keeps symbol FE).

Isolation: high_maker vs low_maker subsamples (pre-period maker_share median within channel).

Outputs: output/hft_lft_did/11_mechanism_as_inventory/
"""

from __future__ import annotations

import sys
import time
import warnings
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats as sp_stats
from statsmodels.regression.linear_model import OLS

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
ENHANCED_PATH = get_intermediate_path(
    'merged_taq_channel',
    'account_channel_day_panel_enhanced.csv'
)
OUTPUT_DIR = get_output_path('hft_lft_did', '11_mechanism_as_inventory')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CONTROL_COLS_PRE = [
    'daily_volume_log_pre', 'avg_trade_size_log_pre',
    'quoted_spread_bps_mean_log_pre', 'volatility_proxy_pre',
]
CONTROL_COLS_CONTEMP = [
    'daily_volume_log', 'avg_trade_size_log',
    'quoted_spread_bps_mean_log', 'volatility_proxy',
]

CHANNEL_MM = 'api_official'
CHANNEL_IT = 'api_thirdparty'
CHANNEL_CONTROL = 'mobile'

POST5 = [
    'lft_mm_post', 'lft_it_post', 'hft_mob_post', 'hft_mm_post', 'hft_it_post',
]
CELL5 = ['lft_mm', 'lft_it', 'hft_mob', 'hft_mm', 'hft_it']

EVENT_DATE = pd.Timestamp(MIGRATION_DATE)

REG_OUTCOME = 'reg_outcome'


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
    if 'account' not in fe_list:
        cols.extend(CELL5)
    if 'date' not in fe_list:
        cols.append('post')
    cols.extend(control_cols)
    return cols


def get_x_cols_spec1(fe_list, control_cols):
    cols = ['mm_post', 'arb_post']
    if 'account' not in fe_list:
        cols.extend(['is_mm', 'is_arb'])
    if 'date' not in fe_list:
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
    idx = [list(exog_names).index(n) for n in names]
    sub = V[np.ix_(idx, idx)]
    w = np.asarray(w, dtype=np.float64)
    return float(np.sqrt(w @ sub @ w))


def run_spec_spec2(spec_id, fe_list, fe_name, data_path, control_type, outcome_col):
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs_orig = len(data)

    ctrl_cols = CONTROL_COLS_PRE if control_type == 'pre' else CONTROL_COLS_CONTEMP
    x_cols = get_x_cols_spec2(fe_list, ctrl_cols)
    y = data[outcome_col].values.astype(np.float64)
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
        'outcome': outcome_col,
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
        'controls': control_type,
        'clustering': 'HC1_robust',
        'elapsed_sec': time.time() - t0,
        'model': 'spec2_full_sample',
    }

    for k in POST5:
        coef = float(model.params[k])
        se = float(np.sqrt(V[list(en).index(k), list(en).index(k)]))
        tstat = coef / se if se > 0 else np.nan
        pval = 2 * sp_stats.t.sf(abs(tstat), df=dof)
        out[f'{k}_coef'] = coef
        out[f'{k}_se'] = se
        out[f'{k}_pval'] = pval

    se_hft = _combo_se(V, en, ['hft_mm_post', 'hft_it_post'], [1.0, -1.0])
    c_hft = float(model.params['hft_mm_post']) - float(model.params['hft_it_post'])
    t_hft = c_hft / se_hft if se_hft > 0 else np.nan
    p_hft = 2 * sp_stats.t.sf(abs(t_hft), df=dof)
    out['hft_mm_minus_it_coef'] = c_hft
    out['hft_mm_minus_it_se'] = se_hft
    out['hft_mm_minus_it_pval'] = p_hft
    out['hft_mm_minus_it_sig'] = _sig(p_hft)

    return out


def run_spec_spec1(spec_id, fe_list, fe_name, data_path, control_type, outcome_col):
    t0 = time.time()
    data = pd.read_parquet(data_path)
    n_obs_orig = len(data)

    ctrl_cols = CONTROL_COLS_PRE if control_type == 'pre' else CONTROL_COLS_CONTEMP
    x_cols = get_x_cols_spec1(fe_list, ctrl_cols)
    y = data[outcome_col].values.astype(np.float64)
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
    en_list = list(en)
    dof = n_obs - len(x_cols) - n_fe_consumed

    coef_mm = float(model.params['mm_post'])
    coef_arb = float(model.params['arb_post'])
    idx_mm = en_list.index('mm_post')
    idx_arb = en_list.index('arb_post')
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
        'outcome': outcome_col,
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
        'controls': control_type,
        'clustering': 'HC1_robust',
        'elapsed_sec': time.time() - t0,
        'model': 'spec1_hft_only',
    }


def run_data_audit(panel: pd.DataFrame, enhanced: pd.DataFrame) -> None:
    """Write 00_data_audit.txt: coverage, maker_share by channel, correlations."""
    lines = []
    panel['date_dt'] = pd.to_datetime(panel['date'])
    enhanced['date_dt'] = pd.to_datetime(enhanced['date'])
    pre_p = panel[panel['date_dt'] < EVENT_DATE]
    pre_e = enhanced[enhanced['date_dt'] < EVENT_DATE]

    lines.append('=== Row counts ===')
    lines.append(f'account_channel_day_panel: {len(panel):,} rows')
    lines.append(f'account_channel_day_panel_enhanced: {len(enhanced):,} rows')
    lines.append(f'Date range panel: {panel["date_dt"].min()} .. {panel["date_dt"].max()}')

    lines.append('\n=== Pre-period maker_share by channel (account-day means) ===')
    for ch in [CHANNEL_MM, CHANNEL_IT, CHANNEL_CONTROL]:
        sub = pre_e[pre_e['channel'] == ch]['maker_share'].dropna()
        lines.append(
            f'{ch}: n={len(sub):,} mean={sub.mean():.4f} median={sub.median():.4f} '
            f'std={sub.std():.4f}',
        )

    lines.append('\n=== Pre-period: channel median maker_share (for high_maker split) ===')
    med = pre_e.groupby('channel')['maker_share'].median()
    lines.append(med.to_string())

    lines.append('\n=== Correlation (pre, enhanced, all channels): price_impact vs realized_spread ===')
    sub = pre_e[
        ['price_impact_5min_bps_mean', 'realized_spread_5min_bps_mean']
    ].dropna()
    if len(sub) > 10:
        lines.append(f'corr = {sub.corr().iloc[0, 1]:.4f} (n={len(sub):,})')

    lines.append('\n=== Correlation: price_impact vs inventory_crosses_zero ===')
    sub2 = pre_e[['price_impact_5min_bps_mean', 'inventory_crosses_zero']].dropna()
    if len(sub2) > 10:
        lines.append(f'corr = {sub2.corr().iloc[0, 1]:.4f} (n={len(sub2):,})')

    p = OUTPUT_DIR / '00_data_audit.txt'
    p.write_text('\n'.join(lines) + '\n')
    print('Wrote', p)
    for ln in lines:
        print(ln)


def build_frames(
    markout: pd.DataFrame,
    panel: pd.DataFrame,
    enhanced: pd.DataFrame,
    outcome_cfg: dict,
):
    """
    outcome_cfg: {
      'name': str tag for filenames,
      'col': column in merged frame used as reg_outcome,
      'trim_source': column for 1-99 trim (same as col for most),
    }
    """
    markout = markout.copy()
    markout['post'] = (pd.to_datetime(markout['date']) >= EVENT_DATE).astype(int)

    panel = panel.copy()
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

    enhanced = enhanced.copy()
    enhanced['date'] = pd.to_datetime(enhanced['date']).dt.strftime('%Y-%m-%d')
    markout['date'] = pd.to_datetime(markout['date']).dt.strftime('%Y-%m-%d')
    enhanced['inventory_log'] = np.log1p(
        enhanced['inventory_crosses_zero'].clip(lower=0).fillna(0),
    )

    enh_cols = [
        'account', 'date', 'channel',
        'effective_spread_bps_mean',
        'realized_spread_5min_bps_mean',
        'price_impact_5min_bps_mean',
        'inventory_crosses_zero',
        'inventory_log',
        'bbo_presence',
        'maker_share',
    ]
    em = enhanced[enh_cols].drop_duplicates(subset=['account', 'date', 'channel'])
    markout = markout.merge(em, on=['account', 'date', 'channel'], how='inner')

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

    markout['avg_trade_size'] = markout['notional_sum'] / markout['n_trades'].replace(0, np.nan)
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

    src = outcome_cfg['trim_source']
    lb = markout[src].quantile(0.01)
    ub = markout[src].quantile(0.99)
    df = markout[(markout[src] >= lb) & (markout[src] <= ub)].copy()

    df[REG_OUTCOME] = df[outcome_cfg['col']]

    df['account_cat'] = df['account'].astype('category')
    df['symbol_id'] = df['symbol'].astype('category').cat.codes
    df['account_id'] = df['account_cat'].cat.codes
    df['date_id'] = df['date'].astype('category').cat.codes

    base_cols = (
        [REG_OUTCOME, 'is_hft', 'post', 'is_mm', 'is_arb', 'is_mobile']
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


def compute_high_maker_flags(panel: pd.DataFrame, enhanced: pd.DataFrame) -> pd.DataFrame:
    """Account-level high_maker: pre-period mean maker_share >= channel median."""
    panel['date_dt'] = pd.to_datetime(panel['date'])
    enhanced['date_dt'] = pd.to_datetime(enhanced['date'])
    pre_e = enhanced[enhanced['date_dt'] < EVENT_DATE]
    acct_ch_ms = pre_e.groupby(['account', 'channel'])['maker_share'].mean().reset_index()
    med_ch = pre_e.groupby('channel')['maker_share'].median()
    acct_ch_ms['high_maker'] = acct_ch_ms.apply(
        lambda r: int(r['maker_share'] >= med_ch.get(r['channel'], 0.5)),
        axis=1,
    )
    return acct_ch_ms[['account', 'channel', 'high_maker']]


def run_pool(
    runner, tmp_path, fe_specs, offset, control_type, outcome_col,
):
    results = []
    with ProcessPoolExecutor(max_workers=8) as pool:
        futs = {}
        for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
            sid = i + offset
            f = pool.submit(
                runner, sid, fe_list, fe_name, str(tmp_path),
                control_type, outcome_col,
            )
            futs[f] = (sid, fe_name)
        for fut in as_completed(futs):
            try:
                results.append(fut.result())
            except Exception as e:
                print('FAILED', futs[fut], e)
                import traceback
                traceback.print_exc()
    return results


def run_one_suite(
    tag: str,
    df2: pd.DataFrame,
    df1: pd.DataFrame,
    outcome_col: str,
    fe_specs: list,
):
    tmp2 = OUTPUT_DIR / f'_tmp_spec2_{tag}.parquet'
    tmp1 = OUTPUT_DIR / f'_tmp_spec1_{tag}.parquet'
    df2.to_parquet(tmp2, index=False)
    df1.to_parquet(tmp1, index=False)

    all_rows = []
    all_rows.extend(
        run_pool(run_spec_spec2, tmp2, fe_specs, 0, 'pre', outcome_col))
    all_rows.extend(
        run_pool(run_spec_spec2, tmp2, fe_specs, 8, 'contemp', outcome_col))
    all_rows.extend(
        run_pool(run_spec_spec1, tmp1, fe_specs, 0, 'pre', outcome_col))
    all_rows.extend(
        run_pool(run_spec_spec1, tmp1, fe_specs, 8, 'contemp', outcome_col))

    tmp2.unlink(missing_ok=True)
    tmp1.unlink(missing_ok=True)
    return pd.DataFrame(all_rows)


def main():
    print('=' * 80)
    print('Mechanism DDD: price impact | inventory | BBO (Spec 1 + 2, maker splits)')
    print('pyhdfe:', HAS_PYHDFE)
    sys.stdout.flush()
    t0 = time.time()

    try:
        panel = safe_read_csv(PANEL_PATH)
        enhanced = safe_read_csv(ENHANCED_PATH)
        markout = safe_read_csv(MARKOUT_PATH)

        # Verify required columns
        require_columns(panel, ['account', 'channel', 'date', 'n_trades'], 'panel data')
        require_columns(markout, ['account', 'symbol', 'date', 'markout_5min_dollar_mean'],
                         'markout data')

    except Exception as e:
        print('\n  ERROR: Failed to load data:', e)
        print('\n  Please ensure data files exist:')
        print('    -', PANEL_PATH)
        print('    -', ENHANCED_PATH)
        print('    -', MARKOUT_PATH)
        print('\n  You may need to:')
        print('    1. Run the TAQ pipeline first (make data)')
        print('    2. Set BMX_INTERMEDIATE_DIR / BMX_OUTPUT_DIR environment variables')
        sys.exit(1)

    run_data_audit(panel, enhanced)

    hm_map = compute_high_maker_flags(panel, enhanced)
    markout_h = markout.merge(hm_map, on=['account', 'channel'], how='left')
    markout_h['high_maker'] = markout_h['high_maker'].fillna(0).astype(int)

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

    outcomes = [
        {
            'name': 'realized_spread_bps',
            'col': 'realized_spread_5min_bps_mean',
            'trim_source': 'realized_spread_5min_bps_mean',
        },
        {
            'name': 'effective_spread_bps',
            'col': 'effective_spread_bps_mean',
            'trim_source': 'effective_spread_bps_mean',
        },
        {
            'name': 'price_impact_bps',
            'col': 'price_impact_5min_bps_mean',
            'trim_source': 'price_impact_5min_bps_mean',
        },
        {
            'name': 'inventory_log',
            'col': 'inventory_log',
            'trim_source': 'inventory_log',
        },
        {
            'name': 'bbo_presence',
            'col': 'bbo_presence',
            'trim_source': 'bbo_presence',
        },
    ]

    summary_md = [
        '# Mechanism vs markout (Spec 1 DDD, pre controls, Account+Date FE spec)',
        '',
        '| Outcome | Sample | DDD coef | p-val |',
        '|---|---|---:|---:|',
    ]

    for oc in outcomes:
        name = oc['name']
        print('\n' + '=' * 80)
        print('OUTCOME:', name)
        markout_use = markout.copy()

        for sample_tag, filt in [
            ('full', None),
            ('high_maker', 'high'),
            ('low_maker', 'low'),
        ]:
            if filt is None:
                df2, df1 = build_frames(markout_use, panel.copy(), enhanced.copy(), oc)
                tag = f'{name}_{sample_tag}'
            else:
                mk = markout_h.copy()
                if filt == 'high':
                    mk = mk[mk['high_maker'] == 1]
                else:
                    mk = mk[mk['high_maker'] == 0]
                df2, df1 = build_frames(mk, panel.copy(), enhanced.copy(), oc)
                tag = f'{name}_{sample_tag}'

            print(f'  {tag}: spec2 N={len(df2):,} spec1 N={len(df1):,}')
            if len(df2) < 500:
                print('  SKIP (too few obs)')
                continue

            rdf = run_one_suite(tag, df2, df1, REG_OUTCOME, fe_specs)
            rdf['sample'] = sample_tag
            rdf['outcome_name'] = name
            out_csv = OUTPUT_DIR / f'results_{tag}.csv'
            rdf.to_csv(out_csv, index=False)
            print('  Saved', out_csv)

            # Spec 7 Account+Date pre spec1 DDD for summary
            sub = rdf[
                (rdf['model'] == 'spec1_hft_only')
                & (rdf['controls'] == 'pre')
                & (rdf['spec_name'] == 'Account + Date FE')
            ]
            if len(sub) == 1:
                row = sub.iloc[0]
                summary_md.append(
                    f'| {name} | {sample_tag} | {row["ddd_coef"]:.4f} | {row["ddd_pval"]:.4g} |',
                )

    summ_path = OUTPUT_DIR / 'verification_vs_markout.md'
    summ_path.write_text('\n'.join(summary_md) + '\n')
    print('\nWrote', summ_path)
    print('Total time: %.1fs' % (time.time() - t0))


if __name__ == '__main__':
    main()
