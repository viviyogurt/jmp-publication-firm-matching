#!/usr/bin/env python3
"""
Structural role DDD (transaction-level aggregation)
===================================================

Defines activity cells by economic role, not only by channel:
  - mm:  api_official & is_maker
  - it:  api_thirdparty & ~is_maker
  - mob: mobile (all trades; mixed role)

Aggregates merged TAQ to account x symbol x date x struct with volume-weighted
price_impact_5min_bps, then runs the same Spec 1 / Spec 2 as script 11
(pre-period controls, 8 FE grids) on price impact.

Use --max-files N for a quick smoke test.
"""

from __future__ import annotations

import argparse
import sys
import time
import warnings
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import pandas as pd

warnings.filterwarnings('ignore')

# Import regression helpers from 11
_SCRIPTS = Path(__file__).resolve().parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

import importlib.util

_spec = importlib.util.spec_from_file_location(
    'mech11', _SCRIPTS / '11_mechanism_ddd_as_inventory.py',
)
_m11 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_m11)


def run_one_suite_sequential(tag, df2, df1, outcome_col, fe_specs):
    """Sequential regressions (avoids multiprocessing pickle of dynamic imports)."""
    tmp2 = OUTPUT_DIR / f'_tmp_spec2_{tag}.parquet'
    tmp1 = OUTPUT_DIR / f'_tmp_spec1_{tag}.parquet'
    df2.to_parquet(tmp2, index=False)
    df1.to_parquet(tmp1, index=False)

    all_rows = []
    for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
        all_rows.append(
            _m11.run_spec_spec2(i, fe_list, fe_name, str(tmp2), 'pre', outcome_col))
    for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
        all_rows.append(
            _m11.run_spec_spec2(i + 8, fe_list, fe_name, str(tmp2), 'contemp', outcome_col))
    for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
        all_rows.append(
            _m11.run_spec_spec1(i, fe_list, fe_name, str(tmp1), 'pre', outcome_col))
    for i, (fe_list, fe_name) in enumerate(fe_specs, 1):
        all_rows.append(
            _m11.run_spec_spec1(i + 8, fe_list, fe_name, str(tmp1), 'contemp', outcome_col))

    tmp2.unlink(missing_ok=True)
    tmp1.unlink(missing_ok=True)
    return pd.DataFrame(all_rows)

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent.parent))
from replication_config import (
    get_intermediate_path, get_output_path,
    MIGRATION_DATE, safe_read_csv, require_columns
)

PANEL_PATH = get_intermediate_path(
    'merged_taq_channel',
    'account_channel_day_panel.csv'
)
MERGED_GLOB = str(get_intermediate_path('merged_taq_channel', 'merged_*.csv.gz'))
OUTPUT_DIR = get_output_path('hft_lft_did', '11b_mechanism_structural_role')
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

EVENT_DATE = pd.Timestamp(MIGRATION_DATE)
USECOLS = [
    'account', 'symbol', 'channel', 'date', 'is_maker',
    'lastqty', 'lastpx', 'price_impact_5min_bps',
]

CHANNEL_MM = 'api_official'
CHANNEL_IT = 'api_thirdparty'
CHANNEL_MOB = 'mobile'


def assign_struct(row) -> str | float:
    ch = row['channel']
    im = bool(row['is_maker']) if not pd.isna(row['is_maker']) else False
    if ch == CHANNEL_MOB:
        return 'mob'
    if ch == CHANNEL_MM and im:
        return 'mm'
    if ch == CHANNEL_IT and (not im):
        return 'it'
    return np.nan


def process_one_gz(path: Path) -> pd.DataFrame | None:
    try:
        df = pd.read_csv(path, usecols=lambda c: c in USECOLS)
    except Exception:
        df = pd.read_csv(path)
        df = df[[c for c in USECOLS if c in df.columns]]
    if len(df) == 0:
        return None
    df['struct'] = df.apply(assign_struct, axis=1)
    df = df[df['struct'].notna()].copy()
    if len(df) == 0:
        return None
    df['notional'] = df['lastqty'].astype(float) * df['lastpx'].astype(float)
    df['notional'] = df['notional'].clip(lower=0)

    rows = []
    for key, g in df.groupby(['account', 'symbol', 'date', 'struct'], sort=False):
        w = g['notional'].to_numpy(dtype=float)
        v = g['price_impact_5min_bps'].to_numpy(dtype=float)
        s = w.sum()
        if s <= 0 or not np.isfinite(s):
            continue
        rows.append({
            'account': key[0],
            'symbol': key[1],
            'date': key[2],
            'struct': key[3],
            'price_impact_5min_bps_mean': float(np.average(v, weights=w)),
            'notional_sum': float(s),
            'n_trades': len(g),
        })
    if not rows:
        return None
    return pd.DataFrame(rows)


def build_structural_frames(agg: pd.DataFrame, panel: pd.DataFrame):
    """Same FE/columns as 11 but rows are struct-based pseudo-channel."""
    df = agg.copy()
    df['post'] = (pd.to_datetime(df['date']) >= EVENT_DATE).astype(int)

    panel = panel.copy()
    panel['date_dt'] = pd.to_datetime(panel['date'])
    pre = panel[panel['date_dt'] < EVENT_DATE]
    acct_freq = pre.groupby('account')['n_trades'].mean().reset_index()
    acct_freq.columns = ['account', 'freq']
    panel = panel.merge(acct_freq, on='account', how='left')
    q75 = panel['freq'].quantile(0.75)
    panel['is_hft'] = (panel['freq'] >= q75).astype(int)

    df = df.merge(panel[['account', 'is_hft']].drop_duplicates(), on='account', how='left')
    df['is_hft'] = df['is_hft'].fillna(0).astype(int)

    df['is_mm'] = (df['struct'] == 'mm').astype(int)
    df['is_arb'] = (df['struct'] == 'it').astype(int)
    df['is_mobile'] = (df['struct'] == 'mob').astype(int)

    ih = df['is_hft'].astype(int)
    imm = df['is_mm'].astype(int)
    iar = df['is_arb'].astype(int)
    imob = df['is_mobile'].astype(int)
    po = df['post'].astype(int)

    df['lft_mm'] = (1 - ih) * imm
    df['lft_it'] = (1 - ih) * iar
    df['hft_mob'] = ih * imob
    df['hft_mm'] = ih * imm
    df['hft_it'] = ih * iar

    df['lft_mm_post'] = df['lft_mm'] * po
    df['lft_it_post'] = df['lft_it'] * po
    df['hft_mob_post'] = df['hft_mob'] * po
    df['hft_mm_post'] = df['hft_mm'] * po
    df['hft_it_post'] = df['hft_it'] * po
    df['mm_post'] = imm * po
    df['arb_post'] = iar * po

    df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
    panel['date'] = pd.to_datetime(panel['date']).dt.strftime('%Y-%m-%d')

    panel_agg = panel.groupby(['account', 'date']).agg({
        'quoted_spread_bps_mean': 'mean',
        'effective_spread_bps_mean': 'mean',
        'daily_volume': 'sum',
    }).reset_index()
    panel_agg.columns = ['account', 'date', 'qs', 'es', 'dv']
    df = df.merge(panel_agg, on=['account', 'date'], how='left')

    df['avg_trade_size'] = df['notional_sum'] / df['n_trades'].replace(0, np.nan)
    df['volatility_proxy'] = df['es']
    df['quoted_spread_bps_mean'] = df['qs']
    df['daily_volume'] = df['dv']
    df['daily_volume_log'] = np.log1p(df['daily_volume'].abs())
    df['avg_trade_size_log'] = np.log1p(df['avg_trade_size'].abs())
    df['quoted_spread_bps_mean_log'] = np.log1p(df['quoted_spread_bps_mean'].abs())

    pre_panel = panel[panel['date_dt'] < EVENT_DATE]
    pre_controls = pre_panel.groupby('account').agg({
        'daily_volume': 'mean',
        'effective_spread_bps_mean': 'mean',
        'quoted_spread_bps_mean': 'mean',
    }).reset_index()
    pre_controls.columns = ['account', 'dv_pre', 'es_pre', 'qs_pre']

    df = df.merge(pre_controls, on='account', how='left')
    df['daily_volume_log_pre'] = np.log1p(df['dv_pre'].abs())
    df['avg_trade_size_log_pre'] = np.log1p(df['avg_trade_size'].abs())
    df['quoted_spread_bps_mean_log_pre'] = np.log1p(df['qs_pre'].abs())
    df['volatility_proxy_pre'] = df['es_pre']

    for col in _m11.CONTROL_COLS_CONTEMP + _m11.CONTROL_COLS_PRE:
        df[col] = df[col].fillna(df[col].median())

    src = 'price_impact_5min_bps_mean'
    lb = df[src].quantile(0.01)
    ub = df[src].quantile(0.99)
    df = df[(df[src] >= lb) & (df[src] <= ub)].copy()
    df[_m11.REG_OUTCOME] = df[src]

    df['account_cat'] = df['account'].astype('category')
    df['symbol_id'] = df['symbol'].astype('category').cat.codes
    df['account_id'] = df['account_cat'].cat.codes
    df['date_id'] = df['date'].astype('category').cat.codes

    base_cols = (
        [_m11.REG_OUTCOME, 'is_hft', 'post', 'is_mm', 'is_arb', 'is_mobile']
        + _m11.POST5 + _m11.CELL5
        + ['mm_post', 'arb_post']
        + ['symbol_id', 'account_id', 'date_id', 'account_cat']
    )
    df = df.dropna(subset=[c for c in base_cols if c in df.columns])[
        base_cols + _m11.CONTROL_COLS_PRE + _m11.CONTROL_COLS_CONTEMP
    ]
    df = df.reset_index(drop=True)

    df2 = df
    df1 = df[df['is_hft'] == 1].reset_index(drop=True)
    return df2, df1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--max-files', type=int, default=None, help='Limit merged files (smoke test)')
    args = ap.parse_args()

    files = sorted(get_intermediate_path('merged_taq_channel').glob('merged_*.csv.gz'))
    if args.max_files:
        files = files[: args.max_files]

    print('Files:', len(files))
    t0 = time.time()
    parts = []
    with ProcessPoolExecutor(max_workers=min(8, len(files) or 1)) as ex:
        futs = {ex.submit(process_one_gz, p): p for p in files}
        for fut in as_completed(futs):
            r = fut.result()
            if r is not None and len(r) > 0:
                parts.append(r)

    if not parts:
        print('No data aggregated')
        return

    agg = pd.concat(parts, ignore_index=True)
    agg_path = OUTPUT_DIR / 'structural_agg_account_symbol_date.parquet'
    agg.to_parquet(agg_path, index=False)
    print('Saved', agg_path, 'rows:', len(agg), 'time:', time.time() - t0)

    try:
        panel = safe_read_csv(PANEL_PATH)
        require_columns(panel, ['account', 'date', 'n_trades', 'channel'], 'panel data')
    except Exception as e:
        print('\n  ERROR: Failed to load panel data:', e)
        print('\n  Please ensure data file exists:')
        print('    -', PANEL_PATH)
        print('\n  You may need to:')
        print('    1. Run the TAQ pipeline first')
        print('    2. Set BMX_INTERMEDIATE_DIR environment variable')
        sys.exit(1)

    df2, df1 = build_structural_frames(agg, panel)
    print('Spec2 N=', len(df2), 'Spec1 N=', len(df1))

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

    rdf = run_one_suite_sequential(
        'structural_role_pi',
        df2,
        df1,
        _m11.REG_OUTCOME,
        fe_specs,
    )
    rdf['mechanism'] = 'structural_role_tx'
    out_csv = OUTPUT_DIR / 'results_price_impact_structural_role_full.csv'
    rdf.to_csv(out_csv, index=False)
    print('Saved', out_csv)

    sub = rdf[
        (rdf['model'] == 'spec1_hft_only')
        & (rdf['controls'] == 'pre')
        & (rdf['spec_name'] == 'Account + Date FE')
    ]
    if len(sub) == 1:
        row = sub.iloc[0]
        print(
            'Spec1 DDD (structural roles, Account+Date FE, pre):',
            row['ddd_coef'], 'p=', row['ddd_pval'],
        )
    sub2 = rdf[
        (rdf['model'] == 'spec2_full_sample')
        & (rdf['controls'] == 'pre')
        & (rdf['spec_name'] == 'Account + Date FE')
    ]
    if len(sub2) == 1:
        r2 = sub2.iloc[0]
        print('Spec2 HFT_MM - HFT_IT:', r2['hft_mm_minus_it_coef'], 'p=', r2['hft_mm_minus_it_pval'])


if __name__ == '__main__':
    main()
