"""
Data Verification Module for BitMEX AWS Migration Replication Package

Provides validation functions for:
- Event date presence in data
- Balanced panel verification
- Data quality checks
- File existence validation
"""

import pandas as pd
import numpy as np
from pathlib import Path
from datetime import datetime
import sys

# Import configuration
sys.path.insert(0, str(Path(__file__).parent))
from replication_config import (
    MIGRATION_DATE, PRE_START_DATE, PRE_END_DATE,
    POST_START_DATE, POST_END_DATE, PACKAGE_ROOT
)


class DataVerificationError(Exception):
    """Custom exception for data verification failures."""
    pass


def check_file_exists(filepath, description=""):
    """Check if a file exists, raise error if not."""
    path = Path(filepath)
    if not path.exists():
        raise DataVerificationError(
            f"Required file not found: {description}\n"
            f"Expected path: {path}"
        )
    return path


def check_directory_exists(dirpath, description=""):
    """Check if a directory exists, raise error if not."""
    path = Path(dirpath)
    if not path.exists():
        raise DataVerificationError(
            f"Required directory not found: {description}\n"
            f"Expected path: {path}"
        )
    return path


def verify_event_date_in_data(df, date_column='date'):
    """
    Verify that the migration event date is present in the data.

    Args:
        df: DataFrame with date column
        date_column: Name of date column

    Returns:
        bool: True if event date is in data

    Raises:
        DataVerificationError: If event date not found
    """
    if date_column not in df.columns:
        raise DataVerificationError(
            f"Date column '{date_column}' not found in data"
        )

    df[date_column] = pd.to_datetime(df[date_column])
    dates = df[date_column].dt.date.unique()

    event_date = pd.Timestamp(MIGRATION_DATE).date()
    pre_start = pd.Timestamp(PRE_START_DATE).date()
    post_end = pd.Timestamp(POST_END_DATE).date()

    issues = []

    # Check if event date is in the data
    if event_date not in dates:
        issues.append(f"Event date {MIGRATION_DATE} not found in data")

    # Check pre-period coverage
    pre_dates = [d for d in dates if pre_start <= d <= pd.Timestamp(PRE_END_DATE).date()]
    if len(pre_dates) == 0:
        issues.append(f"No pre-period data found ({PRE_START_DATE} to {PRE_END_DATE})")

    # Check post-period coverage
    post_dates = [d for d in dates if pd.Timestamp(POST_START_DATE).date() <= d <= post_end]
    if len(post_dates) == 0:
        issues.append(f"No post-period data found ({POST_START_DATE} to {POST_END_DATE})")

    if issues:
        raise DataVerificationError(
            "Event date verification failed:\n" + "\n".join(f"  - {i}" for i in issues)
        )

    return True


def verify_balanced_panel(df, group_cols=['symbol'], date_column='date',
                          expected_days=None):
    """
    Verify that all groups have the same number of days (balanced panel).

    Args:
        df: DataFrame with group and date columns
        group_cols: Columns that define groups (e.g., ['symbol'])
        date_column: Name of date column
        expected_days: Expected number of days per group

    Returns:
        dict: Statistics about panel balance

    Raises:
        DataVerificationError: If panel is not balanced
    """
    df[date_column] = pd.to_datetime(df[date_column])

    # Count days per group
    group_counts = df.groupby(group_cols)[date_column].nunique()

    if expected_days is not None:
        missing = group_counts[group_counts < expected_days]
        if len(missing) > 0:
            raise DataVerificationError(
                f"Unbalanced panel: {len(missing)} groups have < {expected_days} days\n"
                f"Examples:\n{missing.head(5).to_string()}"
            )

    # Check variance in counts
    if group_counts.nunique() > 1:
        raise DataVerificationError(
            f"Unbalanced panel: Groups have different day counts\n"
            f"Min: {group_counts.min()}, Max: {group_counts.max()}\n"
            f"Unique counts: {group_counts.unique().tolist()}"
        )

    return {
        'n_groups': len(group_counts),
        'days_per_group': group_counts.iloc[0],
        'total_observations': len(df),
        'balanced': True
    }


def verify_data_quality(df, required_columns=None, numeric_columns=None):
    """
    Verify basic data quality: no missing required columns, numeric ranges.

    Args:
        df: DataFrame to check
        required_columns: List of required column names
        numeric_columns: Dict of {column: (min_val, max_val)} for range checks

    Returns:
        dict: Quality statistics

    Raises:
        DataVerificationError: If quality checks fail
    """
    issues = []

    # Check required columns
    if required_columns:
        missing = [col for col in required_columns if col not in df.columns]
        if missing:
            issues.append(f"Missing required columns: {missing}")

    # Check numeric ranges
    if numeric_columns:
        for col, (min_val, max_val) in numeric_columns.items():
            if col not in df.columns:
                continue
            if df[col].min() < min_val or df[col].max() > max_val:
                issues.append(
                    f"Column '{col}' out of range: "
                    f"min={df[col].min():.2f}, max={df[col].max():.2f}, "
                    f"expected=[{min_val}, {max_val}]"
                )

    # Check for excessive missing values
    missing_pct = df.isnull().sum() / len(df) * 100
    high_missing = missing_pct[missing_pct > 50]
    if len(high_missing) > 0:
        issues.append(
            f"Columns with >50% missing values:\n"
            f"{high_missing.to_string()}"
        )

    if issues:
        raise DataVerificationError(
            "Data quality verification failed:\n" + "\n".join(f"  - {i}" for i in issues)
        )

    return {
        'n_rows': len(df),
        'n_columns': len(df.columns),
        'missing_pct': missing_pct.mean(),
        'complete_cases': df.dropna().shape[0]
    }


def verify_panel_data(filepath, group_cols=['symbol', 'account', 'date']):
    """
    Comprehensive verification for panel data files.

    Args:
        filepath: Path to panel CSV file
        group_cols: Columns that define panel structure

    Returns:
        dict: Verification results
    """
    path = check_file_exists(filepath, "Panel data file")

    df = pd.read_csv(path)

    results = {
        'filepath': str(path),
        'n_rows': len(df),
        'n_columns': len(df.columns),
        'columns': df.columns.tolist(),
        'checks': []
    }

    # Check event date
    try:
        verify_event_date_in_data(df)
        results['checks'].append(('Event date present', 'PASS'))
    except DataVerificationError as e:
        results['checks'].append(('Event date present', f'FAIL: {e}'))

    # Check for required columns
    required = ['symbol', 'date', 'account']
    missing = [col for col in required if col not in df.columns]
    if missing:
        results['checks'].append((f'Required columns {required}', f'FAIL: Missing {missing}'))
    else:
        results['checks'].append((f'Required columns {required}', 'PASS'))

    # Check date range
    df['date'] = pd.to_datetime(df['date'])
    date_range = f"{df['date'].min().date()} to {df['date'].max().date()}"
    results['date_range'] = date_range

    # Check for migration date
    event_date = pd.Timestamp(MIGRATION_DATE)
    has_pre = (df['date'] < event_date).any()
    has_post = (df['date'] >= event_date).any()
    results['checks'].append(('Has pre-period data', 'PASS' if has_pre else 'FAIL'))
    results['checks'].append(('Has post-period data', 'PASS' if has_post else 'FAIL'))

    return results


def verify_taq_output(taq_dir):
    """
    Verify TAQ pipeline output completeness.

    Args:
        taq_dir: Path to TAQ output directory

    Returns:
        dict: Verification results
    """
    path = check_directory_exists(taq_dir, "TAQ output directory")

    # Find all TAQ files
    taq_files = list(Path(path).glob('taq_*.csv.gz'))

    # Extract dates and symbols from filenames
    dates_symbols = set()
    for f in taq_files:
        parts = f.stem.split('_')
        if len(parts) >= 3:
            symbol = parts[1]
            date = parts[2]
            dates_symbols.add((symbol, date))

    # Get unique dates and symbols
    dates = sorted(set(d for _, d in dates_symbols))
    symbols = sorted(set(s for s, _ in dates_symbols))

    return {
        'n_files': len(taq_files),
        'n_symbols': len(symbols),
        'n_dates': len(dates),
        'symbols': symbols,
        'date_range': f"{dates[0]} to {dates[-1]}" if dates else "No files",
        'expected_symbols': 26,  # Balanced panel
        'expected_dates': 74,  # July 15 - Sep 26, 2025
    }


def print_verification_report(results):
    """Print a formatted verification report."""
    print("\n" + "=" * 70)
    print("DATA VERIFICATION REPORT")
    print("=" * 70)

    if isinstance(results, dict):
        if 'filepath' in results:
            print(f"\nFile: {results['filepath']}")
            print(f"Rows: {results['n_rows']:,}")
            print(f"Columns: {results['n_columns']}")

        if 'date_range' in results:
            print(f"Date Range: {results['date_range']}")

        if 'checks' in results:
            print("\nChecks:")
            for check_name, status in results['checks']:
                symbol = "✓" if status == "PASS" else "✗"
                print(f"  {symbol} {check_name}: {status}")

    print("=" * 70)


if __name__ == '__main__':
    # Run verification tests
    print("BitMEX Replication Package - Data Verification")
    print(f"Event Date: {MIGRATION_DATE}")
    print(f"Package Root: {PACKAGE_ROOT}")

    # Test: Verify perpetual swaps list exists
    try:
        swaps_file = PACKAGE_ROOT / '2_intermediate_data' / 'perpetual_swaps_list.txt'
        check_file_exists(swaps_file, "Perpetual swaps list")
        print(f"\n✓ Perpetual swaps list found")

        with open(swaps_file, 'r') as f:
            swaps = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        print(f"  Symbols: {len(swaps)}")
    except DataVerificationError as e:
        print(f"\n✗ Perpetual swaps list: {e}")

    # Test: Verify contract specs exist
    try:
        specs_file = PACKAGE_ROOT / '2_intermediate_data' / 'perpetual_swaps_specs.csv'
        check_file_exists(specs_file, "Contract specifications")
        print(f"\n✓ Contract specifications found")
    except DataVerificationError as e:
        print(f"\n✗ Contract specifications: {e}")

    print("\n" + "=" * 70)
    print("Verification complete!")
