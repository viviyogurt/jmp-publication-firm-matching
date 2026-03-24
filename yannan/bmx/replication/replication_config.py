"""
Central configuration for BitMEX AWS migration replication package.
All paths are relative to the replication package root directory.
"""

from pathlib import Path
import os

# Package version
VERSION = "2.0.0"  # Critical fixes: migration date, realized spread window, paths

# Determine package root (this file's parent directory)
PACKAGE_ROOT = Path(__file__).parent.resolve()

# Allow environment variable overrides
DATA_ROOT = Path(os.environ.get('BMX_DATA_DIR', PACKAGE_ROOT / '0_raw_data'))
INTERMEDIATE_ROOT = Path(os.environ.get('BMX_INTERMEDIATE_DIR', PACKAGE_ROOT / '2_intermediate_data'))
OUTPUT_ROOT = Path(os.environ.get('BMX_OUTPUT_DIR', PACKAGE_ROOT / 'output'))

# Event definition - CRITICAL: Use August 23, not August 25
MIGRATION_DATE = '2025-08-23'
PRE_START_DATE = '2025-07-15'
PRE_END_DATE = '2025-08-22'
POST_START_DATE = '2025-08-24'
POST_END_DATE = '2025-09-26'

# HFT classification - CRITICAL: Top 25% by pre-period trade frequency
HFT_QUANTILE = 0.75
HFT_MIN_TRADES_PER_DAY = 27  # Q75 from empirical analysis

# TAQ parameters
REALIZED_SPREAD_WINDOW_SECONDS = 300  # 5 minutes (not 10 seconds!)
QUOTE_TOLERANCE_SECONDS = 5

# Clustering parameters
# Two-way clustering (account × date) is more conservative than HC1
# and accounts for serial correlation within accounts and cross-sectional correlation
USE_TWOWAY_CLUSTERING = os.environ.get('BMX_USE_TWOWAY_CLUSTERING', 'true').lower() == 'true'


# Path helpers
def get_data_path(*parts):
    """Get path under data root."""
    return DATA_ROOT.joinpath(*parts)


def get_intermediate_path(*parts):
    """Get path under intermediate data root."""
    return INTERMEDIATE_ROOT.joinpath(*parts)


def get_output_path(*parts):
    """Get path under output root."""
    return OUTPUT_ROOT.joinpath(*parts)


def legacy_to_config_path(legacy_path: str) -> Path:
    """
    Convert legacy hardcoded path to relative path.

    Examples:
        /home/kurtluo/yannan/bmx/data/executions_extracted
            -> 0_raw_data/executions_extracted
        /home/kurtluo/yannan/bmx/output/taq_all_contracts
            -> output/taq_all_contracts
        /home/kurtluo/yannan/bmx/data/merged_taq_channel
            -> 2_intermediate_data/merged_taq_channel
    """
    # Remove common prefix
    for prefix in ['/home/kurtluo/yannan/bmx/', '/data/kurtluo/yannan/bmx/']:
        if legacy_path.startswith(prefix):
            relative = legacy_path[len(prefix):]
            # Map to new structure
            if relative.startswith('data/executions_extracted'):
                return DATA_ROOT / 'executions_extracted'
            elif relative.startswith('data/quotes'):
                return DATA_ROOT / 'quotes'
            elif relative.startswith('data/merged_taq_channel'):
                return INTERMEDIATE_ROOT / 'merged_taq_channel'
            elif relative.startswith('output/'):
                return OUTPUT_ROOT / relative[7:]
            return PACKAGE_ROOT / relative
    # If no pattern matched, return as-is relative to package root
    return PACKAGE_ROOT / legacy_path


def ensure_dir(path: Path) -> Path:
    """Create directory if it doesn't exist."""
    path.mkdir(parents=True, exist_ok=True)
    return path


def get_perpetual_swaps_path():
    """Get path to perpetual swaps list file."""
    return INTERMEDIATE_ROOT / 'perpetual_swaps_list.txt'


def get_contract_specs_path():
    """Get path to contract specifications CSV file."""
    return INTERMEDIATE_ROOT / 'perpetual_swaps_specs.csv'


def load_contract_specs():
    """
    Load contract specifications from CSV file.

    Returns:
        DataFrame with columns: symbol, type, quote_currency, underlying,
                               multiplier, u2p, tick_size, notional_formula
    """
    import pandas as pd

    specs_path = get_contract_specs_path()
    if not specs_path.exists():
        raise FileNotFoundError(
            f"Contract specifications file not found: {specs_path}\n"
            f"Please ensure the replication package is complete."
        )

    df = pd.read_csv(specs_path, comment='#')
    return df


def safe_read_csv(filepath, **kwargs):
    """
    Safely read CSV with error handling and helpful messages.

    Args:
        filepath: Path to CSV file
        **kwargs: Additional arguments for pd.read_csv

    Returns:
        DataFrame

    Raises:
        FileNotFoundError: With helpful message if file not found
        ValueError: With data quality information if file is corrupted
    """
    path = Path(filepath)
    if not path.exists():
        raise FileNotFoundError(
            f"Required data file not found: {path}\n"
            f"Please check your data directory configuration.\n"
            f"You can set BMX_DATA_DIR, BMX_INTERMEDIATE_DIR, or BMX_OUTPUT_DIR "
            f"environment variables to override default paths."
        )

    try:
        df = pd.read_csv(path, **kwargs)
        if df.empty:
            raise ValueError(f"File is empty: {path}")
        return df
    except pd.errors.EmptyDataError:
        raise ValueError(f"File contains no data: {path}")
    except Exception as e:
        raise ValueError(f"Error reading {path}: {e}")


def require_columns(df, columns, df_name="data"):
    """
    Verify that required columns exist in DataFrame.

    Args:
        df: DataFrame to check
        columns: List of required column names
        df_name: Name of dataframe for error message

    Raises:
        ValueError: If any required columns are missing
    """
    missing = [col for col in columns if col not in df.columns]
    if missing:
        raise ValueError(
            f"{df_name} is missing required columns: {missing}\n"
            f"Available columns: {df.columns.tolist()}"
        )


def classify_hft(df, pre_period_end='2025-08-22'):
    """
    Classify accounts as HFT (1) or LFT (0) based on pre-period trade frequency.

    HFT = Top 25% by average daily trades in pre-period.
    Matches the definition used in the analysis scripts.

    Args:
        df: DataFrame with account, date, n_trades columns
        pre_period_end: Last date of pre-period (default: Aug 22, 2025)

    Returns:
        Series with is_hft (1 for HFT, 0 for LFT)
    """
    import pandas as pd

    df['date'] = pd.to_datetime(df['date'])
    pre_mask = df['date'] <= pd.Timestamp(pre_period_end)

    # Calculate pre-period average daily trades per account
    pre_trades = df[pre_mask].groupby('account')['n_trades'].mean()

    # HFT threshold: 75th percentile
    hft_threshold = pre_trades.quantile(HFT_QUANTILE)

    # Create classification
    is_hft = (df['account'].map(pre_trades) >= hft_threshold).astype(int)

    return is_hft


def compute_twoway_clustered_se(model, group1, group2):
    """
    Compute two-way clustered standard errors (Cameron, Gelbach & Miller 2011).

    V_twoway = V1 + V2 - V12

    where:
    - V1 = clustered on group1 (account)
    - V2 = clustered on group2 (date)
    - V12 = clustered on interaction (account × date)

    Args:
        model: Fitted statsmodels OLS model
        group1: Array of group1 identifiers (account)
        group2: Array of group2 identifiers (date)

    Returns:
        Array of clustered standard errors
    """
    import pandas as pd
    import numpy as np
    from statsmodels.stats.sandwich_covariance import cov_cluster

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
    interaction_groups = pd.factorize(
        pd.Series(group1).astype(str) + '_' + pd.Series(group2).astype(str)
    )[0]
    V12 = cov_cluster(model, interaction_groups)

    # Two-way clustered covariance (Cameron, Gelbach & Miller 2011)
    V_twoway = V1 + V2 - V12

    return np.sqrt(np.diag(V_twoway))


# Validation function
def validate_config():
    """Validate configuration and print diagnostic info."""
    print(f"Replication Package v{VERSION}")
    print(f"Package Root: {PACKAGE_ROOT}")
    print(f"Data Root: {DATA_ROOT}")
    print(f"Intermediate Root: {INTERMEDIATE_ROOT}")
    print(f"Output Root: {OUTPUT_ROOT}")
    print(f"Migration Date: {MIGRATION_DATE}")
    print(f"Pre Period: {PRE_START_DATE} to {PRE_END_DATE}")
    print(f"Post Period: {POST_START_DATE} to {POST_END_DATE}")
    print(f"HFT Threshold: Q{int(HFT_QUANTILE * 100)} (>= {HFT_MIN_TRADES_PER_DAY} trades/day)")
    print(f"Realized Spread Window: {REALIZED_SPREAD_WINDOW_SECONDS}s (5 minutes)")
    print(f"Default Clustering: {'Two-way (account × date)' if USE_TWOWAY_CLUSTERING else 'HC1 robust'}")

    # Check if directories exist
    for name, path in [('Data', DATA_ROOT), ('Intermediate', INTERMEDIATE_ROOT), ('Output', OUTPUT_ROOT)]:
        if path.exists():
            print(f"  {name} directory exists: {path}")
        else:
            print(f"  WARNING: {name} directory does not exist: {path}")

    # Check if perpetual swaps files exist
    swaps_path = get_perpetual_swaps_path()
    specs_path = get_contract_specs_path()

    print("\nPerpetual Swaps Configuration:")
    if swaps_path.exists():
        with open(swaps_path, 'r') as f:
            swaps = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        print(f"  ✓ Perpetual swaps list: {len(swaps)} symbols")
    else:
        print(f"  ✗ Perpetual swaps list not found: {swaps_path}")

    if specs_path.exists():
        import pandas as pd
        specs = pd.read_csv(specs_path, comment='#')
        print(f"  ✓ Contract specifications: {len(specs)} symbols")
        print(f"    Types: {specs['type'].value_counts().to_dict()}")
    else:
        print(f"  ✗ Contract specifications not found: {specs_path}")


if __name__ == '__main__':
    validate_config()
