#!/usr/bin/env python3
"""
Generate Missing Data Files for Replication Package

This script checks for missing intermediate data files and provides
instructions for generating them from the raw data.

Missing files that can be generated:
- output/taq_all_contracts/ - Run TAQ pipeline (requires raw execution/quote data)
- output/markouts_all_contracts/markouts_all_contracts_combined.csv - Run markout calculation
- output/paper/fig/bbo_depth_time_volume_weighted.csv - Run BBO depth calculation
"""

import sys
from pathlib import Path

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent))
from replication_config import (
    PACKAGE_ROOT, get_output_path, get_intermediate_path,
    DATA_ROOT, OUTPUT_ROOT, validate_config
)


def check_file_exists(filepath, description=""):
    """Check if file exists and print status."""
    path = Path(filepath)
    exists = path.exists()
    status = "✓" if exists else "✗"
    size = f"({path.stat().st_size / 1024 / 1024:.1f} MB)" if exists else "(missing)"
    print(f"  {status} {description}: {path.name} {size}")
    return exists


def check_all_files():
    """Check all required data files."""
    print("=" * 80)
    print("BITMEX REPLICATION PACKAGE - DATA FILE CHECK")
    print("=" * 80)
    print(f"\nPackage Root: {PACKAGE_ROOT}")
    print(f"Data Root: {DATA_ROOT}")
    print(f"Output Root: {OUTPUT_ROOT}")
    print()

    # Create output directories if they don't exist
    OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    get_output_path('taq_all_contracts').mkdir(parents=True, exist_ok=True)
    get_output_path('markouts_all_contracts').mkdir(parents=True, exist_ok=True)
    get_output_path('hft_lft_did').mkdir(parents=True, exist_ok=True)
    get_output_path('paper', 'fig').mkdir(parents=True, exist_ok=True)

    # Check intermediate files (included in full package)
    print("INTERMEDIATE DATA FILES (included in full package):")
    intermediate_files = [
        (get_intermediate_path('merged_taq_channel', 'account_channel_day_panel.csv'),
         "Account-channel-day panel"),
        (get_intermediate_path('merged_taq_channel', 'channel_day_panel.csv'),
         "Channel-day panel"),
        (get_intermediate_path('perpetual_swaps_list.txt'),
         "Perpetual swaps list"),
        (get_intermediate_path('perpetual_swaps_specs.csv'),
         "Contract specifications"),
    ]
    missing_intermediate = []
    for path, desc in intermediate_files:
        if not check_file_exists(path, desc):
            missing_intermediate.append((path, desc))

    # Check generated files (must be created from raw data)
    print("\nGENERATED DATA FILES (must be created from raw data):")
    generated_files = [
        (get_output_path('taq_all_contracts') / 'taq_XBTUSD_2025-08-15.csv.gz',
         "TAQ output sample (XBTUSD, one day)"),
        (get_output_path('markouts_all_contracts', 'markouts_all_contracts_combined.csv'),
         "Markouts combined (all contracts)"),
        (get_output_path('paper', 'fig', 'bbo_depth_time_volume_weighted.csv'),
         "BBO depth (time × volume weighted)"),
    ]
    missing_generated = []
    for path, desc in generated_files:
        # For directory, check if it has any files
        if path.is_dir():
            files = list(path.glob('*'))
            if files:
                print(f"  ✓ {desc}: {len(files)} files present")
            else:
                print(f"  ✗ {desc}: empty directory")
                missing_generated.append((path, desc))
        else:
            if not check_file_exists(path, desc):
                missing_generated.append((path, desc))

    # Check raw data availability
    print("\nRAW DATA SOURCES (required for pipeline):")
    raw_dirs = [
        (DATA_ROOT / 'executions_extracted', "Executions (execs_*.csv)"),
        (DATA_ROOT / 'quotes' / '2025', "Quotes (quote_*.csv.gz)"),
    ]
    raw_missing = []
    for path, desc in raw_dirs:
        if not check_file_exists(path, desc):
            raw_missing.append((path, desc))

    # Summary and instructions
    print("\n" + "=" * 80)
    print("SUMMARY")
    print("=" * 80)

    if raw_missing:
        print("\n⚠️  RAW DATA NOT FOUND")
        print("\nTo generate missing files, you need:")
        print("1. Execution data: execs_YYYY-MM-DD_channel_out.csv")
        print("2. Quote data: quote_YYYY-MM-DD.csv.gz")
        print("\nPlace raw data in:")
        print(f"  {DATA_ROOT}/executions_extracted/")
        print(f"  {DATA_ROOT}/quotes/2025/")
        print("\nOr set environment variable:")
        print("  export BMX_DATA_DIR=/path/to/your/data")

    if missing_generated and not raw_missing:
        print("\n⚠️  MISSING GENERATED FILES")
        print("\nTo generate these files, run the following commands:")

        if any('taq' in str(p).lower() for p, _ in missing_generated):
            print("\n1. Generate TAQ files (takes ~1-2 hours):")
            print("   cd 1_data_construction")
            print("   python taq_matching_full_pipeline.py")

        if any('markout' in str(p).lower() for p, _ in missing_generated):
            print("\n2. Generate markout file (requires TAQ output):")
            print("   cd scripts")
            print("   python calculate_markouts_v2.py")

        if any('bbo_depth' in str(p).lower() for p, _ in missing_generated):
            print("\n3. Generate BBO depth file (requires TAQ output):")
            print("   cd 1_data_construction")
            print("   python calculate_bbo_depth_from_taq_time_weighted.py")

    if not missing_intermediate and not missing_generated and not raw_missing:
        print("\n✓ ALL FILES PRESENT - Package ready for analysis!")
    else:
        print(f"\nStatus: {len(missing_intermediate)} intermediate files missing, "
              f"{len(missing_generated)} generated files missing")

    print("\n" + "=" * 80)


def print_generation_instructions():
    """Print detailed instructions for generating missing files."""
    print("\n" + "=" * 80)
    print("DATA GENERATION INSTRUCTIONS")
    print("=" * 80)

    print("\nOPTION A: Use local raw data (fastest, ~38 GB)")
    print("-" * 80)
    print("1. Copy raw data to data directory:")
    print(f"   cp -r /path/to/executions_extracted/* {DATA_ROOT}/executions_extracted/")
    print(f"   cp -r /path/to/quotes/* {DATA_ROOT}/quotes/")
    print("\n2. Run TAQ pipeline:")
    print("   cd 1_data_construction")
    print("   python taq_matching_full_pipeline.py")
    print("\n3. Run markout calculation:")
    print("   cd scripts")
    print("   python calculate_markouts_v2.py")

    print("\nOPTION B: Download full package (recommended, ~1.3 GB)")
    print("-" * 80)
    print("1. Download from:")
    print("   https://example.com/replication_package_full.zip")
    print("\n2. Extract:")
    print("   unzip replication_package_full.zip")
    print("   cd replication/")
    print("\n3. Run analysis directly:")
    print("   python 3_analysis/09_markout_event_study_twoway_cluster.py")

    print("\n" + "=" * 80)


if __name__ == '__main__':
    check_all_files()
    print_generation_instructions()

    # Also validate config
    print("\n")
    validate_config()
