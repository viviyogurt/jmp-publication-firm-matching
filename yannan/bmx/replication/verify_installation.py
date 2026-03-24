#!/usr/bin/env python3
"""
Replication Package Installation Verification Script

This script verifies that the replication package is properly configured
and all dependencies are available.
"""

import sys
from pathlib import Path

print("=" * 70)
print("REPLICATION PACKAGE INSTALLATION VERIFICATION")
print("=" * 70)

# Test 1: Python version
print("\n1. Python Version:")
print(f"   Python {sys.version}")

# Test 2: Import replication_config
print("\n2. Configuration Module:")
try:
    from replication_config import (
        PACKAGE_ROOT, MIGRATION_DATE, validate_config,
        get_data_path, get_intermediate_path, get_output_path
    )
    print(f"   ✓ Config imported from: {PACKAGE_ROOT}")
    print(f"   ✓ Migration Date: {MIGRATION_DATE}")
except ImportError as e:
    print(f"   ✗ Failed to import config: {e}")
    sys.exit(1)

# Test 3: Verify migration date is correct
print("\n3. Migration Date Verification:")
if MIGRATION_DATE == '2025-08-23':
    print(f"   ✓ Correct (August 23, 2025)")
else:
    print(f"   ✗ WRONG: {MIGRATION_DATE} (should be 2025-08-23)")

# Test 4: Check data directories
print("\n4. Data Directory Check:")
for name, path in [
    ("Data", get_data_path()),
    ("Intermediate", get_intermediate_path()),
    ("Output", get_output_path())
]:
    exists = path.exists()
    status = "✓" if exists else "⚠"
    print(f"   {status} {name}: {path}")

# Test 5: Import required packages
print("\n5. Required Python Packages:")
required_packages = [
    'numpy', 'pandas', 'scipy', 'statsmodels',
    'matplotlib', 'seaborn', 'tqdm'
]
optional_packages = ['pyhdfe', 'linearmodels', 'pyarrow']

for pkg in required_packages:
    try:
        __import__(pkg)
        print(f"   ✓ {pkg}")
    except ImportError:
        print(f"   ✗ {pkg} (MISSING)")

print("\n   Optional Packages:")
for pkg in optional_packages:
    try:
        __import__(pkg)
        print(f"   ✓ {pkg}")
    except ImportError:
        print(f"   ○ {pkg} (not installed)")

# Test 6: Verify key scripts exist
print("\n6. Script Files Check:")
scripts = [
    "1_data_construction/taq_matching_full_pipeline.py",
    "3_analysis/08_markout_did_all_specs.py",
    "3_analysis/09_markout_event_study.py",
    "4_figures/generate_figure_1_from_raw_merged.py"
]

for script in scripts:
    path = PACKAGE_ROOT / script
    exists = path.exists()
    status = "✓" if exists else "✗"
    print(f"   {status} {script}")

# Test 7: Portability check
print("\n7. Portability Check:")
import os
custom_paths = [
    'BMX_DATA_DIR' in os.environ,
    'BMX_INTERMEDIATE_DIR' in os.environ,
    'BMX_OUTPUT_DIR' in os.environ
]
if any(custom_paths):
    print("   ✓ Using custom environment variables")
else:
    print("   ✓ Using default relative paths (portable)")

print("\n" + "=" * 70)
print("VERIFICATION COMPLETE")
print("=" * 70)
print("\nIf all critical items show ✓, the package is ready to use.")
