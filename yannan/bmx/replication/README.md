# Replication Package: BitMEX AWS Migration and Market Quality

## Paper
Speed and Adverse Selection: Evidence from BitMEX's AWS Migration

## Event
BitMEX relocated its matching engine from AWS Dublin (eu-west-1) to AWS Tokyo
(ap-northeast-1) on **August 23, 2025**, reducing round-trip latency to Binance
from ~230ms to <2ms.

**⚠️ IMPORTANT:** The event date is August 23, 2025 (NOT August 25, which was the
technical migration completion date).

## Quick Start

### Option A: Full replication (requires raw data, ~38 GB)
```bash
make all
```

### Option B: Start from intermediate data (recommended, ~1.3 GB)
```bash
make analysis
make figures
make tables
make paper
```

## Directory Structure
```
replication/
+-- 0_raw_data/              # Raw BitMEX trade and quote data (symlinks or copies)
+-- 1_data_construction/     # TAQ matching pipeline
+-- 2_intermediate_data/     # Pre-built merged TAQ (start here for analysis)
+-- 3_analysis/              # Econometric scripts (DiD, DDD, event study)
+-- 4_figures/               # Figure generation scripts
+-- 5_tables/                # LaTeX table files
+-- 6_paper/                 # LaTeX manuscript
+-- Makefile                 # Master build
+-- replication_config.py    # Central configuration (paths, dates, thresholds)
+-- requirements.txt         # Python dependencies
+-- README.md                # This file
```

## Data Dependencies

### Included in Full Package (~1.3 GB)
The following intermediate files are included for immediate analysis:
- `2_intermediate_data/merged_taq_channel/account_channel_day_panel.csv` (21 MB)
- `2_intermediate_data/merged_taq_channel/channel_day_panel.csv` (64 KB)
- `2_intermediate_data/merged_taq_channel/metadata.json`

### Must Be Generated (requires raw data)
The following files require raw data and the TAQ pipeline:
- `output/taq_all_contracts/` - Run: `make data` or execute Phase 1 scripts
- `output/markouts_all_contracts/markouts_all_contracts_combined.csv`

### Package Variants
- **Lite** (~19 MB): Scripts + documentation only (requires raw data)
- **Full** (~1.3 GB): Scripts + intermediate data for immediate analysis

## Configuration

### Environment Variables (Optional)
Override default paths by setting environment variables:
```bash
export BMX_DATA_DIR=/path/to/your/data
export BMX_INTERMEDIATE_DIR=/path/to/intermediate
export BMX_OUTPUT_DIR=/path/to/output
```

### Key Parameters (defined in `replication_config.py`)
- **MIGRATION_DATE**: August 23, 2025 (event date)
- **PRE_START_DATE**: July 15, 2025
- **PRE_END_DATE**: August 22, 2025
- **POST_START_DATE**: August 24, 2025
- **POST_END_DATE**: September 26, 2025
- **HFT_QUANTILE**: 0.75 (top 25% by pre-period trade frequency)
- **REALIZED_SPREAD_WINDOW_SECONDS**: 300 (5 minutes)

## Pipeline Flow
```
Raw Data (38 GB) --> TAQ Pipeline --> Merged TAQ (1.3 GB)
                                         |
                    +--------------------+
                    v                    v
             Analysis Scripts     Figure Scripts
             (DiD, DDD, ES)      (Fig 1, Fig 2)
                    |                    |
                    v                    v
             Tables (.tex)        Figures (.pdf)
                    |                    |
                    +--------+-----------+
                             v
                        main.tex --> main.pdf
```

## Key Parameters
- Event Date: **August 23, 2025** (NOT August 25)
- Pre-period: July 15 - August 22, 2025
- Post-period: August 24 - September 26, 2025
- Sample: 26 perpetual swap contracts (balanced panel)
- HFT Classification: Top 25% by pre-period trade frequency (≥27 trades/day)
- **Realized Spread Window**: 5 minutes (300 seconds) - measures adverse selection

## Important Notes

### Realized Spread Window (FIXED in v2)
Previous versions used a 10-second window for realized spread calculation. This has been
corrected to 5 minutes (300 seconds) to match the academic methodology and analysis scripts.

**If using existing TAQ output files**, you must re-run the TAQ pipeline:
```bash
cd 1_data_construction
python taq_matching_full_pipeline.py
```

The corrected metrics are:
- `realized_spread_5min_bps`: Market maker revenue after information effects
- `price_impact_5min_bps`: Adverse selection (permanent price impact)

### Standard Error Clustering

Two options are available for clustered standard errors:

| Script | Clustering Method | Use Case |
|--------|------------------|----------|
| `09_markout_event_study.py` | HC1 robust (White 1980) | Faster, baseline results |
| `09_markout_event_study_twoway_cluster.py` | Two-way (account × date) | More conservative, accounts for serial correlation |

**Recommendation:** Use two-way clustering for final results. HC1 is suitable for exploratory analysis.

To use two-way clustering by default (via environment variable):
```bash
export BMX_USE_TWOWAY_CLUSTERING=true
python 3_analysis/09_markout_event_study_twoway_cluster.py
```

## Software Requirements
- Python 3.8+
- LaTeX (pdflatex + bibtex)
- See requirements.txt for Python packages

## Installation
```bash
# Clone or download the replication package
cd replication/

# Install Python dependencies
pip install -r requirements.txt

# Verify configuration and check for missing data files
python replication_config.py
python generate_missing_data.py
```

### Generating Missing Data Files

If you have the **lite package** (scripts only), you'll need to generate intermediate data:

```bash
# Check which files are missing
python generate_missing_data.py

# Option A: If you have raw data (~38 GB)
# 1. Place raw data in 0_raw_data/ (or set BMX_DATA_DIR)
# 2. Run TAQ pipeline:
cd 1_data_construction
python taq_matching_full_pipeline.py

# Option B: Use the full package (recommended)
# Download from: [link to full package]
# Contains pre-generated intermediate files for immediate analysis
```

## Contact
Yannan Luo
