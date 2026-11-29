# =============================================================================
#   RS70 + 60%+ Recovery from 52W Low + Stage 2 (Price > SMA10W > SMA30W)
# =============================================================================
import pandas as pd
from pathlib import Path
from datetime import date

# ────────────────────────────────────────────────
#   CONFIG
# ────────────────────────────────────────────────
INPUT_PATH   = Path("RS_Data/rs_stocks.csv")
OUTPUT_PATH  = Path("RS_Data/RS70_Price30_52WKL.csv")
ARCHIVE_DIR  = Path("52wkl")

RS_THRESHOLD      = 70.0
PRICE_THRESHOLD   = 30.0
MIN_RECOVERY_PCT  = 60.0
MAX_PCT_TO_HIGH   = -27.0

MIN_AVGVOL10 = 400_000
MIN_ATR = 2.5
MIN_ADR = 2.5

# Preferred column order. New columns from rs_stocks.csv will be auto-included.
PREFERRED_COLUMNS = [
    "Rank", "Ticker", "Price", "Prev_Close", "DVol", "Sector", "Industry",
    "RS Percentile", "1M_RS Percentile", "3M_RS Percentile", "6M_RS Percentile",
    "ATR", "ADR", "AvgVol", "AvgVol10", "52WKH", "52WKL", "MCAP", "IPO",
    "SMA20", "SMA50", "SMA200", "SMA10W", "SMA30W", "Earning_Date", "History_Days",
    "Gap (%)", "Latest Volume", "9M+ Volume", "HVE", "HVE Date", "HVE Volume",
    "RVOL", "RVOL_Pct", "AvgVol20", "Strong_Start", "Chg_Pct",
    # Scanner-specific (calculated below)
    "%_From_52WKL", "%_From_52WKH",
]

# Columns that are only helpers and should never appear in the final output
TEMP_COLUMNS = {"In_Stage2", "Passes_ATR_ADR"}

# ────────────────────────────────────────────────

def parse_volume(x):
    if pd.isna(x):
        return None
    x = str(x).strip().upper()
    if x.endswith('K'): return float(x[:-1]) * 1_000
    if x.endswith('M'): return float(x[:-1]) * 1_000_000
    if x.endswith('B'): return float(x[:-1]) * 1_000_000_000
    return float(x)


def select_output_columns(df: pd.DataFrame) -> list[str]:
    """Return columns in preferred order, then any extra columns that exist."""
    preferred = [c for c in PREFERRED_COLUMNS if c in df.columns]
    extra = [
        c for c in df.columns
        if c not in preferred and c not in TEMP_COLUMNS
    ]
    return preferred + extra


def main():
    if not INPUT_PATH.exists():
        print(f"Error: Input file not found → {INPUT_PATH}")
        return

    print("Reading source file ...")
    df = pd.read_csv(INPUT_PATH)
    print(f"→ Loaded {len(df):,} rows")

    # Convert numeric columns
    numeric_cols = [
        'Price', 'Prev_Close', '52WKH', '52WKL', 'RS Percentile',
        'AvgVol10', 'ATR', 'ADR', 'SMA10W', 'SMA30W', 'SMA20', 'SMA50', 'SMA200',
        'RVOL', 'RVOL_Pct', 'AvgVol20', 'Chg_Pct'
    ]
    for col in numeric_cols:
        if col in df.columns:
            if col == 'AvgVol10':
                df[col] = df[col].apply(parse_volume)
            else:
                df[col] = pd.to_numeric(df[col], errors='coerce')

    df = df.dropna(subset=['Price', '52WKH', '52WKL', 'RS Percentile', 'AvgVol10'])

    # Calculate metrics
    df['%_From_52WKL'] = ((df['Price'] - df['52WKL']) / df['52WKL']) * 100
    df['%_From_52WKL'] = df['%_From_52WKL'].round(2)

    df['%_From_52WKH'] = ((df['Price'] - df['52WKH']) / df['52WKH']) * 100
    df['%_From_52WKH'] = df['%_From_52WKH'].round(2)

    # Stage 2 Condition
    df['In_Stage2'] = (
        (df['Price'] > df['SMA10W']) &
        (df['SMA10W'] > df['SMA30W'])
    )

    # Main Filter + Stage 2
    mask = (
        (df['RS Percentile'] >= RS_THRESHOLD) &
        (df['Price'] >= PRICE_THRESHOLD) &
        (df['%_From_52WKL'] >= MIN_RECOVERY_PCT) &
        (df['%_From_52WKH'] <= MAX_PCT_TO_HIGH) &
        (df['AvgVol10'] >= MIN_AVGVOL10) &
        (df['52WKL'] > 1) &
        (df['In_Stage2'] == True)
    )

    # ATR/ADR Filter
    stock_mask = (df['Sector'] != 'ETF') & (df['Sector'].notna())
    df.loc[stock_mask, 'Passes_ATR_ADR'] = (
        (df.loc[stock_mask, 'ATR'] >= MIN_ATR) &
        (df.loc[stock_mask, 'ADR'] >= MIN_ADR)
    )
    df['Passes_ATR_ADR'] = df['Passes_ATR_ADR'].fillna(True)

    filtered = df[mask & df['Passes_ATR_ADR']].copy()

    print(f"\nAfter filters:")
    print(f"  • RS ≥ {RS_THRESHOLD}")
    print(f"  • Price ≥ ${PRICE_THRESHOLD}")
    print(f"  • Recovery from 52W Low ≥ {MIN_RECOVERY_PCT}%")
    print(f"  • More than 25% below 52W High")
    print(f"  • Stage 2: Price > SMA10W > SMA30W")
    print(f"→ {len(filtered):,} stocks remain")

    if len(filtered) == 0:
        print("No stocks match criteria.")
        return

    # Dynamic column selection
    cols = select_output_columns(filtered)
    result = filtered[cols].copy()

    result = result.sort_values(by='%_From_52WKL', ascending=False).reset_index(drop=True)

    # Save
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(OUTPUT_PATH, index=False)
    print(f"\nOutput saved → {OUTPUT_PATH}")

    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    archive_path = ARCHIVE_DIR / f"52wkl_{date.today().strftime('%m%d%Y')}.csv"
    result.to_csv(archive_path, index=False)
    print(f"Archive saved → {archive_path}")

    print("\nFirst 10 rows:")
    preview_cols = [
        'Rank', 'Ticker', 'Price', '%_From_52WKL', '%_From_52WKH',
        'RS Percentile', 'SMA10W', 'SMA30W', 'ATR', 'ADR',
        'RVOL', 'Strong_Start', 'Chg_Pct'
    ]
    preview_cols = [c for c in preview_cols if c in result.columns]
    print(result.head(10)[preview_cols].to_string(index=False))


if __name__ == "__main__":
    main()
