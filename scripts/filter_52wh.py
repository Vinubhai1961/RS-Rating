# =============================================================================
#   Filter high-RS, higher-priced stocks near 52-week highs + ATR/ADR Filter
# =============================================================================
import pandas as pd
from pathlib import Path
from datetime import date

# ────────────────────────────────────────────────
#   CONFIG
# ────────────────────────────────────────────────
INPUT_PATH   = Path("RS_Data/rs_stocks.csv")
OUTPUT_PATH  = Path("RS_Data/RS80_Price30_within27pct_52wh.csv")
ARCHIVE_DIR  = Path("52wh")

RS_THRESHOLD    = 80.0
PRICE_THRESHOLD = 25.0
MAX_PCT_BELOW   = 27
MIN_AVGVOL10    = 400_000

DEBUG_TICKER = "VSH"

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
    # Scanner-specific
    "%_From_52WKH",
]

TEMP_COLUMNS = {"Passes_ATR_ADR"}

# ────────────────────────────────────────────────

def parse_volume(x):
    if pd.isna(x):
        return None
    x = str(x).strip().upper()
    if x.endswith('K'):
        return float(x[:-1]) * 1_000
    if x.endswith('M'):
        return float(x[:-1]) * 1_000_000
    if x.endswith('B'):
        return float(x[:-1]) * 1_000_000_000
    return float(x)


def select_output_columns(df: pd.DataFrame) -> list[str]:
    """Return columns in preferred order, then any extra columns that exist."""
    preferred = [c for c in PREFERRED_COLUMNS if c in df.columns]
    extra = [
        c for c in df.columns
        if c not in preferred and c not in TEMP_COLUMNS
    ]
    return preferred + extra


def debug_ticker(df, ticker):
    row = df[df['Ticker'] == ticker]
    if row.empty:
        print(f"\nDEBUG: {ticker} → NOT FOUND")
        return

    row = row.iloc[0]
    print(f"\n=== DEBUG: {ticker} ===")
    print(f"Price           : ${row['Price']:,.2f}")
    if pd.notna(row.get('Prev_Close')):
        print(f"Prev Close      : ${row.get('Prev_Close'):,.2f}")
    print(f"52W High        : ${row['52WKH']:,.2f}")
    print(f"% from 52WH     : {row.get('%_From_52WKH', 'N/A')}%")
    print(f"RS Percentile   : {row['RS Percentile']:.1f}")
    print(f"10d Avg Volume  : {row['AvgVol10']:,.0f}")
    if pd.notna(row.get('SMA20')):
        print(f"SMA20           : ${row.get('SMA20'):,.2f}")
    print(f"SMA50           : {row.get('SMA50', 'N/A')}")
    print(f"SMA200          : {row.get('SMA200', 'N/A')}")

    if pd.notna(row.get('RVOL')):
        print(f"RVOL            : {row.get('RVOL')}")
    if 'Strong_Start' in row and pd.notna(row.get('Strong_Start')):
        print(f"Strong_Start    : {row.get('Strong_Start')}")
    if pd.notna(row.get('Chg_Pct')):
        print(f"Chg_Pct         : {row.get('Chg_Pct')}")

    print("-" * 60)


def main():
    if not INPUT_PATH.exists():
        print(f"Error: Input file not found → {INPUT_PATH}")
        return

    print("Reading source file ...")
    df = pd.read_csv(INPUT_PATH)
    print(f"→ Loaded {len(df):,} rows")

    # Convert numeric columns
    numeric_cols = [
        'Price', 'Prev_Close', '52WKH', 'RS Percentile', 'AvgVol10', 'ATR', 'ADR',
        'SMA20', 'SMA50', 'SMA200', 'RVOL', 'RVOL_Pct', 'AvgVol20', 'Chg_Pct'
    ]
    for col in numeric_cols:
        if col in df.columns:
            if col == 'AvgVol10':
                df[col] = df[col].apply(parse_volume)
            else:
                df[col] = pd.to_numeric(df[col], errors='coerce')

    df = df.dropna(subset=['Price', '52WKH', 'RS Percentile', 'AvgVol10'])

    # Calculate % from 52-week high
    df['%_From_52WKH'] = ((df['Price'] - df['52WKH']) / df['52WKH']) * 100
    df['%_From_52WKH'] = df['%_From_52WKH'].round(2)

    # Main filter
    mask = (
        (df['%_From_52WKH'] >= -MAX_PCT_BELOW) &
        (df['RS Percentile'] >= RS_THRESHOLD) &
        (df['Price'] >= PRICE_THRESHOLD) &
        (df['AvgVol10'] >= MIN_AVGVOL10)
    )

    # ATR/ADR only on stocks
    stock_mask = (df['Sector'] != 'ETF') & (df['Sector'].notna())
    df.loc[stock_mask, 'Passes_ATR_ADR'] = (
        (df.loc[stock_mask, 'ATR'] >= MIN_ATR) &
        (df.loc[stock_mask, 'ADR'] >= MIN_ADR)
    )
    df['Passes_ATR_ADR'] = df['Passes_ATR_ADR'].fillna(True)

    mask = mask & df['Passes_ATR_ADR']
    filtered = df[mask].copy()

    debug_ticker(df, DEBUG_TICKER)

    print(f"\nAfter filters:")
    print(f"  • RS Percentile ≥ {RS_THRESHOLD}")
    print(f"  • Price ≥ ${PRICE_THRESHOLD:,}")
    print(f"  • Within {MAX_PCT_BELOW}% of 52-week high")
    print(f"  • 10d Avg Vol ≥ {MIN_AVGVOL10:,}")
    print(f"  • ATR ≥ {MIN_ATR}  AND  ADR ≥ {MIN_ADR}  (Stocks only)")
    print(f"→ {len(filtered):,} stocks remain")

    if len(filtered) == 0:
        print("No stocks match the current criteria.")
        return

    # Dynamic column selection
    cols = select_output_columns(filtered)
    result = filtered[cols].copy()

    result = result.sort_values('RS Percentile', ascending=False).reset_index(drop=True)

    # Save
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(OUTPUT_PATH, index=False)
    print(f"\nOutput saved → {OUTPUT_PATH}")

    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    archive_path = ARCHIVE_DIR / f"52wh_{date.today().strftime('%m%d%Y')}.csv"
    result.to_csv(archive_path, index=False)
    print(f"Archive saved → {archive_path}")

    print(f"Total rows saved: {len(result):,}")

    print("\nFirst 10 rows:")
    preview_cols = [
        'Rank', 'Ticker', 'Price', 'Prev_Close', 'SMA20', 'ATR', 'ADR',
        'RS Percentile', '%_From_52WKH', 'RVOL', 'Strong_Start', 'Chg_Pct',
        'Earning_Date', 'IPO', 'Gap (%)', 'Latest Volume', '9M+ Volume', 'HVE'
    ]
    preview_cols = [c for c in preview_cols if c in result.columns]
    print(result.head(10)[preview_cols].to_string(index=False))


if __name__ == "__main__":
    main()
