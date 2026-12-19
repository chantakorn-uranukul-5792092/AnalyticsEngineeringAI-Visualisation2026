# PROMPT : Make the function for silver to clean the bronze table into silver tables, following this decision list exactly:

# - replacement_cost (table items) will be leaving the 24 missing value as is because we will not be using data from this column but will be fixing the format issue by removing the symbol
# - category (table items) will be fixing the whitespace and casing issue
# - branch_id (table loans) will be fixing the whitespace and casing issue
# - loan_date (table loans) will be fixing the date/time format
# - due_date (table loans) will be fixing the date/time format
# - return_date (table loans) will be fixing the date/time format but will be keeping the 245 missing value because we will not be using data from this column, and the data counld mean it's not return yet
# - fine_charged (table loans) will be keeping the 733 missing value since we won't be using data from this column but will be fixing the formating issue by removing the symbol
# - the 60 exact duplicates in table loans will be drop
# - the 24 exact duplicates in table members will be drop
# - join_date (table members) will be fxing the date/time format
# - age_band (table members) will be fixing the whitespace and casing issue
# - post_code (table members) will be fixing whitespace and casing issue


# will keep notes of all the missing values that have not been remove so in the futher if there are use case for these data we are aware of the missing values

# PROMPT : Make adjustment to the silver function to make sure that it's cover all the duplication issues for all table
# PROMPT : Make adjustment to the silver function to make sure that it's cover all the formatting issue for all column not just column with issues
# PROMPT : Adjust the config.py and pipeline.py to cover all the potential stray symbols in all columns
# PROMPT : Adding rules to config.py and layer/silver.py to ensure that all the table have primary key and foreign key that allow all the table to be connected to each other

# Silver layer: clean the bronze tables into silver tables.
# Rules come from config.py and are applied to EVERY column of the right type in EVERY table,
# so new formatting issues in new data are also cleaned. Reruns are safe (files are overwritten).
import os
import pandas as pd
import config

# ---------- cleaning helpers ----------
def clean_whitespace(s):
    # Remove spaces at the start/end; a cell that is only spaces becomes missing
    return s.str.strip().replace("", pd.NA)

def clean_symbols(s, col):
    # Remove stray symbols, using stricter rules for IDs and postcodes
    if col in config.ID_COLUMNS:
        return s.str.replace(config.ID_ALLOWED, "", regex=True)
    if col in config.UPPER_COLUMNS:                      # postcode
        return s.str.replace(config.POSTCODE_ALLOWED, "", regex=True)
    s = s.str.replace(config.STRAY_SYMBOLS, "", regex=True)
    if col not in config.FREE_TEXT_COLUMNS:
        s = s.str.replace(config.EXTRA_STRAY_SYMBOLS, "", regex=True)
    return s

def clean_date(s):
    # Try each known format and keep the first that fits -> YYYY-MM-DD. Blanks stay missing.
    result = pd.Series(pd.NaT, index=s.index)
    for fmt in config.DATE_FORMATS:
        result = result.fillna(pd.to_datetime(s, format=fmt, errors="coerce"))
    return result.dt.date

def clean_money(s):
    # Remove symbols like £ and $, keep the minus sign; blanks stay missing
    return pd.to_numeric(s.str.replace(r"[^0-9.\-]", "", regex=True), errors="coerce")

def clean_table(df):
    # 1. Whitespace and stray symbols: clean EVERY column (money keeps its own rule)
    for col in df.columns:
        df[col] = clean_whitespace(df[col])
        if col not in config.MONEY_COLUMNS:
            df[col] = clean_whitespace(clean_symbols(df[col], col))   # trim again after removing symbols
    # 2. Casing, dates and money: apply by column type wherever the column exists
    for col in df.columns:
        if col in config.ID_COLUMNS or col in config.UPPER_COLUMNS:
            df[col] = df[col].str.upper()
        elif col in config.LOWER_COLUMNS:
            df[col] = df[col].str.lower()
        elif col in config.DATE_COLUMNS:
            df[col] = clean_date(df[col])
        elif col in config.MONEY_COLUMNS:
            df[col] = clean_money(df[col])
    return df

# ---------- Table relationships ----------
# Primary key: the column that uniquely identifies each row
PRIMARY_KEYS = {
    "branches": "branch_id",
    "items": "item_id",
    "loans": "loan_id",
    "members": "member_id",
}

# Foreign keys: (table, column) must match (other table, its primary key)
FOREIGN_KEYS = [
    ("loans", "member_id",        "members",  "member_id"),
    ("loans", "item_id",          "items",    "item_id"),
    ("loans", "branch_id",        "branches", "branch_id"),
    ("items", "home_branch_id",   "branches", "branch_id"),
    ("members", "home_branch_id", "branches", "branch_id"),
]

# What silver does if a key rule is broken:
#   "warn" = keep the rows, print a warning and save them to a report (nothing is lost)
#   "fail" = stop the pipeline so the problem must be fixed first
ON_KEY_ERROR = "warn"

# ---------- silver build ----------
def build_silver():
    os.makedirs(config.SILVER_DIR, exist_ok=True)
    silver = {}

    for name in config.FILES:
        df = pd.read_csv(f"{config.BRONZE_DIR}/bronze_{name}.csv", dtype=str)
        df = df.drop(columns=["_source_file", "_loaded_at"])      # load info not needed in silver

        # Drop exact duplicate rows in EVERY table, so duplicates in new data are always removed
        before = len(df)
        df = df.drop_duplicates()
        print(f"{name}: {before - len(df)} exact duplicates dropped")

        silver[name] = clean_table(df)
        silver[name].to_csv(f"{config.SILVER_DIR}/silver_{name}.csv", index=False)
        print(f"silver_{name}: {len(silver[name])} rows")

    # Missing values note: record every missing value kept, for future use cases
    notes = [{"table": f"silver_{n}", "column": c, "missing_values": int(m),
              "rows": len(df), "percent_missing": round(100 * m / len(df), 1)}
             for n, df in silver.items() for c, m in df.isna().sum().items() if m > 0]
    report = pd.DataFrame(notes)
    report.to_csv(f"{config.SILVER_DIR}/missing_values_report.csv", index=False)
    print("\nMissing values kept in silver:")
    print(report.to_string(index=False) if len(report) else "none")

    check_keys(silver)     # enforce the relationship rules from config.py
