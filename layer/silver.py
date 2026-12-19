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


# Silver layer: clean the bronze tables into silver tables, following my decision list.
# Every run rebuilds the files from bronze, so reruns are safe.
import os
import pandas as pd
import config

# ---------- cleaning helpers ----------
def clean_text_lower(s):
    # Fix whitespace and casing (lowercase)
    return s.str.strip().str.lower()

def clean_text_upper(s):
    # Fix whitespace and casing (UPPERCASE: IDs and postcodes, so joins still match)
    return s.str.strip().str.upper()

def clean_date(s):
    # Fix the date format: try each known format, result is YYYY-MM-DD. Blanks stay missing.
    s = s.str.strip()
    result = pd.Series(pd.NaT, index=s.index)
    for fmt in config.DATE_FORMATS:
        result = result.fillna(pd.to_datetime(s, format=fmt, errors="coerce"))
    return result.dt.date

def clean_money(s):
    # Remove symbols like £ and $, and keep missing values as missing
    return pd.to_numeric(s.str.replace(r"[^0-9.\-]", "", regex=True), errors="coerce")

def load_bronze(name):
    df = pd.read_csv(f"{config.BRONZE_DIR}/bronze_{name}.csv", dtype=str)
    return df.drop(columns=["_source_file", "_loaded_at"])     # load info not needed in silver

# ---------- silver build ----------
def build_silver():
    os.makedirs(config.SILVER_DIR, exist_ok=True)
    silver = {}

    # branches: no issues in the decision list, copy as is
    silver["branches"] = load_bronze("branches")

    # items
    items = load_bronze("items")
    items["category"] = clean_text_lower(items["category"])              # Decision: category whitespace + casing
    items["replacement_cost"] = clean_money(items["replacement_cost"])   # Decision: remove symbol, keep 24 missing
    silver["items"] = items

    # loans
    loans = load_bronze("loans")
    loans = loans.drop_duplicates()                                       # Decision: drop the 60 exact duplicates
    loans["branch_id"] = clean_text_upper(loans["branch_id"])            # Decision: branch_id whitespace + casing
    loans["loan_date"] = clean_date(loans["loan_date"])                  # Decision: loan_date format
    loans["due_date"] = clean_date(loans["due_date"])                    # Decision: due_date format
    loans["return_date"] = clean_date(loans["return_date"])              # Decision: return_date format, keep 245 missing (not returned yet)
    loans["fine_charged"] = clean_money(loans["fine_charged"])           # Decision: remove symbol, keep 733 missing
    silver["loans"] = loans

    # members
    members = load_bronze("members")
    members = members.drop_duplicates()                                   # Decision: drop the 24 exact duplicates
    members["join_date"] = clean_date(members["join_date"])              # Decision: join_date format
    members["age_band"] = clean_text_lower(members["age_band"])          # Decision: age_band whitespace + casing
    members["postcode"] = clean_text_upper(members["postcode"])          # Decision: postcode whitespace + casing
    silver["members"] = members

    # Save each silver table (overwrite = safe rerun)
    for name, df in silver.items():
        df.to_csv(f"{config.SILVER_DIR}/silver_{name}.csv", index=False)
        print(f"silver_{name}: {len(df)} rows")

    # Missing values note: record every missing value kept, for future use cases
    notes = []
    for name, df in silver.items():
        for col, n in df.isna().sum().items():
            if n > 0:
                notes.append({"table": f"silver_{name}", "column": col,
                              "missing_values": int(n), "rows": len(df),
                              "percent_missing": round(100 * n / len(df), 1)})
    report = pd.DataFrame(notes)
    report.to_csv(f"{config.SILVER_DIR}/missing_values_report.csv", index=False)
    print("\nMissing values kept in silver:")
    print(report.to_string(index=False) if len(report) else "none")
