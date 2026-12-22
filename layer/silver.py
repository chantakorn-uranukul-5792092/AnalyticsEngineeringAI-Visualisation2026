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
# PROMPT : I will remove the clean function in the silver stage again after i fix the formating issue. I will add a flag for table loans for rows which member_id not in table members and item_id not in table items as data in the main table not update yet and have to be update.
# PROMPT : Flagged all the data is unexpected from the categorical data. Here are the value that we expecting
# - members.age_band: ['12', '12 - 17', '12-17', '18 - 34', '18 to 34', '18-34', '35 - 59', '35 to 59', '35-59', '60 plus', '60+', 'under 12']
# - members.membership_type: ['concession', 'junior', 'standard']
# - items.category: ['children', "children's", 'childrens', 'fiction', 'film', 'films', 'non fiction', 'non-fiction', 'nonfiction', 'ref.', 'reference']
# - items.item_type: ['audiobook', 'book', 'dvd']
# PROMPT : move my silver checks from the Colab notebook into silver.py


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
    # Standardise group names, e.g. "18 to 34" -> "18-34"
    for col, mapping in config.VALUE_MAP.items():
        if col in df.columns:
            df[col] = df[col].replace(mapping)
    return df

# ---------- key checks ----------
def check_keys(silver):
    # Check primary and foreign key rules from config.py; save any broken rows to a report
    problems = []

    for table, pk in config.PRIMARY_KEYS.items():
        df = silver[table]
        bad = df[df[pk].isna() | df[pk].duplicated(keep=False)]
        for _, row in bad.iterrows():
            problems.append({"rule": f"primary key {table}.{pk}", "table": table,
                             "value": row[pk], "issue": "missing" if pd.isna(row[pk]) else "repeated"})

    for table, col, ref_table, ref_pk in config.FOREIGN_KEYS:
        valid = set(silver[ref_table][ref_pk].dropna())
        links = silver[table][col]
        for value in links[links.notna() & ~links.isin(valid)]:
            problems.append({"rule": f"foreign key {table}.{col} -> {ref_table}.{ref_pk}",
                             "table": table, "value": value, "issue": "no matching row"})

    report = pd.DataFrame(problems, columns=["rule", "table", "value", "issue"])
    report.to_csv(f"{config.SILVER_DIR}/key_issues_report.csv", index=False)

    if report.empty:
        print("\n✅ All primary and foreign keys are valid")
    else:
        print(f"\n⚠️ {len(report)} key problems found (saved to key_issues_report.csv):")
        print(report.groupby(["rule", "issue"]).size().to_string())
        if config.ON_KEY_ERROR == "fail":
            raise ValueError("Key rules broken: see key_issues_report.csv")

# ---------- silver build ----------
def build_silver():
    os.makedirs(config.SILVER_DIR, exist_ok=True)
    silver = {}

    # 1. Clean every table
    for name in config.FILES:
        df = pd.read_csv(f"{config.BRONZE_DIR}/bronze_{name}.csv", dtype=str)
        df = df.drop(columns=["_source_file", "_loaded_at"])      # load info not needed in silver

        # Drop exact duplicate rows in EVERY table
        before = len(df)
        df = df.drop_duplicates()
        exact = before - len(df)

        # Clean, then drop again: some rows only become duplicates once formatting is fixed
        df = clean_table(df)
        before_clean = len(df)
        df = df.drop_duplicates()
        print(f"{name}: {exact} exact duplicates + {before_clean - len(df)} duplicates after cleaning dropped")

        silver[name] = df

    # 2. Flag loans whose member or item is not in the main tables yet (need updating)
    loans = silver["loans"]
    loans["member_not_found"] = ~loans["member_id"].isin(silver["members"]["member_id"])
    loans["item_not_found"] = ~loans["item_id"].isin(silver["items"]["item_id"])
    loans["needs_update"] = loans["member_not_found"] | loans["item_not_found"]
    print(f"\nloans flagged: {loans['member_not_found'].sum()} unknown member, "
          f"{loans['item_not_found'].sum()} unknown item, {loans['needs_update'].sum()} need update")

    # 3. Save each silver table (overwrite = safe rerun)
    for name, df in silver.items():
        df.to_csv(f"{config.SILVER_DIR}/silver_{name}.csv", index=False)
        print(f"silver_{name}: {len(df)} rows")

    # 4. Missing values note: record every missing value kept, for future use cases
    notes = [{"table": f"silver_{n}", "column": c, "missing_values": int(m),
              "rows": len(df), "percent_missing": round(100 * m / len(df), 1)}
             for n, df in silver.items() for c, m in df.isna().sum().items() if m > 0]
    report = pd.DataFrame(notes)
    report.to_csv(f"{config.SILVER_DIR}/missing_values_report.csv", index=False)
    print("\nMissing values kept in silver:")
    print(report.to_string(index=False) if len(report) else "none")

    # 5. Enforce the relationship rules from config.py
    check_keys(silver)


# ---------- silver checks ----------
def run_check(name, bad_rows, action):
    """
    Print how many rows break a rule and what the pipeline does about it.
    INPUT: The name of the check, the rows that break it, and an action:
           "fail" = stop the pipeline, "flag" = keep the rows and report them
    OUTPUT: One printed line, or a ValueError if a "fail" check finds bad rows
    """
    outcomes = {"fail": "PIPELINE STOPS", "flag": "rows kept and flagged"}
    n = len(bad_rows)
    print(f"{name:<45} {n:>6} rows  {'ok' if n == 0 else outcomes[action]}")
    if n > 0 and action == "fail":
        raise ValueError(f"Check failed: {name} ({n} rows)")

def check_silver():
    """
    Check the finished silver tables. Each check selects the BAD rows.
    INPUT: None (reads the saved silver files)
    OUTPUT: Printed results. The tables are not changed
    """
    silver = {name: pd.read_csv(f"{config.SILVER_DIR}/silver_{name}.csv") for name in config.FILES}
    loans, members, items, branches = (silver[t] for t in ["loans", "members", "items", "branches"])

    # Unique, not null: a repeated ID would be counted twice in gold
    for table, pk in config.PRIMARY_KEYS.items():
        df = silver[table]
        run_check(f"{table}: {pk} is unique, not missing", df[df[pk].isna() | df[pk].duplicated(keep=False)], action="fail")

    # Not null: a loan or member without a date would be left out of gold
    run_check("loans: loan_date is not missing", loans[loans["loan_date"].isna()], action="fail")
    run_check("members: join_date is not missing", members[members["join_date"].isna()], action="fail")

    # Relationships: gold counts by branch, so an unknown or missing branch would be left out
    known = branches["branch_id"]
    run_check("loans: branch_id is a known branch", loans[~loans["branch_id"].isin(known)], action="fail")
    run_check("items: home_branch_id is a known branch", items[~items["home_branch_id"].isin(known)], action="fail")
    run_check("members: home_branch_id is a known branch", members[~members["home_branch_id"].isin(known)], action="fail")

    # Relationships: these are real loans, so I keep them (member_not_found, item_not_found)
    run_check("loans: member_id exists in members", loans[loans["member_not_found"]], action="flag")
    run_check("loans: item_id exists in items", loans[loans["item_not_found"]], action="flag")

    # Accepted values: gold does not use these columns
    for (table, col), accepted in config.ALLOWED_VALUES.items():
        df = silver[table]
        run_check(f"{table}: {col} is an accepted value", df[~df[col].isin(accepted)], action="flag")

    # Impossible values: these do not change which branch or month a loan belongs to
    loan_date = pd.to_datetime(loans["loan_date"])
    return_date = pd.to_datetime(loans["return_date"])
    join_date = pd.to_datetime(loans["member_id"].map(members.set_index("member_id")["join_date"]))
    run_check("loans: returned on or after loan_date", loans[return_date < loan_date], action="flag")
    run_check("loans: made on or after join_date", loans[loan_date < join_date], action="flag")
    run_check("loans: fine_charged is not negative", loans[loans["fine_charged"] < 0], action="flag")
