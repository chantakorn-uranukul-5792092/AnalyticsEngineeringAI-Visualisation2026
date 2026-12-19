# PROMPT : build me a reusable medallion pipeline (bronze, silver, gold) 
# in Python with the 4 csv file i uploaded in the data/raw folder (branches, loans, items, and members)

# config.py: settings for the reusable medallion pipeline

RAW_DIR = "data/raw"
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR = "data/gold"

FILES = {
    "branches": "branches.csv",
    "loans": "loans.csv",
    "items": "items.csv",
    "members": "members.csv",
}

# Date formats found in the raw data (loan_date, due_date, return_date, join_date).
# The raw files write dates in several different ways, so silver needs to know
# every format in order to convert them all into one standard format (YYYY-MM-DD).
# Silver tries them in this order and uses the first one that fits.
# Kept here in the config (not in the code) so that if new data uses another
# date format, only this list needs updating.
#   %Y = 4-digit year, %m = month, %d = day
DATE_FORMATS = [
    "%Y-%m-%d",   # 2024-03-15
    "%d/%m/%Y",   # 15/03/2024  (day first, so 03/04/2024 is read as 3 April)
    "%d-%m-%Y",   # 15-03-2024
    "%m/%d/%Y",   # 03/15/2024  (US style, only used if day-first doesn't fit)
    "%Y/%m/%d",   # 2024/03/15
]
