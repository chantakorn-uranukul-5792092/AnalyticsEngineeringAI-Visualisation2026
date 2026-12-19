# PROMPT : build me a reusable medallion pipeline (bronze, silver, gold) in Python with the 4 csv file i uploaded in the data/raw folder (branches, loans, items, and members)
# PROMPT : the function to fix date format doesn't work properly when the input is in the certain format e.g. 13 Jan 2019 so will fix the function for date
# PROMPT : Make adjustment to the silver function to make sure that it's cover all the duplication issues for all table
# PROMPT : Make adjustment to the silver function to make sure that it's cover all the formatting issue for all column not just column with issues
# PROMPT : column title from table items don't have casing rule applied yet, adjust the rule in config.py to cover title as well
# PROMPT : Adjust the config.py and pipeline.py to cover all the potential stray symbols in all columns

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
# Silver tries them in this order and uses the first one that fits,
# then saves every date as YYYY-MM-DD.
#   %Y = 4-digit year, %m = month number, %d = day
#   %b = short month name (Jan), %B = full month name (January)
DATE_FORMATS = [
    "%Y-%m-%d",            # 2019-01-13
    "%d/%m/%Y",            # 13/01/2019  (day first)
    "%d-%m-%Y",            # 13-01-2019
    "%m/%d/%Y",            # 01/13/2019  (US style)
    "%Y/%m/%d",            # 2019/01/13
    "%d %b %Y",            # 13 Jan 2019       <- new
    "%d %B %Y",            # 13 January 2019   <- new
    "%b %d %Y",            # Jan 13 2019       <- new
    "%b %d, %Y",           # Jan 13, 2019      <- new
    "%d-%b-%Y",            # 13-Jan-2019       <- new
    "%Y-%m-%d %H:%M:%S",   # 2019-01-13 10:30:00 (date with time) <- new
]

# Cleaning rules by column type. Applied in every table where the column exists.
# Any text column not listed here is still trimmed (whitespace removed).
ID_COLUMNS    = ["branch_id", "item_id", "loan_id", "member_id", "home_branch_id"]  # trim + UPPER, so joins match
UPPER_COLUMNS = ["postcode"]                                                      # trim + UPPER
LOWER_COLUMNS = ["category", "item_type", "age_band", "membership_type"]           # trim + lower, so groups match
DATE_COLUMNS  = ["loan_date", "due_date", "return_date", "join_date"]              # -> YYYY-MM-DD
MONEY_COLUMNS = ["replacement_cost", "fine_charged"]                               # remove symbols -> number
LOWER_COLUMNS = ["category", "item_type", "age_band", "membership_type", "title"]   # trim + lower, so groups match


# Stray symbols: removed from every text column before any other cleaning,
# so values like "#BR02*" or "*2025-02-01" can still be read.
STRAY_SYMBOLS = r"[#*@£$€%^~|`<>{}\[\]\\]"

# "!" and "?" are also stray, except in free-text columns where they can be real
# (e.g. a book title "Where's Wally?")
EXTRA_STRAY_SYMBOLS = r"[!?]"
FREE_TEXT_COLUMNS = ["title"]

# IDs and postcodes may only contain letters, numbers, "-" and "_" (postcode also a space)
ID_ALLOWED = r"[^A-Za-z0-9_\-]"
POSTCODE_ALLOWED = r"[^A-Za-z0-9 ]"
