# PROMPT : build me a reusable medallion pipeline (bronze, silver, gold) in Python with the 4 csv file i uploaded in the data/raw folder (branches, loans, items, and members)
# PROMPT : the function to fix date format doesn't work properly when the input is in the certain format e.g. 13 Jan 2019 so will fix the function for date
# PROMPT : Make adjustment to the silver function to make sure that it's cover all the duplication issues for all table
# PROMPT : Make adjustment to the silver function to make sure that it's cover all the formatting issue for all column not just column with issues
# PROMPT : column title from table items don't have casing rule applied yet, adjust the rule in config.py to cover title as well
# PROMPT : Adjust the config.py and pipeline.py to cover all the potential stray symbols in all columns
# PROMPT : Adding rules to config.py and layer/silver.py to ensure that all the table have primary key and foreign key that allow all the table to be connected to each other
# PROMPT : Flagged all the data is unexpected from the categorical data. Here are the value that we expecting
# - members.age_band: ['12', '12 - 17', '12-17', '18 - 34', '18 to 34', '18-34', '35 - 59', '35 to 59', '35-59', '60 plus', '60+', 'under 12']
# - members.membership_type: ['concession', 'junior', 'standard']
# - items.category: ['children', "children's", 'childrens', 'fiction', 'film', 'films', 'non fiction', 'non-fiction', 'nonfiction', 'ref.', 'reference']
# - items.item_type: ['audiobook', 'book', 'dvd']
# PROMPT : test to flag all the missing values to make sure that any new missing value is verified and decision whether to keep it is made by me
# PROMPT : Postcode 32 missing values was missing from the decision list, will update the deicision list and also config.py
# PROMPT : Added the expected column in config.py to confim what are the expected column
# PROMPT : Move report year to config and correct missing return date count


# config.py: settings for the reusable medallion pipeline

RAW_DIR = "data/raw"
BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
GOLD_DIR = "data/gold"

# Year of loans that gold reports on
YEAR = 2025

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

# Map different spellings of the same group to one standard value
VALUE_MAP = {
    "age_band": {
        "12 - 17": "12-17",
        "18 - 34": "18-34", "18 to 34": "18-34",
        "35 - 59": "35-59", "35 to 59": "35-59",
        "60 plus": "60+",
        "12": "under 12",          # see the note below
    },
    "category": {
        "children's": "children", "childrens": "children",
        "films": "film",
        "non fiction": "non-fiction", "nonfiction": "non-fiction",
        "ref.": "reference",
    },
}

ALLOWED_VALUES = {
    ("members", "age_band"):        ["under 12", "12-17", "18-34", "35-59", "60+"],
    ("members", "membership_type"): ["standard", "junior", "concession"],
    ("items", "category"):          ["children", "fiction", "film", "non-fiction", "reference"],
    ("items", "item_type"):         ["audiobook", "book", "dvd"],
}

# Missing values I have reviewed and decided to keep: (table, column) -> approved count
# Any other missing value, or more than this count, is flagged for my decision.
APPROVED_MISSING = {
    ("items", "replacement_cost"): 24,    # not used in analysis
    ("loans", "return_date"):      244,   # likely not returned yet
    ("loans", "fine_charged"):     729,   # not used in analysis
    ("members", "postcode"):       32,    # kept: not used in analysis
}

# Expected columns in each raw file. A missing or extra column gets flagged before the pipeline runs.
EXPECTED_COLUMNS = {
    "branches": ["branch_id", "branch_name", "area", "opened_year"],
    "items":    ["item_id", "title", "item_type", "category", "replacement_cost", "home_branch_id"],
    "loans":    ["loan_id", "member_id", "item_id", "branch_id", "loan_date", "due_date", "return_date", "fine_charged"],
    "members":  ["member_id", "join_date", "age_band", "membership_type", "home_branch_id", "postcode"],
}
