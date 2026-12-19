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
