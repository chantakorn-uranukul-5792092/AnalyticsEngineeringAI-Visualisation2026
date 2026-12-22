# PROMPT : Create a table called gold_branch_monthly which should come from silver tables aggregated by branch_id and month for every month of 2025. so every branch has 12 rows even when there are no loan of that month. Filter silver_loans to records where loan_date is in 2025. The table should include
# - the count of loans by branch in that month
# - the count of members based on home_branch_id and join_date is on or before the last day of that month
# - the count of items based on home_branch_id
# - loans divided by the count of items based on home_branch_id
# - items_in_stock divided by the count of members based on home_branch_id
# Save it to the gold table
# PROMPT: Adjust to read the report year from config.py
# PROMPT : Adding loans per item by category to the brief, adjust the code for gold to add this new metrics also
# PROMPT : Adjust the code for table loan per item to by branch

# gold.py: gold_branch_monthly, one row per branch per month of 2025
import os
import pandas as pd
import config

YEAR = config.YEAR

def load_silver(name):
    return pd.read_csv(f"{config.SILVER_DIR}/silver_{name}.csv")

def build_gold():
    os.makedirs(config.GOLD_DIR, exist_ok=True)
    loans, members, items, branches = (load_silver(t) for t in ["loans", "members", "items", "branches"])

    # Every branch x every month of 2025, so each branch has 12 rows even with no loans
    months = pd.period_range(f"{YEAR}-01", f"{YEAR}-12", freq="M")
    grid = pd.MultiIndex.from_product([branches["branch_id"], months], names=["branch_id", "month"])
    gold = pd.DataFrame(index=grid).reset_index()

    # Loans: filter to 2025 on loan_date, count by branch and month
    loans["loan_date"] = pd.to_datetime(loans["loan_date"])
    loans = loans[loans["loan_date"].dt.year == YEAR].copy()
    loans["month"] = loans["loan_date"].dt.to_period("M")
    gold = gold.merge(loans.groupby(["branch_id", "month"]).size().rename("loans"),
                      on=["branch_id", "month"], how="left")

    # Members: home_branch_id, joined on or before the last day of the month
    members["join_date"] = pd.to_datetime(members["join_date"])
    gold["registered_members"] = [
        ((members["home_branch_id"] == b) & (members["join_date"] <= m.end_time)).sum()
        for b, m in zip(gold["branch_id"], gold["month"])
    ]

    # Items: count by home_branch_id
    gold["items_in_stock"] = gold["branch_id"].map(items.groupby("home_branch_id").size())

    gold = gold.fillna({"loans": 0, "items_in_stock": 0}).astype({"loans": int, "items_in_stock": int})

    # Capacity pressure
    gold["loans_per_item"] = (gold["loans"] / gold["items_in_stock"]).round(3)
    gold["items_per_member"] = (gold["items_in_stock"] / gold["registered_members"]).round(2)

    gold["month"] = gold["month"].astype(str)
    gold.to_csv(f"{config.GOLD_DIR}/gold_branch_monthly.csv", index=False)
    print(gold.head(10))
    print(f"Total rows: {len(gold)}")

    # Second gold table: loans and stock by branch and category, to show what kind of stock each branch needs
    # Loans with an unknown item are left out, because their category is not known
    loans_cat = loans.merge(items[["item_id", "category"]], on="item_id")
    grid = pd.MultiIndex.from_product([branches["branch_id"], sorted(items["category"].dropna().unique())],
                                      names=["branch_id", "category"])
    by_category = pd.DataFrame({
        "loans": loans_cat.groupby(["branch_id", "category"]).size().reindex(grid, fill_value=0),
        "items_in_stock": items.groupby(["home_branch_id", "category"]).size().reindex(grid, fill_value=0),
    }).reset_index()
    # A branch with no items in a category gets a blank, because dividing by 0 has no meaning
    by_category["loans_per_item"] = (by_category["loans"] / by_category["items_in_stock"].replace(0, float("nan"))).round(2)
    by_category.to_csv(f"{config.GOLD_DIR}/gold_branch_category.csv", index=False)
    print(f"gold_branch_category: {len(by_category)} rows")
