# PROMPT : turn my Colab mock tests into a tests.py file

# Unit tests: small made-up inputs, one expected answer each. Run with: python -m pytest -q tests.py
import pandas as pd
import pytest

import config
from layer.bronze import build_bronze
from layer.silver import build_silver, check_silver, clean_date, clean_money, clean_symbols, clean_table, clean_whitespace, run_check
from layer.gold import build_gold


# ---------------- cleaning functions ----------------
def test_spaces_are_removed_and_blank_becomes_missing():
    result = clean_whitespace(pd.Series([" B01 ", "   "]))
    assert result[0] == "B01"
    assert pd.isna(result[1])

def test_symbols_are_removed_from_ids():
    assert clean_symbols(pd.Series(["#B01*"]), "branch_id").tolist() == ["B01"]

def test_money_becomes_a_number_and_keeps_the_minus():
    assert clean_money(pd.Series(["£2.50", "-£1.00"])).tolist() == [2.5, -1.0]

def test_every_date_style_gives_the_same_date():
    dates = clean_date(pd.Series(["2019-01-13", "13/01/2019", "13 Jan 2019", "13 January 2019"]))
    assert dates.astype(str).tolist() == ["2019-01-13"] * 4

def test_unclear_date_is_read_day_first():
    assert str(clean_date(pd.Series(["03/04/2025"]))[0]) == "2025-04-03"

def test_unreadable_date_is_not_guessed():
    assert pd.isna(clean_date(pd.Series(["13.06.2025"]))[0])

def test_different_names_for_one_group_are_merged():
    df = clean_table(pd.DataFrame({"age_band": ["18 to 34", " 18-34 ", "18 - 34"]}))
    assert df["age_band"].tolist() == ["18-34"] * 3


# ---------------- the check helper ----------------
def test_fail_stops_and_flag_carries_on():
    bad = pd.DataFrame({"loan_id": ["L1"]})
    run_check("example", bad, action="flag")          # no error, so the pipeline carries on
    with pytest.raises(ValueError):
        run_check("example", bad, action="fail")


# ---------------- whole pipeline on a tiny library ----------------
RAW = {
    "branches": "branch_id,branch_name,area,opened_year\nB01,North,Town,1990\nB02,South,Town,2000\n",
    "items": "item_id,title,item_type,category,replacement_cost,home_branch_id\n"
             "I1,a,book,fiction,5,B01\nI2,b,book,fiction,5,B01\nI3,c,dvd,film,5,B01\nI4,d,dvd,film,5,B02\n",
    # M1 is there twice, written in two ways. M2 joins in June 2025.
    "members": "member_id,join_date,age_band,membership_type,home_branch_id,postcode\n"
               "M1,2020-03-16,18-34,standard,B01,ZZ4 8HU\nM1,16/03/2020,18 to 34,Standard,b01,zz4 8hu\n"
               "M2,2025-06-10,60+,standard,B01,ZZ1 1AA\nM3,2020-01-01,60+,standard,B02,ZZ1 1AB\n",
    # L2 has an unknown member. L3 is from 2024.
    "loans": "loan_id,member_id,item_id,branch_id,loan_date,due_date,return_date,fine_charged\n"
             "L1,M1,I1,B01,2025-01-10,2025-01-24,,0\nL2,M9,I2,B01,2025-01-11,2025-01-25,,0\n"
             "L3,M1,I1,B01,2024-12-31,2025-01-14,,0\n",
}

@pytest.fixture
def run(tmp_path, monkeypatch):
    # Runs the real pipeline in a temporary folder, so my real files are never touched
    for name in ["RAW_DIR", "BRONZE_DIR", "SILVER_DIR", "GOLD_DIR"]:
        folder = tmp_path / name
        folder.mkdir()
        monkeypatch.setattr(config, name, str(folder))

    def run_pipeline(extra_loan=""):
        for name, text in RAW.items():
            extra = extra_loan if name == "loans" else ""
            (tmp_path / "RAW_DIR" / config.FILES[name]).write_text(text + extra)
        build_bronze(); build_silver(); check_silver(); build_gold()
        silver = {n: pd.read_csv(f"{config.SILVER_DIR}/silver_{n}.csv") for n in config.FILES}
        gold = pd.read_csv(f"{config.GOLD_DIR}/gold_branch_monthly.csv").set_index(["branch_id", "month"])
        return silver, gold
    return run_pipeline

def test_same_member_written_two_ways_is_kept_once(run):
    silver, _ = run()
    assert silver["members"]["member_id"].tolist() == ["M1", "M2", "M3"]

def test_loan_with_unknown_member_is_kept_and_flagged(run):
    silver, _ = run()
    loans = silver["loans"].set_index("loan_id")
    assert loans["member_not_found"].to_dict() == {"L1": False, "L2": True, "L3": False}

def test_only_2025_loans_are_counted(run):
    _, gold = run()
    assert gold["loans"].sum() == 2

def test_branch_with_no_loans_still_has_12_months_of_zero(run):
    _, gold = run()
    assert gold.loc["B02", "loans"].tolist() == [0] * 12

def test_member_counts_from_the_month_they_join(run):
    _, gold = run()
    assert gold.loc["B01", "registered_members"].tolist() == [1] * 5 + [2] * 7

def test_ratios(run):
    _, gold = run()
    january = gold.loc[("B01", "2025-01")]        # 2 loans, 3 items, 1 member
    assert january["loans_per_item"] == pytest.approx(2 / 3, abs=0.001)
    assert january["items_per_member"] == 3

def test_running_twice_gives_the_same_result(run):
    silver_1, gold_1 = run()
    silver_2, gold_2 = run()
    pd.testing.assert_frame_equal(gold_1, gold_2)
    for name in config.FILES:
        pd.testing.assert_frame_equal(silver_1[name], silver_2[name])

def test_unknown_branch_stops_the_pipeline(run):
    with pytest.raises(ValueError, match="known branch"):
        run("L4,M1,I1,B99,2025-02-01,2025-02-15,,0\n")

def test_unreadable_loan_date_stops_the_pipeline(run):
    with pytest.raises(ValueError, match="loan_date is not missing"):
        run("L4,M1,I1,B01,13.06.2025,27.06.2025,,0\n")
