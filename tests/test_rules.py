from datetime import date, timedelta

import pytest

from cdd.rules import (
    Customer,
    add_months,
    is_structuring,
    large_payment_count,
    mdr_gaps,
    priority_score,
    priority_tier,
    review_overdue,
    standardise_address,
    standardise_postcode,
)

# ---------- Cleaning ----------

@pytest.mark.parametrize("raw, expected", [
    ("12 High St", "12 HIGH STREET"),
    ("5 station rd", "5 STATION ROAD"),
    ("  7   Church   Lane ", "7 CHURCH LANE"),
    ("1 Stanley Road", "1 STANLEY ROAD"),      # "ST" inside a word must not change
    ("", None),
    (None, None),
])
def test_standardise_address(raw, expected):
    assert standardise_address(raw) == expected


def test_standardise_postcode():
    assert standardise_postcode("ec1a 1bb") == "EC1A1BB"
    assert standardise_postcode(None) == ""


# ---------- Population ----------

def test_add_months_clamps_to_month_end():
    assert add_months(date(2024, 1, 31), 1) == date(2024, 2, 29)
    assert add_months(date(2023, 1, 31), 1) == date(2023, 2, 28)
    assert add_months(date(2022, 11, 15), 24) == date(2024, 11, 15)


@pytest.mark.parametrize("last, rating, expected", [
    (date(2023, 12, 1), "High", True),     # due 2024-12-01, before 31 Dec 2024
    (date(2024, 1, 15), "High", False),    # due 2025-01-15
    (date(2022, 12, 1), "Medium", True),   # due 2024-12-01
    (date(2022, 1, 1), "Low", False),      # due 2025-01-01
    (date(2021, 6, 1), "Low", True),       # due 2024-06-01
])
def test_review_overdue(last, rating, expected):
    assert review_overdue(last, rating) is expected


def test_missing_review_date_is_overdue():
    assert review_overdue(None, "Low")


# ---------- MDR ----------

def test_complete_individual_has_no_gaps():
    c = Customer("Individual", "Ava Smith", "1 High Street", "EC1A 1BB", date(1990, 1, 1))
    assert mdr_gaps(c) == []


def test_company_without_owner_or_reg_no():
    c = Customer("Company", "Atlas Energy Ltd", "2 Mill Lane", "M1 2AB", owner_count=0)
    assert mdr_gaps(c) == ["company_reg_no", "beneficial_owner"]


def test_individual_missing_dob_and_postcode():
    c = Customer("Individual", "Leo Chen", "3 King Street", None, None)
    assert mdr_gaps(c) == ["postcode", "date_of_birth"]


# ---------- Transactions ----------

D0 = date(2024, 3, 1)


def test_structuring_four_in_seven_days():
    txns = [(D0 + timedelta(days=i), 9500.0, "IN") for i in range(4)]
    assert is_structuring(txns) is True


def test_three_payments_is_not_structuring():
    txns = [(D0 + timedelta(days=i), 9500.0, "IN") for i in range(3)]
    assert is_structuring(txns) is False


def test_payments_spread_over_eight_days_is_not_structuring():
    txns = [(D0 + timedelta(days=d), 9500.0, "IN") for d in (0, 2, 4, 7)]
    assert is_structuring(txns) is False


def test_outgoing_and_out_of_band_payments_are_ignored():
    txns = ([(D0 + timedelta(days=i), 9500.0, "OUT") for i in range(4)]
            + [(D0 + timedelta(days=i), 10000.0, "IN") for i in range(4)])
    assert is_structuring(txns) is False


def test_large_payment_needs_both_conditions():
    assert large_payment_count([1000.0] * 20 + [60000.0]) == 1   # > £10k and > 5x average
    assert large_payment_count([50000.0, 60000.0]) == 0          # > £10k but not unusual
    assert large_payment_count([]) == 0


# ---------- Priority ----------

def test_priority_score_example():
    # High risk (3) + overdue (2) + 2 MDR gaps (2) + structuring (4) = 11
    assert priority_score("High", True, 2, True, 0, 0) == 11


def test_mdr_points_are_capped_at_three():
    assert priority_score("Low", False, 6, False, 0, 0) == 3


@pytest.mark.parametrize("score, tier", [
    (0, "4 - Low"), (1, "4 - Low"), (2, "3 - Standard"), (3, "3 - Standard"),
    (4, "2 - High"), (6, "2 - High"), (7, "1 - Urgent"), (12, "1 - Urgent"),
])
def test_priority_tier_boundaries(score, tier):
    assert priority_tier(score) == tier
