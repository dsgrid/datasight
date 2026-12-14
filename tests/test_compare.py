"""Tests for datasight.compare."""

from __future__ import annotations

import pandas as pd

from datasight.compare import compare_results

REFERENCE = pd.DataFrame({"state": ["CO", "TX"], "net_generation_mwh": [150.0, 200.0]})


def test_compare_ignores_aliases_column_and_row_order():
    generated = pd.DataFrame({"total": [200, 150], "st": ["TX", "CO"]})
    assert compare_results(generated, REFERENCE) == (True, "2 rows x 2 columns match")


def test_compare_same_shape_different_values_fails():
    generated = pd.DataFrame({"state": ["CO", "TX"], "net_generation_mwh": [150.0, 210.0]})
    passed, detail = compare_results(generated, REFERENCE)
    assert not passed
    assert "('TX', 200)" in detail
    assert "('TX', 210)" in detail


def test_compare_allows_extra_generated_columns_only():
    generated = REFERENCE.assign(rank=[2, 1])
    assert compare_results(generated, REFERENCE)[0]
    assert not compare_results(REFERENCE, generated)[0]


def test_compare_row_count_and_duplicates():
    assert not compare_results(REFERENCE.head(1), REFERENCE)[0]
    doubled = pd.DataFrame({"fuel": ["WND", "WND", "SUN"]})
    deduped = pd.DataFrame({"fuel": ["WND", "SUN", "SUN"]})
    assert not compare_results(doubled, deduped)[0]


def test_compare_tolerance():
    generated = REFERENCE.assign(net_generation_mwh=[150.01, 200.0])
    assert not compare_results(generated, REFERENCE)[0]
    assert compare_results(generated, REFERENCE, rel_tol=1e-4)[0]
    assert compare_results(generated, REFERENCE, abs_tol=0.02)[0]


def test_compare_order_sensitive():
    flipped = REFERENCE.iloc[::-1].reset_index(drop=True)
    assert compare_results(flipped, REFERENCE)[0]
    passed, detail = compare_results(flipped, REFERENCE, order_sensitive=True)
    assert not passed
    assert detail.startswith("row 1:")


def test_compare_normalizes_nulls_numbers_and_dates():
    generated = pd.DataFrame(
        {
            "year": ["2024", None],
            "report_date": [pd.Timestamp("2024-01-01"), pd.NaT],
        }
    )
    reference = pd.DataFrame({"y": [2024, None], "d": ["2024-01-01", None]})
    assert compare_results(generated, reference)[0]


# ---------------------------------------------------------------------------
# check_joins
# ---------------------------------------------------------------------------


PLANTS = pd.DataFrame(
    {
        "plant_name_eia": ["Crystal River", "Palo Verde", "Browns Ferry"],
        "state": ["FL", "AZ", "AL"],
        "total_mwh": [104_743_000.4, 98_212_331.0, 95_004_500.2],
    }
)


def test_compare_allows_other_units_and_rounding():
    generated = pd.DataFrame(
        {
            "plant_name_eia": ["Crystal River", "Palo Verde", "Browns Ferry"],
            "state": ["FL", "AZ", "AL"],
            "total_twh": [104.7, 98.2, 95.0],
        }
    )
    passed, detail = compare_results(generated, PLANTS)
    assert passed, detail
    assert "total_mwh: scaled x1e-06, rounded to 1 decimal" in detail


def test_compare_units_still_catch_wrong_values():
    wrong = PLANTS.assign(total_mwh=[104.7, 98.2, 96.0])  # TWh, last value off
    assert not compare_results(wrong, PLANTS)[0]
    # Rounding away every digit is not a match.
    zeros = PLANTS.assign(total_mwh=[0.0, 0.0, 0.0])
    assert not compare_results(zeros, PLANTS)[0]
    # Units must be the same for the whole column.
    mixed = PLANTS.assign(total_mwh=[104.7, 98_212_331.0, 95.0])
    assert not compare_results(mixed, PLANTS)[0]


def test_compare_allows_fraction_as_percent():
    reference = pd.DataFrame({"state": ["TX", "IA"], "wind_share": [0.287, 0.624]})
    generated = pd.DataFrame({"state": ["TX", "IA"], "wind_pct": [28.7, 62.4]})
    assert compare_results(generated, reference)[0]


MONTHLY = pd.DataFrame(
    {
        "report_date": ["2020-01-01", "2020-01-01", "2020-02-01", "2020-02-01"],
        "fuel_type_code_agg": ["COL", "NG", "COL", "NG"],
        "total_mwh": [64_311_200.0, 110_000_000.0, 55_000_000.0, 105_000_000.0],
    }
)


def test_compare_allows_relabeled_categories():
    generated = MONTHLY.assign(
        fuel_type_code_agg=["Coal", "Natural Gas", "Coal", "Natural Gas"]
    ).rename(columns={"fuel_type_code_agg": "fuel"})
    passed, detail = compare_results(generated, MONTHLY)
    assert passed, detail
    assert "fuel_type_code_agg: relabeled 2 values" in detail


def test_compare_relabel_must_be_consistent_and_one_to_one():
    swapped = MONTHLY.assign(fuel_type_code_agg=["Coal", "Natural Gas", "Natural Gas", "Coal"])
    assert not compare_results(swapped, MONTHLY)[0]
    merged = MONTHLY.assign(fuel_type_code_agg=["Fossil", "Fossil", "Fossil", "Fossil"])
    assert not compare_results(merged, MONTHLY)[0]


def test_compare_text_only_result_is_not_relabeled():
    reference = pd.DataFrame({"fuel": ["COL", "NG"]})
    assert not compare_results(pd.DataFrame({"fuel": ["Coal", "Gas"]}), reference)[0]


def test_compare_relabel_keeps_indistinguishable_unchanged_labels():
    reference = pd.DataFrame({"fuel": ["NG", "SUN", "RFO", "PC"], "mwh": [5.0, 2.0, 0.0, 0.0]})
    generated = pd.DataFrame(
        {"fuel": ["Natural Gas", "Solar", "RFO", "PC"], "mwh": [5.0, 2.0, 0.0, 0.0]}
    )
    assert compare_results(generated, reference)[0]
    # Renamed and indistinguishable: no way to check, so no match.
    renamed = generated.assign(fuel=["Natural Gas", "Solar", "Residual", "Coke"])
    assert not compare_results(renamed, reference)[0]


def test_compare_null_is_not_a_relabeled_category():
    reference = pd.DataFrame({"state": ["TX", None], "net_generation_mwh": [10, 20]})
    generated = pd.DataFrame({"state": ["TX", "CO"], "net_generation_mwh": [10, 20]})
    assert not compare_results(generated, reference)[0]
    assert not compare_results(reference, generated)[0]
    assert compare_results(reference.copy(), reference)[0]


def test_compare_truncated_result_never_matches():
    cut = REFERENCE.copy()
    cut.attrs["truncated"] = True
    assert "cut short" in compare_results(cut, REFERENCE)[1]
    assert not compare_results(REFERENCE, cut)[0]


def test_compare_tries_other_pairings_of_columns_with_the_same_values():
    reference = pd.DataFrame({"a": [1, 2, 3], "b": [2, 3, 1]})
    generated = pd.DataFrame({"x": [2, 3, 1], "y": [1, 2, 3]})
    assert compare_results(generated, reference) == (True, "3 rows x 2 columns match")
    # Same values per column, but no pairing makes the rows agree.
    wrong = pd.DataFrame({"x": [1, 2, 3], "y": [1, 2, 3]})
    assert "sorted row 1" in compare_results(wrong, reference)[1]


def test_compare_rounded_ties_match_in_either_column_order():
    reference = pd.DataFrame({"net_generation_mwh": [100.1, 100.2], "fuel": ["B", "A"]})
    generated = pd.DataFrame({"net_generation_mwh": [100, 100], "fuel": ["B", "A"]})
    detail = "2 rows x 2 columns match (net_generation_mwh: rounded to 0 decimals)"
    assert compare_results(generated, reference) == (True, detail)
    assert compare_results(generated[["fuel", "net_generation_mwh"]], reference)[0]
    swapped = pd.DataFrame({"net_generation_mwh": [100, 100], "fuel": ["A", "B"]})
    assert compare_results(swapped, reference)[0]  # both round to 100: indistinguishable
    assert not compare_results(
        pd.DataFrame({"net_generation_mwh": [100, 101], "fuel": ["B", "A"]}), reference
    )[0]


def test_compare_pandas_na_is_null():
    nullable = pd.DataFrame({"n": pd.array([1, pd.NA], dtype="Int64")})
    floats = pd.DataFrame({"n": [1.0, float("nan")]})
    assert compare_results(nullable, floats)[0]
    assert compare_results(floats, nullable)[0]


def test_compare_gives_up_on_a_factorial_column_search():
    # 14 reference columns compete for 13 generated ones: 13! dead ends.
    reference = pd.DataFrame({f"r{i}": [0, 0] for i in range(14)})
    generated = pd.DataFrame({**{f"g{i}": [0, 0] for i in range(13)}, "x": [5, 5]})
    passed, detail = compare_results(generated, reference)
    assert not passed and "no generated column has the values" in detail
