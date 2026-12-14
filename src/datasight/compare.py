"""Value-level comparison of two query results.

Used by ``datasight verify`` to check a generated query's result against
the reference SQL's result, ignoring presentation: column names and order,
row order, units, rounding and relabeled categories.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from itertools import islice
from typing import Any

import numpy as np
import pandas as pd

_NUMERIC_STRING = re.compile(r"^-?\d+(\.\d+)?$")


def _normalize(value: Any) -> float | str | None:
    """A comparable form of a cell: None, float, or str.

    Numbers (including numeric strings such as ``'2024'``) become floats and
    dates become ISO strings, so ``EXTRACT(year ...)`` and ``strftime('%Y', ...)``
    compare equal.
    """
    if value is None or value is pd.NA:  # pd.NA: NULL in pandas' nullable dtypes
        return None
    if isinstance(value, float | np.floating) and math.isnan(value):
        return None
    if isinstance(value, bool | np.bool_ | int | float | Decimal | np.integer | np.floating):
        return float(value)
    if isinstance(value, pd.Timestamp | datetime | np.datetime64):
        ts = pd.Timestamp(value)
        if not isinstance(ts, pd.Timestamp):  # NaT
            return None
        return ts.date().isoformat() if ts == ts.normalize() else ts.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value)
    if _NUMERIC_STRING.match(text):
        return float(text)
    return text


def _sort_key(value: float | str | None) -> tuple[int, Any]:
    if value is None:
        return (0, 0)
    if isinstance(value, float):
        return (1, value)
    return (2, value)


def _equal(a: float | str | None, b: float | str | None, rel_tol: float, abs_tol: float) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=rel_tol, abs_tol=abs_tol)
    return a == b


def _columns(df: pd.DataFrame) -> list[list[float | str | None]]:
    return [[_normalize(v) for v in df.iloc[:, i]] for i in range(df.shape[1])]


def _same_values(
    a: list[float | str | None], b: list[float | str | None], rel_tol: float, abs_tol: float
) -> bool:
    return all(
        _equal(x, y, rel_tol, abs_tol)
        for x, y in zip(sorted(a, key=_sort_key), sorted(b, key=_sort_key), strict=True)
    )


# Unit changes a generated column may apply to a whole reference column:
# kilo/mega/giga (e.g. MWh -> TWh) and fraction <-> percent.
_UNIT_SCALES = (1.0, 1e-3, 1e-6, 1e-9, 1e3, 1e6, 1e9, 100.0, 0.01)


@dataclass
class _Fit:
    """How a generated column presents a reference column's values."""

    scale: float = 1.0
    abs_tol: float = 0.0  # widened to half a unit in the last place when generated is rounded
    decimals: int | None = None
    labels: dict[Any, Any] | None = None

    def apply(self, value: float | str | None) -> float | str | None:
        if self.labels is not None:
            return self.labels.get(value, value)
        if isinstance(value, float):
            return value * self.scale
        return value

    def note(self) -> str:
        if self.labels is not None:
            changed = sum(1 for a, b in self.labels.items() if a != b)
            return f"relabeled {changed} value{'s' if changed != 1 else ''}"
        parts = []
        if self.scale != 1.0:
            parts.append(f"scaled x{self.scale:g}")
        if self.decimals is not None:
            parts.append(f"rounded to {self.decimals} decimal{'s' if self.decimals != 1 else ''}")
        return ", ".join(parts)


def _is_numeric(values: list[float | str | None]) -> bool:
    present = [v for v in values if v is not None]
    return bool(present) and all(isinstance(v, float) for v in present)


def _decimals(values: list[float]) -> int:
    """The fewest decimal places that represent every value (at most 12)."""
    d = 0
    for v in values:
        while d < 12 and abs(round(v, d) - v) > 1e-12 * max(1.0, abs(v)):
            d += 1
    return d


def _numeric_fit(
    ref: list[float | str | None],
    gen: list[float | str | None],
    rel_tol: float,
    abs_tol: float,
) -> _Fit | None:
    """A unit scale and rounding under which ``gen`` equals ``ref``, if any.

    Rounding is only allowed when it keeps at least two significant digits on
    the largest value, so a column of zeros never matches by rounding.
    """
    if not (_is_numeric(ref) and _is_numeric(gen)):
        return None
    nums = [v for v in gen if isinstance(v, float)]
    d = _decimals(nums)
    step = 10.0**-d
    rounded = d < 12 and step <= 0.01 * max(abs(v) for v in nums)
    tol = max(abs_tol, step / 2 * (1 + 1e-9)) if rounded else abs_tol
    for scale in _UNIT_SCALES:
        scaled = [v * scale if isinstance(v, float) else v for v in ref]
        if _same_values(scaled, gen, rel_tol, abs_tol):
            return _Fit(scale=scale, abs_tol=abs_tol)
        if rounded and _same_values(scaled, gen, rel_tol, tol):
            return _Fit(scale=scale, abs_tol=tol, decimals=d)
    return None


def _column_fit(
    ref: list[float | str | None],
    gen: list[float | str | None],
    rel_tol: float,
    abs_tol: float,
) -> _Fit | None:
    if _same_values(ref, gen, rel_tol, abs_tol):
        return _Fit(abs_tol=abs_tol)
    return _numeric_fit(ref, gen, rel_tol, abs_tol)


def _ranks(values: list[float | str | None], rel_tol: float, abs_tol: float) -> list[Any]:
    """Numbers replaced by their rank, with values within tolerance sharing one.

    Matched numeric columns can differ in the last digits (sums added in a
    different order) or by rounding, so ranks, not values, key the rows.
    """
    rank: dict[float, int] = {}
    previous: float | None = None
    n = -1
    for v in sorted({v for v in values if isinstance(v, float)}):
        if previous is None or not _equal(previous, v, rel_tol, abs_tol):
            n += 1
        rank[v] = n
        previous = v
    return [rank[v] if isinstance(v, float) else v for v in values]


def _relabel(
    ref: list[float | str | None],
    gen: list[float | str | None],
    ref_keys: list[tuple[Any, ...]],
    gen_keys: list[tuple[Any, ...]],
) -> dict[Any, Any] | None:
    """A one-to-one renaming of ``ref`` labels that gives ``gen``, if the data pins one down.

    Each label is identified by the rows it appears on (their values in the
    columns that already match). Labels on identical rows can't be told
    apart: they match only if both sides use the same names for them.
    """

    def signatures(labels: list[Any], keys: list[tuple[Any, ...]]) -> dict[frozenset, set[Any]]:
        rows: dict[Any, Counter] = {}
        for label, k in zip(labels, keys, strict=True):
            rows.setdefault(label, Counter())[k] += 1
        sigs: dict[frozenset, set[Any]] = {}
        for label, c in rows.items():
            sigs.setdefault(frozenset(c.items()), set()).add(label)
        return sigs

    ref_sigs = signatures(ref, ref_keys)
    gen_sigs = signatures(gen, gen_keys)
    if ref_sigs.keys() != gen_sigs.keys():
        return None
    labels: dict[Any, Any] = {}
    for sig, ref_labels in ref_sigs.items():
        gen_labels = gen_sigs[sig]
        if len(ref_labels) == 1 and len(gen_labels) == 1:
            ref_label, gen_label = next(iter(ref_labels)), next(iter(gen_labels))
            if (ref_label is None) != (gen_label is None):
                return None  # NULL matches only NULL
            labels[ref_label] = gen_label
        elif ref_labels == gen_labels:
            labels.update((label, label) for label in ref_labels)
        else:
            return None
    return labels


def _match_relabeled(
    deferred: list[int],
    ref_cols: list[list[float | str | None]],
    gen_cols: list[list[float | str | None]],
    mapping: dict[int, tuple[int, _Fit]],
    used: set[int],
    rel_tol: float,
) -> int | None:
    """Match text columns that are relabeled, using the already-matched columns as row keys.

    Updates ``mapping`` and ``used``; returns the first reference column left unmatched.
    """
    matched = sorted(mapping.items())
    ref_keys = list(
        zip(
            *(
                _ranks([fit.apply(v) for v in ref_cols[i]], rel_tol, fit.abs_tol)
                for i, (_, fit) in matched
            ),
            strict=True,
        )
    )
    gen_keys = list(
        zip(*(_ranks(gen_cols[j], rel_tol, fit.abs_tol) for _, (j, fit) in matched), strict=True)
    )
    for i in deferred:
        for j in sorted(set(range(len(gen_cols))) - used, key=lambda j: j != i):
            if _is_numeric(gen_cols[j]):
                continue
            labels = _relabel(ref_cols[i], gen_cols[j], ref_keys, gen_keys)
            if labels is not None:
                mapping[i] = (j, _Fit(labels=labels))
                used.add(j)
                break
        else:
            return i
    return None


# ponytail: at most this many column mappings are tried against the rows, and
# this many steps spent looking for them. More only matter when many columns
# hold the same values, where the pairings grow factorially; a comparison that
# runs out fails. Raise them, or check feasibility first, if that bites.
_MAX_MAPPINGS = 24
_MAX_SEARCH_STEPS = 5000


def _assignments(
    candidates: list[list[tuple[int, _Fit]]],
    cols: list[int],
    used: frozenset[int] = frozenset(),
    steps: list[int] | None = None,
) -> Iterator[dict[int, tuple[int, _Fit]]]:
    """Ways to give each of ``cols`` a distinct candidate, preferred candidates first.

    Stops after ``_MAX_SEARCH_STEPS`` steps, dead ends included.
    """
    steps = [_MAX_SEARCH_STEPS] if steps is None else steps
    if not cols:
        yield {}
        return
    for j, fit in candidates[cols[0]]:
        if steps[0] <= 0:
            return
        if j not in used:
            steps[0] -= 1
            for rest in _assignments(candidates, cols[1:], used | {j}, steps):
                yield {cols[0]: (j, fit), **rest}


def _match_columns(  # noqa: C901
    ref_cols: list[list[float | str | None]],
    gen_cols: list[list[float | str | None]],
    ref_names: list[str],
    gen_names: list[str],
    rel_tol: float,
    abs_tol: float,
) -> Iterator[list[tuple[int, _Fit]] | str]:
    """Ways to map each reference column to a generated column with the same values.

    A numeric column may be shown in other units (a power of 1,000, or
    percent) and rounded; a text column may be relabeled one-to-one (codes
    to names, another date format). Column names are ignored except to rank
    the mappings: same name first, then same position. Columns holding the
    same values can pair more than one way, and only the rows tell which is
    right, so every mapping is yielded, best first: the generated column
    index and fit per reference column. If there is none, yields one
    message naming a reference column with no match.
    """

    def prefer(i: int, j: int, fit: _Fit) -> tuple[bool, bool, bool]:
        exact = fit.scale == 1.0 and fit.decimals is None and fit.labels is None
        return (not exact, gen_names[j].lower() != ref_names[i].lower(), j != i)

    def unmatched(i: int) -> str:
        return f"no generated column has the values of reference column {ref_names[i]!r}"

    candidates: list[list[tuple[int, _Fit]]] = []
    for i, ref in enumerate(ref_cols):
        fits = ((j, _column_fit(ref, gen, rel_tol, abs_tol)) for j, gen in enumerate(gen_cols))
        found = [(j, fit) for j, fit in fits if fit is not None]
        candidates.append(sorted(found, key=lambda c, i=i: prefer(i, *c)))
    # Text columns with no match may be relabeled: matched last, by their rows.
    deferred = [i for i, found in enumerate(candidates) if not found]
    cols = [i for i, found in enumerate(candidates) if found]
    for i in deferred:
        if _is_numeric(ref_cols[i]):
            yield unmatched(i)
            return
    if deferred and not cols:
        yield unmatched(deferred[0])
        return

    problem = ""
    matched_any = False
    for mapping in _assignments(candidates, cols):
        used = {j for j, _ in mapping.values()}
        missing = (
            _match_relabeled(deferred, ref_cols, gen_cols, mapping, used, rel_tol)
            if deferred
            else None
        )
        if missing is None:
            matched_any = True
            yield [mapping[i] for i in range(len(ref_cols))]
        else:
            problem = problem or unmatched(missing)
    if not matched_any:
        if not problem:
            # Columns compete for the same generated column: name the one left without.
            taken: set[int] = set()
            for i in cols:
                free = [j for j, _ in candidates[i] if j not in taken]
                if not free:
                    problem = unmatched(i)
                    break
                taken.add(free[0])
        # Never empty: an empty message would read as a match.
        yield problem or "too many columns hold the same values to pair them up"


def _format_row(row: tuple[float | str | None, ...]) -> str:
    return (
        "("
        + ", ".join(
            "NULL" if v is None else f"{v:g}" if isinstance(v, float) else repr(v) for v in row
        )
        + ")"
    )


def _row_difference(
    ref_cols: list[list[float | str | None]],
    gen_cols: list[list[float | str | None]],
    matched: list[tuple[int, _Fit]],
    rel_tol: float,
    order_sensitive: bool,
) -> str:
    """Where the rows first differ under this column mapping; "" when they match."""
    if not matched:
        return ""
    fits = [fit for _, fit in matched]
    ref = [[fit.apply(v) for v in col] for col, fit in zip(ref_cols, fits, strict=True)]
    gen = [gen_cols[j] for j, _ in matched]
    ref_rows = list(zip(*ref, strict=True))
    gen_rows = list(zip(*gen, strict=True))
    if not order_sensitive:
        # Sort both sides the same way although their numbers differ within
        # tolerance: by text columns, then by the numbers' ranks (shared across
        # both sides, so 100.1 and its rounded 100 sort together), then by value.
        # ponytail: not a full row matching. Two rounded numeric columns with
        # ties and no text column to tell the rows apart can still pair wrongly
        # and fail; match rows as a bipartite graph if that bites.
        ranked = [
            _ranks(r + g, rel_tol, fit.abs_tol) for r, g, fit in zip(ref, gen, fits, strict=True)
        ]
        text_first = sorted(range(len(fits)), key=lambda k: _is_numeric(gen[k]))

        def ordered(rows: list[tuple[Any, ...]], offset: int) -> list[tuple[Any, ...]]:
            def key(item: tuple[int, tuple[Any, ...]]) -> tuple[Any, ...]:
                n, row = item
                ranks = (ranked[k][offset + n] for k in text_first)
                return (
                    tuple(_sort_key(float(v) if isinstance(v, int) else v) for v in ranks),
                    tuple(_sort_key(v) for v in row),
                )

            return [row for _, row in sorted(enumerate(rows), key=key)]

        ref_rows, gen_rows = ordered(ref_rows, 0), ordered(gen_rows, len(ref_rows))
    for n, (r, g) in enumerate(zip(ref_rows, gen_rows, strict=True), 1):
        if not all(
            _equal(a, b, rel_tol, fit.abs_tol) for a, b, fit in zip(r, g, fits, strict=True)
        ):
            where = f"row {n}" if order_sensitive else "sorted row " + str(n)
            return f"{where}: reference {_format_row(r)}, generated {_format_row(g)}"
    return ""


def compare_results(
    generated: pd.DataFrame,
    reference: pd.DataFrame,
    *,
    rel_tol: float = 1e-6,
    abs_tol: float = 0.0,
    order_sensitive: bool = False,
) -> tuple[bool, str]:
    """Compare two query results by value.

    Column names and order are ignored: each reference column must match a
    distinct generated column, and ``generated`` may have extra columns.
    Presentation is ignored too: a numeric column may be in other units (a
    power of 1,000 such as MWh to TWh, or a fraction as percent) and rounded
    to fewer decimals; a text column may be relabeled one-to-one (codes to
    names). The detail says what was allowed. Rows are compared as a
    multiset (duplicates count) unless ``order_sensitive``. Numbers match
    within ``rel_tol``/``abs_tol``; NULLs match NULLs. A result the runner cut
    short (``attrs["truncated"]``) never matches.

    Returns ``(passed, detail)``.
    """
    if generated.attrs.get("truncated") or reference.attrs.get("truncated"):
        # A capped result is a prefix: equal prefixes say nothing about the rest.
        return False, "a result was cut short at the size limit, so the values can't be compared"
    if len(generated) != len(reference):
        return False, f"reference has {len(reference)} rows, generated has {len(generated)}"
    if generated.shape[1] < reference.shape[1]:
        return False, (
            f"reference has {reference.shape[1]} columns, generated has {generated.shape[1]}"
        )
    ref_names = [str(c) for c in reference.columns]
    gen_names = [str(c) for c in generated.columns]
    ref_cols = _columns(reference)
    gen_cols = _columns(generated)
    first = ""
    mappings = _match_columns(ref_cols, gen_cols, ref_names, gen_names, rel_tol, abs_tol)
    for matched in islice(mappings, _MAX_MAPPINGS):
        problem = ""
        if isinstance(matched, str):
            # Pair columns by name, else position, to show where the values differ.
            problem = matched
            lower = [name.lower() for name in gen_names]
            matched = [
                (lower.index(name.lower()) if name.lower() in lower else i, _Fit(abs_tol=abs_tol))
                for i, name in enumerate(ref_names)
            ]
        diff = _row_difference(ref_cols, gen_cols, matched, rel_tol, order_sensitive)
        if not problem and not diff:
            detail = f"{len(reference)} rows x {reference.shape[1]} columns match"
            notes = [
                f"{name}: {fit.note()}"
                for name, (_, fit) in zip(ref_names, matched, strict=True)
                if fit.note()
            ]
            return True, f"{detail} ({'; '.join(notes)})" if notes else detail
        # Report the preferred mapping's difference.
        first = first or "; ".join(filter(None, [problem, diff]))
    return False, first
