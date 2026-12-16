"""Recipes: tables IRW may link to but not redistribute.

Some sources are free to download but carry no licence, or ask that their files
not be posted elsewhere. For these the ``irw`` repository keeps a recipe -- an
R script, ``recipes/<source>.R`` -- that builds the IRW-format table from the
user's own download, and a fingerprint of IRW's copy in
``recipes/manifest.csv``.

Python does not build these tables: the recipes are R, and porting each one
would double the maintenance. Python lists the recipes and checks a table a
user built with R (the R package's ``irw_build()``, or the script itself).

The check compares counts -- rows, participants, items, the sum and number of
missing values of ``resp`` -- which catch almost every real difference. The
SHA-256 in the manifest is of the CSV that R's ``write.csv`` writes, which
Python cannot reproduce byte for byte from a data frame (R's number formatting,
quoting and sort). It can hash a file, though, so given the CSV a recipe wrote
it checks the hash too.

The manifest is downloaded once per session, like the version manifest. No
data is shipped or cached.
"""

from __future__ import annotations

import csv
import hashlib
import io
import os
import urllib.error
import urllib.request
from typing import Dict, Optional, Union

import pandas as pd

#: The default: the tip of the default branch. Overridden by
#: ``IRW_RECIPES_BASE`` (a URL or a local folder holding ``manifest.csv``), or
#: pinned to a commit by ``IRW_RECIPES_REF``. (Written as the full URL so the
#: branch name is not a bare string literal: tests/test_source_alias.py.)
_DEFAULT_BASE = "https://raw.githubusercontent.com/ben-domingue/irw/main/recipes/"

COLUMNS = (
    "table", "recipe", "source_title", "source_url", "access", "why_not_hosted",
    "you_need", "n_responses", "n_participants", "n_items", "sha256", "verified",
)

_COUNT_COLUMNS = ("n_responses", "n_participants", "n_items", "resp_sum", "resp_na")

#: Session cache, keyed by where the manifest was read from.
_RECIPES: Dict[str, pd.DataFrame] = {}


class IRWRecipeTable(LookupError):
    """Raised by ``fetch()`` for a table IRW may not host: build it from its recipe."""


def recipes_base() -> str:
    """Where ``manifest.csv`` is read from, ending in a separator."""
    base = os.environ.get("IRW_RECIPES_BASE", "").strip()
    if base:
        return base if base.endswith(("/", os.sep)) else base + "/"
    ref = os.environ.get("IRW_RECIPES_REF", "").strip()
    if not ref:
        return _DEFAULT_BASE
    return f"https://raw.githubusercontent.com/ben-domingue/irw/{ref}/recipes/"


def _read(file: str) -> str:
    src = recipes_base() + file
    if "://" not in src:
        with open(src, encoding="utf-8") as fh:
            return fh.read()
    try:
        with urllib.request.urlopen(src, timeout=30) as response:
            return response.read().decode("utf-8")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(
            f"Could not download\n  {src}\n({exc}). Check your internet "
            "connection and try again."
        ) from exc


def recipes(refresh: bool = False) -> pd.DataFrame:
    """The tables that can be built from a recipe, one row per table."""
    key = recipes_base()
    if not refresh and key in _RECIPES:
        return _RECIPES[key]
    rows = list(csv.DictReader(io.StringIO(_read("manifest.csv"))))
    frame = pd.DataFrame(rows, dtype="object")
    missing = [c for c in COLUMNS if c not in frame.columns]
    if missing:
        raise RuntimeError(
            "The recipe list does not have the expected columns (missing: "
            f"{', '.join(missing)}). This package may be out of date; please "
            "report it at https://github.com/itemresponsewarehouse/Python-pkg/issues"
        )
    # resp_sum, resp_na and raw_dir were added after the first manifest.
    for col in ("resp_sum", "resp_na", "raw_dir"):
        if col not in frame.columns:
            frame[col] = None
    for col in _COUNT_COLUMNS:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    _RECIPES[key] = frame
    return frame


def recipe_row(name: str) -> dict:
    """The manifest row for ``name``; raises ``KeyError`` if it is not a recipe table."""
    frame = recipes()
    hit = frame[frame["table"] == name]
    if hit.empty:
        near = frame.loc[frame["table"].str.lower() == str(name).lower(), "table"].tolist()
        hint = f" Did you mean '{near[0]}'?" if near else ""
        raise KeyError(f"'{name}' is not a recipe table.{hint} See irw.recipes() for the list.")
    return hit.iloc[0].to_dict()


def is_recipe_table(name: str) -> bool:
    """Whether ``name`` is a recipe table; False whenever the list cannot be read."""
    try:
        return name in set(recipes()["table"])
    except Exception:
        return False


def fetch_message(name: str) -> str:
    """What ``fetch()`` says about a recipe table."""
    row = recipe_row(name)
    return (
        f"'{name}' is not on Redivis: IRW may link to its source but not repost "
        f"it ({row['why_not_hosted']}). Build it in R with the irw package:\n"
        f"  irw::irw_build(\"{name}\")\n"
        f"What you need: {row['you_need']}\n"
        f"Then check it here with irw.verify(\"{name}\", \"{name}.csv\"). "
        f"See irw.recipe_info(\"{name}\")."
    )


def _fmt(x) -> str:
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return "?"
    return f"{int(x):,}" if float(x).is_integer() else f"{x:,}"


def recipe_info(name: str) -> dict:
    """Print where a recipe table's data comes from and how to build it."""
    row = recipe_row(name)
    print(
        f"Table:        {row['table']}\n"
        f"Source:       {row['source_title']}\n"
        f"              {row['source_url']}\n"
        f"Access:       {row['access']}\n"
        f"Not hosted:   {row['why_not_hosted']}\n"
        f"You need:     {row['you_need']}\n"
        f"IRW's copy:   {_fmt(row['n_responses'])} responses, "
        f"{_fmt(row['n_participants'])} participants, {_fmt(row['n_items'])} items\n"
        f"Fingerprint:  sha256 {row['sha256']} (checked {row['verified']})\n"
        f"Recipe:       {recipes_base()}{row['recipe']}\n"
        f"Build it (R): irw::irw_build(\"{row['table']}\")"
    )
    return row


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _summary(df: pd.DataFrame) -> Dict[str, float]:
    for col in ("id", "item", "resp"):
        if col not in df.columns:
            raise KeyError(f"The table has no '{col}' column.")
    resp = pd.to_numeric(df["resp"], errors="coerce")
    return {
        "rows": len(df),
        "ids": df["id"].nunique(dropna=False),
        "items": df["item"].nunique(dropna=False),
        "resp_sum": float(resp.sum(skipna=True)),
        "resp_na": int(resp.isna().sum()),
    }


def verify(name: str, path_or_df: Union[str, "os.PathLike[str]", pd.DataFrame]) -> pd.DataFrame:
    """Check a table built from a recipe against IRW's copy.

    Parameters
    ----------
    name : str
        A table listed by ``recipes()``.
    path_or_df : str, path or pandas.DataFrame
        The CSV file the recipe wrote, or a data frame. A file is hashed as it
        is, so it must be the recipe's own output, unedited; a data frame is
        checked on counts only (see the module docstring).

    Returns
    -------
    pandas.DataFrame
        One row per check (``check``, ``expected``, ``got``, ``ok``).
        ``.attrs["matched"]`` is True when every check passed. The checks are
        also printed.
    """
    row = recipe_row(name)
    sha: Optional[str] = None
    if isinstance(path_or_df, pd.DataFrame):
        got = _summary(path_or_df)
    else:
        path = os.fspath(path_or_df)
        if not os.path.exists(path):
            raise FileNotFoundError(path)
        sha = _sha256_file(path)
        # id and item as text: "01" and "1" are two participants.
        df = pd.read_csv(path, dtype={"id": str, "item": str}, keep_default_na=False,
                         na_values={"resp": [""]})
        got = _summary(df)

    expected = {
        "rows": row["n_responses"], "ids": row["n_participants"], "items": row["n_items"],
        "resp_sum": row["resp_sum"], "resp_na": row["resp_na"],
    }
    records = []
    for key, want in expected.items():
        if want is None or pd.isna(want):
            continue
        records.append({"check": key, "expected": _fmt(want), "got": _fmt(got[key]),
                        "ok": abs(float(got[key]) - float(want)) <= 1e-8 * max(1.0, abs(float(want)))})
    if sha is not None:
        records.append({"check": "sha256", "expected": row["sha256"], "got": sha,
                        "ok": sha == row["sha256"]})
    checks = pd.DataFrame(records, columns=["check", "expected", "got", "ok"])
    matched = bool(checks["ok"].all())
    checks.attrs["matched"] = matched

    for rec in records:
        print(f"  {rec['check']:<8} {'ok      ' if rec['ok'] else 'MISMATCH'}  {rec['got']}")
    if matched and sha is None:
        print(f"{name}: every count matches IRW's copy (hash not checked; pass the "
              "CSV the recipe wrote to check it).")
    elif matched:
        print(f"{name}: identical to IRW's copy.")
    else:
        print(f"{name}: differs from IRW's copy.")
    return checks
