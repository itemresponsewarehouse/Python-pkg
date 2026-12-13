"""The respondent, task and profile levels of a conjoint table (twin of Rpkg's irw_conj_respondents() etc.)."""
import re

import pandas as pd

_OUTCOME = re.compile(r"^(choice|rating)(_.+)?$")
_KEYS = ["id", "task", "profile"]


def _check(df: pd.DataFrame) -> None:
    missing = [c for c in _KEYS if c not in df.columns]
    if missing:
        raise ValueError(f"Not a conjoint table: missing {', '.join(missing)}.")
    if df.duplicated(_KEYS).any():
        raise ValueError("Not a conjoint table: repeated id-task-profile rows.")


def _distinct(df: pd.DataFrame, keys, cols, unit: str) -> pd.DataFrame:
    """One row per key with `cols`, which must not vary within it."""
    out = df[keys + cols].drop_duplicates()
    if out.duplicated(keys).any():
        n = df.groupby(keys, dropna=False)[cols].nunique(dropna=False).max() if cols else []
        raise ValueError(f"Not constant within {unit}: {', '.join(c for c in cols if n[c] > 1)}.")
    return out.sort_values(keys, kind="stable").reset_index(drop=True)


def conj_respondents(df: pd.DataFrame) -> pd.DataFrame:
    """One row per respondent of a conjoint table: ``id`` and the ``cov_*`` columns.

    A conjoint table repeats a respondent's covariates on every profile row, so a
    summary computed on it weights each respondent by their number of rows. Use
    this first. Raises ``ValueError`` if a covariate varies within a respondent.

    Parameters
    ----------
    df : pandas.DataFrame
        A conjoint table, as returned by ``fetch(name, source="conj")``.
    """
    _check(df)
    return _distinct(df, ["id"], [c for c in df.columns if c.startswith("cov_")], "id")


def conj_tasks(df: pd.DataFrame) -> pd.DataFrame:
    """One row per task of a conjoint table: ``id``, ``task``, the ``trial_*`` columns and a summary.

    The summary columns are:

    - ``n_profiles``: profile rows in the task.
    - ``answered``: True if any outcome of the task was answered.
    - ``chosen`` (and ``chosen_<name>`` for each ``choice_<name>``): the number of
      the chosen profile, missing if none was chosen or the choice was not answered.
    - ``optout`` (and ``optout_<name>``): True if the respondent took the opt-out,
      False if they chose a profile, missing if the choice was not answered. It is
      the table's ``trial_optout`` (``trial_optout_<name>``) where there is one.
      Otherwise it is True when the choice was answered and no profile was chosen,
      which in some tables can also be a skipped task or another answer, such as
      "both"; see the table's processing notes.

    Raises ``ValueError`` if a ``trial_*`` column varies within a task.

    Parameters
    ----------
    df : pandas.DataFrame
        A conjoint table, as returned by ``fetch(name, source="conj")``.
    """
    _check(df)
    keys = ["id", "task"]
    out = _distinct(df, keys, [c for c in df.columns if c.startswith("trial_")], "task")
    outcomes = [c for c in df.columns if _OUTCOME.match(c)]
    new = df[keys].copy()
    new["n_profiles"] = 1
    new["answered"] = df[outcomes].notna().any(axis=1)
    agg = {"n_profiles": "sum", "answered": "any"}
    choices = [c for c in outcomes if c.startswith("choice")]
    for c in choices:
        v = pd.to_numeric(df[c])
        new["_n" + c] = v.notna()
        new["_s" + c] = v
        new["_p" + c] = df["profile"].where(v == 1)
        agg.update({"_n" + c: "any", "_s" + c: "sum", "_p" + c: "max"})
    s = new.groupby(keys, sort=False).agg(agg).reset_index()
    if any((s["_s" + c] > 1).any() for c in choices):
        raise ValueError("A task has more than one chosen profile.")
    for c in choices:
        suffix = c[len("choice"):]
        s["chosen" + suffix] = s["_p" + c].astype("Int64")
        s["optout" + suffix] = (s["_s" + c] == 0).astype("boolean").mask(~s["_n" + c])
    s = s[[c for c in s.columns if not c.startswith("_")]]
    out = out.merge(s, on=keys, how="left")
    for c in choices:
        suffix = c[len("choice"):]
        if "trial_optout" + suffix in out.columns:
            flag = pd.to_numeric(out["trial_optout" + suffix])
            out["optout" + suffix] = (flag == 1).astype("boolean").mask(flag.isna())
    return out


def conj_profiles(df: pd.DataFrame) -> pd.DataFrame:
    """The profile level of a conjoint table: every column except ``cov_*`` and ``trial_*``.

    That is ``id``, ``task``, ``profile``, the outcomes and the attributes.
    Joining :func:`conj_tasks` on ``id`` and ``task`` and :func:`conj_respondents`
    on ``id`` gives back the stored table.

    Parameters
    ----------
    df : pandas.DataFrame
        A conjoint table, as returned by ``fetch(name, source="conj")``.
    """
    _check(df)
    keep = [c for c in df.columns if not c.startswith(("cov_", "trial_"))]
    return df[keep].sort_values(_KEYS, kind="stable").reset_index(drop=True)
