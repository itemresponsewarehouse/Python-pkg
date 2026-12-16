"""Recipes: list, describe and verify tables IRW may not host.

Offline: IRW_RECIPES_BASE points at tests/data/recipes, a synthetic source
with invented data. toy_ab.csv there is the CSV the R package's irw_build()
wrote for it, so the hash check runs against real R output.
"""

import os
import shutil

import pandas as pd
import pytest

import irw
from irw.operations import recipes as R

DATA = os.path.join(os.path.dirname(__file__), "data", "recipes")


@pytest.fixture(autouse=True)
def local_recipes(monkeypatch):
    monkeypatch.setenv("IRW_RECIPES_BASE", DATA)
    monkeypatch.setattr(R, "_RECIPES", {})


def test_recipes_lists_the_manifest_with_numeric_counts():
    m = irw.recipes()
    assert list(m["table"]) == ["toy_ab", "toy_c"]
    assert m["n_responses"].tolist() == [8, 4]
    assert m["raw_dir"].tolist() == ["raw/toy", "raw/toy"]


def test_a_manifest_missing_columns_is_refused(tmp_path, monkeypatch):
    (tmp_path / "manifest.csv").write_text('"table","recipe"\n"x","x.R"\n')
    monkeypatch.setenv("IRW_RECIPES_BASE", str(tmp_path))
    with pytest.raises(RuntimeError, match="expected columns"):
        irw.recipes()


def test_an_older_manifest_without_resp_columns_still_reads(tmp_path, monkeypatch):
    m = pd.read_csv(os.path.join(DATA, "manifest.csv"), dtype=str)
    m.drop(columns=["resp_sum", "resp_na", "raw_dir"]).to_csv(tmp_path / "manifest.csv", index=False)
    monkeypatch.setenv("IRW_RECIPES_BASE", str(tmp_path))
    checks = irw.verify("toy_ab", os.path.join(DATA, "toy_ab.csv"))
    assert list(checks["check"]) == ["rows", "ids", "items", "sha256"]
    assert checks.attrs["matched"]


def test_unknown_name_points_at_recipes():
    with pytest.raises(KeyError, match="not a recipe table"):
        irw.recipe_info("nope")
    with pytest.raises(KeyError, match="Did you mean 'toy_ab'"):
        irw.recipe_info("TOY_AB")


def test_recipe_info_prints_the_r_command(capsys):
    row = irw.recipe_info("toy_ab")
    assert row["table"] == "toy_ab"
    assert 'irw::irw_build("toy_ab")' in capsys.readouterr().out


def test_verify_the_csv_r_wrote_checks_counts_and_hash():
    checks = irw.verify("toy_ab", os.path.join(DATA, "toy_ab.csv"))
    assert checks.attrs["matched"]
    assert list(checks["check"]) == ["rows", "ids", "items", "resp_sum", "resp_na", "sha256"]


def test_verify_a_data_frame_checks_counts_only(capsys):
    df = pd.read_csv(os.path.join(DATA, "toy_ab.csv"))
    checks = irw.verify("toy_ab", df.iloc[::-1])
    assert checks.attrs["matched"]
    assert "sha256" not in set(checks["check"])
    assert "hash not checked" in capsys.readouterr().out


def test_verify_catches_a_changed_value():
    df = pd.read_csv(os.path.join(DATA, "toy_ab.csv"))
    df.loc[0, "resp"] = 9
    checks = irw.verify("toy_ab", df)
    assert not checks.attrs["matched"]
    assert not checks.set_index("check").loc["resp_sum", "ok"]


def test_verify_an_edited_file_fails_the_hash(tmp_path):
    path = tmp_path / "toy_ab.csv"
    shutil.copy(os.path.join(DATA, "toy_ab.csv"), path)
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))  # same table, other line ends
    checks = irw.verify("toy_ab", str(path))
    assert not checks.attrs["matched"]
    assert checks.set_index("check")["ok"].drop("sha256").all()


def test_verify_keeps_leading_zero_ids_distinct(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text('"id","item","resp"\n"01","a",1\n"1","a",1\n"_z","a",\n"B_1","b",1\n'
                    '"01","b",1\n"1","b",1\n"_z","b",1\n"B_1","a",0\n')
    checks = irw.verify("toy_ab", str(path)).set_index("check")
    assert checks.loc["ids", "got"] == "4"
    assert checks.loc["resp_na", "got"] == "1"


def test_fetch_message_names_the_r_build():
    msg = R.fetch_message("toy_ab")
    assert 'irw::irw_build("toy_ab")' in msg
    assert "test fixture" in msg
    assert R.is_recipe_table("toy_ab")
    assert not R.is_recipe_table("environment_ltm")


def test_an_unreachable_list_never_breaks_a_not_found(monkeypatch):
    monkeypatch.setenv("IRW_RECIPES_BASE", "/no/such/folder")
    assert not R.is_recipe_table("toy_ab")


def test_fetch_raises_for_a_recipe_table(monkeypatch):
    import importlib
    F = importlib.import_module("irw.operations.fetch")
    monkeypatch.setattr(F, "shard_first", lambda ds, name: ds)
    monkeypatch.setattr(F, "_search_datasets", lambda ds, load, on_miss=None: (None, None, None))
    with pytest.raises(irw.IRWRecipeTable, match="irw_build"):
        F._fetch_one_table([object()], "toy_ab", dedup=False)


def test_pinning_a_ref_changes_the_url(monkeypatch):
    monkeypatch.delenv("IRW_RECIPES_BASE")
    monkeypatch.setenv("IRW_RECIPES_REF", "abc123")
    assert R.recipes_base() == "https://raw.githubusercontent.com/ben-domingue/irw/abc123/recipes/"
