"""Table-level metadata utilities for every IRW table source.

Each source (core, nom, sim, comp) has its own metadata and bibliography tables
in irw_meta, and core and nom also have a tags table -- see SOURCE_META_TABLES
in config.py. Cache keys for core are the bare kind ("metadata", "tags", ...);
every other source's key carries the source, so the four never share a frame.
"""

from typing import Any, Dict, List

import pandas as pd
from ...config import (
    COLLECTION_SOURCES,
    META_REF,
    META_TABLES,
    SOURCE_META_TABLES,
    SOURCES,
    TAG_SOURCES,
)
from .cache import metadata_cache
from .datasets import (
    _cache_version,
    _dataset_table_list,
    _dataset_version_tag,
    _datasets_cache_key,
    _datasets_version_tag,
    _init_comp_dataset,
    _init_dataset,
    _init_main_datasets,
    _init_nom_dataset,
    _init_conj_datasets,
    _init_rank_datasets,
    _init_sim_dataset,
    _main_datasets_cache_key,
)
from .pins import _pins_fingerprint


def _check_source(source: str) -> Dict[str, str]:
    """The metadata table names for `source`, or ValueError for an unknown one.

    `source` is expected canonical: api.py and mcp.py resolve the alias
    spellings before anything here sees one (#138), so the message lists
    SOURCES and nothing else.
    """
    if source not in SOURCES:
        raise ValueError(
            f"Unknown source '{source}'. Must be one of: "
            + ", ".join(f"'{s}'" for s in SOURCES)
        )
    if source not in SOURCE_META_TABLES:
        # A registered source with nothing in irw_meta. Refuse rather than
        # answer with another source's rows.
        raise ValueError(
            f"Metadata and bibliography are not available for source '{source}' yet: they are "
            f"not published to irw_meta. list_tables(source='{source}') and "
            f"fetch(..., source='{source}') work."
        )
    return SOURCE_META_TABLES[source]


def _meta_table(source: str, kind: str) -> str:
    """The irw_meta table holding `kind` ("metadata"/"biblio") for `source`."""
    tables = _check_source(source)
    if kind not in tables:
        raise ValueError(
            f"{kind} is not available for source '{source}' yet: it is not published "
            f"to irw_meta. list_tables(source='{source}') and fetch(..., source='{source}') work."
        )
    return tables[kind]


def _check_tag_source(source: str) -> None:
    """Refuse a source that has no tags table (Rpkg's .irw_tags_for_source)."""
    _check_source(source)
    if source not in TAG_SOURCES:
        raise ValueError(
            f"Tags are not available for source='{source}'. Tagged sources: "
            + ", ".join(f"'{s}'" for s in TAG_SOURCES) + "."
        )


def _check_collection_source(source: str) -> None:
    """Refuse a source that has no collections (Rpkg's .irw_collection_sources)."""
    _check_source(source)
    if source not in COLLECTION_SOURCES:
        raise ValueError(
            "`collection` is only available for source in "
            + ", ".join(f"'{s}'" for s in COLLECTION_SOURCES) + "."
        )


def _meta_cache_key(kind: str, source: str) -> str:
    """Cache key for one metadata frame. Core keeps its historical bare keys."""
    return kind if source == "core" else f"{kind}:{source}"


def _source_datasets(source: str) -> List[Any]:
    """The Redivis dataset handles whose tables make up `source`."""
    if source == "cov":
        from .datasets import _init_cov_dataset
        return [_init_cov_dataset()]
    _check_source(source)
    if source == "core":
        return _init_main_datasets()
    if source == "nom":
        return [_init_nom_dataset()]
    if source == "sim":
        return [_init_sim_dataset()]
    if source == "conj":
        return _init_conj_datasets()
    if source == "rank":
        return _init_rank_datasets()
    if source == "comp":
        return [_init_comp_dataset()]
    # Unreachable while _check_source() guards SOURCES; kept explicit so a new
    # source can never fall through to the competitions dataset again.
    raise ValueError(f"No dataset configured for source '{source}'.")


def _get_meta_dataset() -> Any:
    """Get the IRW metadata dataset object.

    The handle is cached for the life of the process, which is fine: it is a
    handle, not data. What must not be trusted is the `properties` frozen on
    it at `.get()` time -- see `_dataset_version_tag`, which is how every
    caller below resolves the current version.
    """
    # Opened through `_init_dataset` so a session version pin applies, and
    # keyed on the pin so a pinned handle is a different object from the
    # current one (`properties` never refetches, so sharing would be wrong).
    cache_key = "meta_dataset" + _pins_fingerprint([META_REF])
    cached_dataset = metadata_cache.get(cache_key)
    if cached_dataset is not None:
        return cached_dataset

    dataset = _init_dataset(*META_REF)

    metadata_cache.set(cache_key, dataset)
    return dataset


def _known_table_names(source: str = "core") -> set[str]:
    """Lowercased names this client considers to exist, for one source.

    For core that is what the published metadata and bibliography list: since
    ben-domingue/irw#3127 the metadata is the authority, and asking the
    warehouses instead costs a `get()` plus a `list_tables()` per shard. Both
    frames are consulted because they are published from the same pipeline run
    but are not guaranteed to agree, and a name in either one is a name a user
    can reasonably ask about.

    Other sources still enumerate their dataset, which is where the ruling was
    scoped.
    """
    if source != "core":
        return _get_existing_tables(source)

    names: set[str] = set()
    for frame in (get_metadata_table("core"), get_biblio_table("core")):
        if "table" in getattr(frame, "columns", ()):
            names.update(
                str(value).strip().lower()
                for value in frame["table"]
                if value is not None and value == value and str(value).strip()
            )
    return names


def _get_existing_tables(source: str = "core") -> set[str]:
    """Get set of existing table names, lowercased, for one source.

    Keyed on the source's current version tags: this set is what filters
    every non-core metadata frame down to tables that still exist, so if it
    cannot notice a release then neither can they (issue #51). core no longer
    goes through here -- see `_known_table_names`.
    """
    ds_list = _source_datasets(source)
    if source == "core":
        cache_key = "existing_tables:" + _main_datasets_cache_key()
    else:
        cache_key = f"existing_tables:{source}:" + _datasets_cache_key(ds_list)
    version = _cache_version(_datasets_version_tag(ds_list))
    cached_tables = metadata_cache.get(cache_key, version)
    if cached_tables is not None:
        return cached_tables

    existing_tables = set()
    for ds in ds_list:
        for tbl in _dataset_table_list(ds):
            existing_tables.add(tbl.name.lower())

    metadata_cache.set(cache_key, existing_tables, version)
    return existing_tables


def get_metadata_table(source: str = "core") -> pd.DataFrame:
    """
    Get the IRW metadata table (precomputed stats for each table).

    Parameters
    ----------
    source : str, default "core"
        Table source: "core", "nom", "sim", "comp", "conj" or "rank". Each has its
        own columns; conj's are design counts and design facts per experiment,
        rank's the counts and design record per rankings table.

    Returns
    -------
    pd.DataFrame
        Metadata information for the source's tables.
    """
    table_name = _meta_table(source, "metadata")
    cache_key = _meta_cache_key("metadata", source)
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))
    
    # Check cache
    cached_data = metadata_cache.get(cache_key, latest_version_tag)
    if cached_data is not None:
        return cached_data
    
    # Fetch new data
    table = dataset.table(table_name)
    metadata_df = table.to_pandas_dataframe()
    
    # Cache the result
    metadata_cache.set(cache_key, metadata_df, latest_version_tag)
    
    return metadata_df


def get_tags_table(source: str = "core") -> pd.DataFrame:
    """
    Get the IRW tags table (measurement information for each table).

    Parameters
    ----------
    source : str, default "core"
        Table source. Only "core" and "nom" are tagged; "sim" and "comp" have
        no tags by design and raise ValueError rather than return an empty
        frame.

    Returns
    -------
    pd.DataFrame
        Tags information for the source's tables.
    """
    _check_tag_source(source)
    table_name = SOURCE_META_TABLES[source]["tags"]
    cache_key = _meta_cache_key("tags", source)
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))
    
    # Check cache
    cached_data = metadata_cache.get(cache_key, latest_version_tag)
    if cached_data is not None:
        return cached_data
    
    # Fetch tags table
    table = dataset.table(table_name)
    tags_df = table.to_pandas_dataframe()
    
    # Clean the data
    tags_df = tags_df.replace("NA", pd.NA)
    
    # core's rows stand as published: the metadata is the authority for which
    # core tables exist (ben-domingue/irw#3127). Other sources keep the
    # intersection, which is where the ruling was scoped.
    if source != "core":
        existing_tables = _get_existing_tables(source)
        tags_df["table_lower"] = tags_df["table"].str.lower()
        tags_df = tags_df[tags_df["table_lower"].isin(existing_tables)].copy()
        tags_df.drop("table_lower", axis=1, inplace=True)
    
    # Cache the result
    metadata_cache.set(cache_key, tags_df, latest_version_tag)
    
    return tags_df


def _merge_on_table(left: pd.DataFrame, right: pd.DataFrame) -> pd.DataFrame:
    """Left-join `right` onto `left` by table name, ignoring case.

    The metadata, tags and biblio tables do not agree on the case of a name:
    against live irw_meta, an exact join on `table` dropped the tags of 308
    core tables and the bibliography of 30. `left` keeps its own `table`
    column; `right`'s is dropped so no `table_x`/`table_y` pair appears.
    """
    if "table" not in right.columns:
        return left
    right = right.copy()
    right["_table_key"] = right["table"].astype(str).str.lower()
    right = right.drop(columns=["table"]).drop_duplicates(subset=["_table_key"])
    left = left.copy()
    left["_table_key"] = left["table"].astype(str).str.lower()
    merged = left.merge(right, on="_table_key", how="left")
    return merged.drop(columns=["_table_key"])


def get_collections_table() -> pd.DataFrame:
    """
    Get the IRW collections registry: one row per collection.

    Note this table has NO `table` column, so unlike every other metadata table
    here it is deliberately NOT filtered to existing tables -- doing so would
    empty it.

    Returns
    -------
    pd.DataFrame
        Columns: collection, label, kind, definition, rule, coverage, basis,
        n_tables, maintainer, added.
    """
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))

    cached_data = metadata_cache.get("collections", latest_version_tag)
    if cached_data is not None:
        return cached_data

    table = dataset.table(META_TABLES["collections"])
    df = table.to_pandas_dataframe()
    df = df.replace("NA", pd.NA)
    if "n_tables" in df.columns:
        df["n_tables"] = pd.to_numeric(df["n_tables"], errors="coerce").astype("Int64")

    metadata_cache.set("collections", df, latest_version_tag)
    return df


def get_collection_members_table() -> pd.DataFrame:
    """
    Get IRW collection membership: one row per (table, collection) pair.

    Long format -- `table` repeats, by design, because a table can belong to
    many collections at once. Rows stand as published (ben-domingue/irw#3127).

    Returns
    -------
    pd.DataFrame
        Columns: table, collection, basis.
    """
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))

    cached_data = metadata_cache.get("collection_members", latest_version_tag)
    if cached_data is not None:
        return cached_data

    table = dataset.table(META_TABLES["collection_members"])
    df = table.to_pandas_dataframe()

    metadata_cache.set("collection_members", df, latest_version_tag)
    return df


RECIPE_MEMBER_COLUMNS = ("table", "collection", "basis")


def get_recipe_collection_members_table() -> pd.DataFrame:
    """
    Get the collection memberships of build-it-yourself (recipe) tables.

    Same columns as :func:`get_collection_members_table`, one row per
    (table, collection). These tables are not on Redivis -- they are built from
    a recipe with ``irw::irw_build()`` in R -- so they are published in their
    own irw_meta table (ben-domingue/irw#3956) and never in
    ``collection_members``, which every installed client returns as is.

    An irw_meta version without the table (any before #3956, or a pinned older
    one) returns an empty frame: that is an expected state, meaning "no recipe
    members". A read that fails still raises.

    Returns
    -------
    pd.DataFrame
        Columns: table, collection, basis (all text).
    """
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))

    cached_data = metadata_cache.get("recipe_collection_members", latest_version_tag)
    if cached_data is not None:
        return cached_data

    name = META_TABLES["recipe_collection_members"]
    # Ask the listing rather than catching a failed read, as for
    # covariate_labels: absence is expected, a read error is not.
    present = {
        (getattr(t, "name", "") or "").lower() for t in _dataset_table_list(dataset)
    }
    if name.lower() in present:
        df = dataset.table(name).to_pandas_dataframe()
        for col in RECIPE_MEMBER_COLUMNS:
            if col not in df.columns:
                df[col] = pd.NA
        df = df.loc[:, list(RECIPE_MEMBER_COLUMNS)].astype("string")
    else:
        df = pd.DataFrame({c: pd.Series(dtype="string") for c in RECIPE_MEMBER_COLUMNS})

    metadata_cache.set("recipe_collection_members", df, latest_version_tag)
    return df


COVARIATE_LABEL_COLUMNS = ("table", "covariate", "code", "label")


class CovariateLabelsUnavailable(LookupError):
    """The irw_meta version in use has no ``covariate_labels`` table.

    Raised rather than returning an empty frame: "this irw_meta has no label
    table" and "this IRW table has no labelled covariates" are different
    answers, and an empty frame would give the first as the second.
    """


def get_covariate_labels_table() -> pd.DataFrame:
    """
    Get the IRW covariate value labels: one row per (table, covariate, code).

    Every column is text. ``code`` is the shipped value written as text (a
    shipped 1.0 is ``"1"``); ``label`` is the source's own wording, or the
    literal ``[institution name withheld]``. Not filtered to live tables: the
    rows describe columns of tables, and a caller always asks about one table.

    Raises
    ------
    CovariateLabelsUnavailable
        If the irw_meta version in use (the latest, or a pinned one) has no
        ``covariate_labels`` table -- it first shipped with ben-domingue/irw#1775.
    """
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))

    cached_data = metadata_cache.get("covariate_labels", latest_version_tag)
    if cached_data is not None:
        return cached_data

    name = META_TABLES["covariate_labels"]
    # Ask the listing rather than catching a failed read: absence is an
    # expected state (any irw_meta before #1775), and a read error must keep
    # meaning "the read failed", not "there are no labels".
    present = {
        (getattr(t, "name", "") or "").lower() for t in _dataset_table_list(dataset)
    }
    if name.lower() not in present:
        raise CovariateLabelsUnavailable(
            f"This version of irw_meta ({_dataset_version_tag(dataset) or 'unknown version'}) "
            f"has no `{name}` table, so covariate value labels are not "
            "available. The table is new (ben-domingue/irw#1775): older irw_meta "
            "versions do not carry it, so a session pinned to one with "
            "irw.use_version() cannot decode covariates."
        )

    df = dataset.table(name).to_pandas_dataframe()
    for col in COVARIATE_LABEL_COLUMNS:
        if col not in df.columns:
            raise CovariateLabelsUnavailable(
                f"irw_meta's `{name}` table has no `{col}` column; expected "
                f"{', '.join(COVARIATE_LABEL_COLUMNS)}."
            )
    df = df.loc[:, list(COVARIATE_LABEL_COLUMNS)].astype("string")

    metadata_cache.set("covariate_labels", df, latest_version_tag)
    return df


def get_biblio_table(source: str = "core") -> pd.DataFrame:
    """
    Get the IRW bibliography table (bibliography info for each table).

    Parameters
    ----------
    source : str, default "core"
        Table source: "core", "nom", "sim", "comp", "conj" or "rank".

    Returns
    -------
    pd.DataFrame
        Bibliography information for the source's tables.
    """
    table_name = _meta_table(source, "biblio")
    cache_key = _meta_cache_key("biblio", source)
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))
    
    # Check cache
    cached_data = metadata_cache.get(cache_key, latest_version_tag)
    if cached_data is not None:
        return cached_data
    
    # Fetch biblio table
    table = dataset.table(table_name)
    biblio_df = table.to_pandas_dataframe()
    
    # As for tags: core stands as published, other sources stay filtered.
    if source != "core":
        existing_tables = _get_existing_tables(source)
        biblio_df["table_lower"] = biblio_df["table"].str.lower()
        biblio_df = biblio_df[biblio_df["table_lower"].isin(existing_tables)].copy()
        biblio_df.drop("table_lower", axis=1, inplace=True)
    
    # Cache the result
    metadata_cache.set(cache_key, biblio_df, latest_version_tag)
    
    return biblio_df
    
def _table_info(source: str = "core") -> pd.DataFrame:
    """
    Internal function to get comprehensive information about all tables in a source.
    
    Returns a DataFrame with statistics, tags (for a tagged source), and
    bibliography information for all tables in the source.
    
    Uses cached individual tables (metadata, tags, biblio) which are already
    cached with version checking. The combined result is also cached.

    Parameters
    ----------
    source : str, default "core"
        Table source: "core", "nom", "sim" or "comp".
    
    Returns
    -------
    pandas.DataFrame
        Combined table information with columns from stats, tags, and biblio.
        Only a collection source (core) carries the `collections` column.
    """
    _check_source(source)
    cache_key = _meta_cache_key("combined_metadata", source)
    dataset = _get_meta_dataset()
    latest_version_tag = _cache_version(_dataset_version_tag(dataset))
    
    # Check if we have cached combined metadata with version check
    cached_combined = metadata_cache.get(cache_key, latest_version_tag)
    if cached_combined is not None:
        return cached_combined
    
    # Get stats, tags, and biblio metadata sources (these use cached versions)
    result = get_metadata_table(source)
    if source in TAG_SOURCES:
        result = _merge_on_table(result, get_tags_table(source))
    
    # Add all biblio fields
    biblio_df = get_biblio_table(source)
    if not biblio_df.empty:
        result = _merge_on_table(result, biblio_df)

    if source not in COLLECTION_SOURCES:
        # No `collections` column at all, rather than an all-empty one: an
        # empty list per row would let filter(collection=...) match nothing
        # and look like an answer. filter() refuses the argument up front.
        metadata_cache.set(cache_key, result, latest_version_tag)
        return result

    # Collections (issue #1633). collection_members is LONG -- a plain merge
    # would multiply rows per table. Group to a list first, then join one
    # column, so `collections` is list-valued and _apply_tag_filter handles it
    # unchanged (it already accepts list/tuple row values).
    try:
        members_df = get_collection_members_table()
    except Exception:
        members_df = pd.DataFrame(columns=["table", "collection"])
    if not members_df.empty:
        colls = (members_df.groupby("table")["collection"]
                 .apply(list).rename("collections"))
        result = result.merge(colls, left_on="table", right_index=True, how="left")
        result["collections"] = result["collections"].apply(
            lambda v: v if isinstance(v, list) else []
        )
    else:
        result["collections"] = [[] for _ in range(len(result))]

    # Cache the combined result with version checking
    metadata_cache.set(cache_key, result, latest_version_tag)
    
    return result