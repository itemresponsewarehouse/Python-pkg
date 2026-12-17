"""
Simplified IRW API - all functions at module level.

Usage:
    import irw
    
    # Database operations
    irw.list_tables()
    irw.filter(construct_type="Affective/mental health")
    irw.info()  # Database info
    irw.info("agn_kay_2025")  # Table info
    
    # Table operations
    irw.fetch("agn_kay_2025")
    irw.itemtext("agn_kay_2025")
    irw.save_bibtex("agn_kay_2025")
    irw.download("agn_kay_2025")
    irw.long2resp(df)  # df is a DataFrame from fetch()
    irw.resp2long(wide)  # and back again

Every function with a `source=` argument names a data family: "core" (the
default, the response-data warehouses), "nom", "sim", "comp", "conj" or
"rank", as in R's irw_* functions and the site's `source =` column. "main" is
accepted wherever "core" is -- it was this package's own spelling until #138.
"""

from __future__ import annotations
import warnings
import datetime
from typing import Any, Mapping, Optional, Union, Dict, List, Literal, Tuple
import pandas as pd
from .config import SOURCES, normalize_source
from .utils.redivis import _init_main_datasets, _init_sim_dataset, _init_comp_dataset, _init_nom_dataset, _init_conj_datasets, _init_rank_datasets, _init_cov_dataset
from .utils.redivis.item_text import (
    _list_itemtext_tables, _itemtext_disclaimer, _itemtext_licence_notice,
    itemtext_licence as itemtext_licence,
)
from .utils.redivis.source_note import _source_note, disable_source_note as disable_source_note, aggregator_bibtex
from .utils.long2resp import long2resp as _long2resp
from .utils.long2resp import check_resp as check_resp, resp2long as resp2long
from .operations.fetch import fetch as _fetch
from .operations.table_sets import table_sets as _table_sets
from .operations.list_tables import list_tables as _list_tables, list_tables_basic
from .operations.info import info_all_families, info_for
from .operations.filter import filter_tables
from .operations.filter_info import get_filters as _get_filters_func, describe_filter as _describe_filter
from .operations.version import (
    version as _version,
    use_version as use_version,
    set_version as set_version,
    get_version as get_version,
    reset_version as reset_version,
)
from .operations.cache import (
    cache_dir as cache_dir,
    cache_info as cache_info,
    clear_cache as clear_cache,
    set_cache as set_cache,
)
from .operations.simulate import simdata as simdata, simdata_comp as simdata_comp
from .operations.simulate_diff import simu_diff as simu_diff
from .operations.validate import validate as validate
from .operations.merge import merge as merge
from .operations.recode import recode as recode, decode as decode
from .operations.imv import imv as imv
from .operations import recipes as _recipes
from .operations.covariates import covariates as covariates
from .operations.covariates import covariate_labels as covariate_labels
from .utils.redivis.table_metadata import (
    get_metadata_table as _get_metadata_table,
    get_collections_table as _get_collections_table,
    get_collection_members_table as _get_collection_members_table,
    get_recipe_collection_members_table as _get_recipe_collection_members_table,
)
from .utils.redivis.auth import has_credentials as _has_credentials
from .utils.table_helpers import (
    _get_table_info_dict,
    IRWTableNotFound,
    _get_table_itemtext,
    _format_table_info
)


def has_credentials() -> bool:
    """
    Whether irw can read from the warehouse without a browser login.

    The Redivis Python SDK authenticates every request, so this client needs an
    account even though IRW is public -- the R client reads public tables
    anonymously and ``irw_has_credentials()`` there answers the same question.
    Call this first in a script or CI job to skip work that would otherwise
    stop: with no credential and no terminal to log in from, an irw call raises
    ``IRWCredentialsUnavailable`` rather than waiting on a login nobody can
    complete.

    Returns
    -------
    bool
        True if a ``REDIVIS_API_TOKEN`` is set or a usable cached login is
        present.

    Notes
    -----
    This reports that a credential is PRESENT, not that Redivis will accept it:
    a True here and a 401 on the next call is possible. R has the same limit.

    Examples
    --------
    >>> import irw
    >>> if irw.has_credentials():
    ...     df = irw.fetch("frac20")
    """
    return _has_credentials()


def _get_datasets(source: str = "core"):
    """Get datasets for the given source.

    Normalises its own argument, so it is safe to call with a user-supplied
    spelling; every public function above also normalises, because they pass
    `source` on to code that compares it.
    """
    source = normalize_source(source)
    if source == "core":
        return _init_main_datasets()
    elif source == "sim":
        return [_init_sim_dataset()]
    elif source == "comp":
        return [_init_comp_dataset()]
    elif source == "nom":
        return [_init_nom_dataset()]
    elif source == "conj":
        return _init_conj_datasets()
    elif source == "rank":
        return _init_rank_datasets()
    elif source == "cov":
        return [_init_cov_dataset()]
    else:
        raise ValueError(
            f"Unknown source '{source}'. Must be one of: "
            + ", ".join(f"'{s}'" for s in SOURCES)
        )


def list_tables(source: str = "core", include_metadata: bool = False) -> pd.DataFrame:
    """
    List available IRW tables.
    
    Parameters
    ----------
    source : str, default "core"
        The data family. Options: "core", "sim", "comp", "nom"
    include_metadata : bool, default False
        If True and source="core", return enriched IRW metadata.
        If False, return basic Redivis properties.
        
    Returns
    -------
    pandas.DataFrame
        Table listing with metadata.
    """
    source = normalize_source(source)
    datasets = _get_datasets(source)
    if source == "core" and include_metadata:
        return _list_tables(datasets)
    else:
        return list_tables_basic(datasets)


def metadata(source: str = "core") -> pd.DataFrame:
    """
    The IRW metadata table for one source: one row per table.

    R's ``irw_metadata(source = )``. Each source has its own columns: core has
    response statistics, comp ``n_responses``/``n_actors``, and conj design
    counts and design facts per experiment (``n_respondents``, ``n_tasks``,
    ``n_profiles``, ``n_attributes``, ``outcomes``, ``n_optout_tasks``,
    ``country``, ``display_language``, ``label_language``, ``restrictions``,
    ``restrictions_note``, ``task_source``, ``profile_source``).
    cov has one row per matrix (table and ``group``): ``n_vars``, ``n_obs``,
    ``stat``, ``has_sd``, ``has_mean``, ``min_eigenvalue``, ``is_pd``,
    ``n_missing_cells`` and the matrix's record (``matrix_type``, ``missing``,
    ``population``, ``source_citation``, ``source_location``, ``via``,
    ``capture``, ``verified``, ``licence``, ``licence_source``, ``notes``).

    Parameters
    ----------
    source : str, default "core"
        The data family: "core", "nom", "sim", "comp", "conj" or "rank".
        For "rank" a row is one rankings table: the counts (``n_respondents``,
        ``n_rows``, ``n_tasks``, ``n_items``, ``max_resp``, ``n_duplicate_marks``,
        ``n_tied_ballots``: rankings with two items at one position, see
        ``rank_compress()``)
        and the design record (``method``, ``seats``, ``n_positions``,
        ``n_candidates``, ``n_ballots_cast``, ``n_ballots_with_marks``, ...).

    Returns
    -------
    pd.DataFrame

    Examples
    --------
    >>> import irw
    >>> conj = irw.metadata(source="conj")
    >>> conj[conj["country"] == "US"]
    >>> conj["domain"].str.split(";").explode().value_counts()  # topic tags
    """
    source = normalize_source(source)
    return _get_metadata_table(source)


def filter(*, source: str = "core", **kwargs) -> pd.Series:
    """
    Filter IRW tables based on metadata criteria.
    
    Parameters
    ----------
    source : str, default "core"
        The data family to filter. Options: "core", "nom", "sim", "comp",
        "conj", "rank", "cov". For "cov" the usable filter is `license`; a
        matrix's size, N, kind of correlation and is_pd are in
        metadata(source="cov").
        Tag filters need "core" or "nom"; `collection` needs "core"; "comp"
        takes only `n_responses`, `n_actors` and `license`; "conj" takes only
        `n_respondents`, `n_attributes`, `outcome`, `country`, `domain`,
        `choice_object`, `levels_labelled` and `license`. A filter the
        source cannot answer raises ValueError rather than matching nothing.
    **kwargs
        Filter parameters (n_responses, construct_type, etc.). See
        get_filters(source) for the names a source accepts.
        
    Returns
    -------
    pandas.Series
        Sorted Series of table names that match filters.

    Examples
    --------
    >>> import irw
    >>> irw.filter(source="nom", construct_type="Cognitive/educational")
    >>> irw.filter(source="comp", n_actors=[2, 10])
    """
    source = normalize_source(source)
    datasets = _get_datasets(source)
    return filter_tables(datasets, source=source, **kwargs)


def info(table_name: Optional[str] = None, source: Optional[str] = None, return_dict: bool = False) -> Union[None, Dict]:
    """
    Get information about the IRW database or a specific table.
    
    Parameters
    ----------
    table_name : str, optional
        If provided, returns info for that table. If None, returns database info.
    source : str, optional
        The data family: "core", "nom", "sim", "comp", "conj" or "rank". With
        no table_name, omitting it reports every family with totals across
        them, and naming one reports that family alone. A table is looked up
        in core unless a family is named; its family's own metadata columns
        and bibliography are shown (R's ``irw_info(table, source = )``).
    return_dict : bool, default False
        If True and table_name provided, returns dictionary instead of formatted string.
        
    Returns
    -------
    None, dict, or str
        Database info prints and returns None.
        Table info prints and returns None (unless return_dict=True, then returns dict).
    """
    if table_name is None and source is None:
        return info_all_families(_get_datasets)
    source = normalize_source("core" if source is None else source)
    if table_name is None:
        # Database info
        datasets = _get_datasets(source)
        title = {
            "core": "IRW Database Information",
            "sim": "IRW Simulation Database Information",
            "comp": "IRW Competition Database Information",
            "nom": "IRW Nominal Response Database Information",
            "conj": "IRW Conjoint Database Information",
            "rank": "IRW Rankings Database Information",
            "cov": "IRW Covariance Database Information",
        }.get(source, "IRW Database Information")
        return info_for(datasets, title=title)
    else:
        # Table info
        result = _get_table_info_dict(table_name, source)

        # An unknown table is an error, not an empty result. `{}` is falsy and
        # indistinguishable from a table that exists with nothing recorded, so a
        # typo came back looking like a fact about the corpus. R errors here, and
        # this is the last of the four divergences the review listed under R-23
        # that we can close on our side (ben-domingue/irw#3221).
        if not result:
            raise IRWTableNotFound(
                f"No table named {table_name!r} in source={source!r}. "
                "Check the spelling with irw.list_tables(), or irw.filter() to "
                "search the catalogue; names are case-sensitive as published."
            )
        
        formatted_message = _format_table_info(table_name, result)
        print(formatted_message)
        
        if return_dict:
            return result
        else:
            return None  # Already printed, don't return string


def fetch(
    table_name: Union[str, List[str]], 
    source: str = "core", 
    *, 
    dedup: bool = False,
    wide: bool = False,
    max_rows: Optional[int] = None,
    columns: Optional[List[str]] = None,
    cov_args: Optional[Dict[str, Any]] = None,
) -> Union[pd.DataFrame, Dict[str, Optional[pd.DataFrame]]]:
    """
    Fetch one or more IRW tables.
    
    Parameters
    ----------
    table_name : str or list of str
        Single table name or list of table names.
    source : str, default "core"
        The data family. Options: "core", "sim", "comp", "nom", "conj", "rank".
        For "rank" ``resp`` is a position as recorded; see ``rank_compress()``.
        "cov" fetches a core table and returns its item-by-item correlation or
        covariance matrix in the covariance-family layout, computed by
        ``cov_compute()`` with ``cov_args``; ``cov2matrix()`` makes it square.
    dedup : bool, default False
        Apply deduplication to responses.
    wide : bool, default False
        If True, automatically convert to wide-format response matrix using long2resp().
        Only works for single table fetch. For multiple tables, use long2resp() separately.
    max_rows : int, optional
        Return at most this many rows per table. The cap is pushed to Redivis,
        so only these rows are exported and charged against the account's
        export quota -- the reason to prefer it over slicing the result.
        These are the table's first ``max_rows`` rows in storage order, not a
        random sample, so they are not representative of the table.
    columns : list of str, optional
        Return only these output columns, in the requested order. Pushed to
        Redivis for ordinary reads; applied after deduplication or reshaping
        when those operations need additional input columns.
    cov_args : dict, optional
        With ``source="cov"``, keyword arguments for ``cov_compute()``:
        ``method`` ("pearson", "spearman", "kendall", "polychoric",
        "tetrachoric", or a function of your own), ``type`` ("cor" or "cov"),
        ``use`` and ``max_items``.
        
    Returns
    -------
    pandas.DataFrame or dict[str, pandas.DataFrame]
        Single table returns DataFrame, multiple return dict.
        If wide=True, returns wide-format response matrix instead of long format.

    Notes
    -----
    A whole-table download is kept on disk (see `cache_dir()`) and reused by
    later fetches, in this session or another, for as long as the table is
    unchanged on Redivis; the R package shares the same copies. A table that
    is already cached also serves ``max_rows`` and ``columns`` without an
    export. Switch this off with `set_cache(False)` or ``IRW_CACHE=0``.

    A table the IRW found through another collection, such as openESM, prints
    that collection's note and citation once per session per collection.
    Silence it with `disable_source_note()` or ``IRW_SOURCE_NOTE=0``.
    """
    # source="cov": a published matrix in irw_cov comes back as published; any
    # other name is a core table whose item matrix is computed (cov_compute()).
    # Derived matrices are never stored in the IRW (Ben, 2026-11-17).
    if source == "cov":
        if wide:
            raise ValueError('wide=True and source="cov" ask for two different things.')
        if max_rows is not None:
            raise ValueError('max_rows is not allowed with source="cov": it keeps the first rows in '
                             "stored order, not a sample, so a matrix computed from it is biased.")
        if cov_args is not None and not isinstance(cov_args, dict):
            raise ValueError('cov_args must be a dict, e.g. {"method": "polychoric"}.')
        from .utils.cov import cov_compute
        published = _cov_published_names()
        names = [table_name] if isinstance(table_name, str) else list(table_name)

        def one(name):
            if name in published:
                if cov_args:
                    warnings.warn(f"'{name}' is a published matrix; cov_args is ignored.",
                                  UserWarning, stacklevel=3)
                got = _fetch(_get_datasets("cov"), name)
                if got is not None:
                    _source_note([name], "cov")
                    from .utils.cov import order_rows, overlap_note
                    try:
                        meta = metadata("cov")
                    except Exception:   # never fail a fetch over metadata
                        meta = None
                    got = order_rows(got, meta, name)
                    overlap_note(name, meta)
                return got
            # Only id/item/resp are needed, so only they are exported -- unless
            # dedup, which groups on wave and date.
            got = fetch(name, "core", dedup=dedup, columns=None if dedup else ["id", "item", "resp"])
            return None if got is None else cov_compute(got, table=name, **(cov_args or {}))

        if isinstance(table_name, str):
            return one(table_name)
        return {name: one(name) for name in names}
    source = normalize_source(source)
    from .operations.fetch import _validate_pushdown

    max_rows, columns = _validate_pushdown(max_rows, columns)
    datasets = _get_datasets(source)
    if wide and max_rows is not None:
        # long2resp infers the response matrix from the rows it is given, so a
        # capped fetch yields a matrix of whoever happened to be in the first
        # max_rows rows -- usually a handful of ids with full response vectors
        # and nothing else. Useful as a shape check, misleading as data.
        warnings.warn(
            f"wide=True with max_rows={max_rows} reshapes only the first "
            f"{max_rows} rows, so the response matrix covers whichever ids "
            "appear in them rather than the table's respondents.",
            UserWarning,
            stacklevel=2,
        )
    if dedup and source == "rank":
        # A rankings table keeps duplicate marks as recorded (a candidate marked
        # at two positions is two rows with the same id and item); collapsing
        # them would be a counting rule, which is rank_compress()'s job.
        warnings.warn(
            "Deduplication skipped for source='rank': a rankings table keeps "
            "duplicate marks as recorded; see irw.rank_compress().",
            UserWarning,
            stacklevel=2,
        )
        dedup = False
    result = _fetch(
        datasets, table_name, dedup=dedup, max_rows=max_rows,
        columns=None if wide else columns
    )
    # Credit a table found through an intermediary such as openESM (#2421).
    # Never raises and is silent on any failure.
    if isinstance(result, pd.DataFrame):
        _source_note([table_name], source)
    elif isinstance(result, dict):
        _source_note([k for k, v in result.items() if v is not None], source)
    
    # Handle single DataFrame result
    if isinstance(result, pd.DataFrame):
        # If wide=True, convert to response matrix
        if wide:
            result = _long2resp(result, wave=None, id_density_threshold=0.1, agg_method="mean")
            return result if columns is None else result.loc[:, columns]
        return result
    
    # Handle dict of DataFrames
    elif isinstance(result, dict):
        out = {}
        for k, v in result.items():
            if v is not None:
                # If wide=True, convert each table
                if wide:
                    reshaped = _long2resp(v, wave=None, id_density_threshold=0.1, agg_method="mean")
                    out[k] = reshaped if columns is None else reshaped.loc[:, columns]
                else:
                    out[k] = v
            else:
                out[k] = None
        return out
    
    else:
        return result


def table_sets(
    table_name: str,
    source: str = "core",
    *,
    per_item: bool = False,
) -> Dict[str, object]:
    """
    Summarize the value sets of an IRW table without downloading it.

    Answers set and summary questions about a table -- which item codes it
    contains, which response values occur, how many rows each item has --
    with server-side aggregate queries rather than exporting the table. On a
    large table that is the difference between downloading every row and
    reading a few result rows: computing the item set of a 68-million-row
    table with fetch() exports all 68 million rows, while table_sets()
    returns in seconds and does not draw down the Redivis export quota.

    Parameters
    ----------
    table_name : str
        Name of a single IRW table.
    source : str, default "core"
        The data family. Options: "core", "sim", "comp", "nom", "conj", "rank".
        For "rank" ``resp`` is a position as recorded; see ``rank_compress()``.
    per_item : bool, default False
        If True, also return a per-item summary. One extra query; the result
        has one row per distinct item.

    Returns
    -------
    dict
        - ``table``: fully qualified Redivis reference the queries ran against.
        - ``n_rows``: total number of rows, missing responses included.
        - ``items``: sorted list of distinct ``item`` values, as strings, or
          None if the table has no ``item`` column.
        - ``resp``: sorted list of distinct ``resp`` values -- numbers when
          every value is numeric, strings otherwise, and always strings for
          ``source="nom"``. ``"NA"`` and empty strings are treated as missing
          and excluded, matching what fetch() produces. None if the table has
          no ``resp`` column.
        - ``per_item``: DataFrame with columns ``item``, ``n``, ``resp_min``,
          ``resp_max`` and ``n_resp_levels``, or None when
          ``per_item=False``. ``n`` counts rows with a non-missing response,
          so it can sum to less than ``n_rows``; ``resp_min``/``resp_max``
          are missing for an item with no numeric responses.

    Raises
    ------
    ValueError
        If the table does not exist, or its lookup fails on export quota,
        authentication, or an invalid table.
    RuntimeError
        If one of the aggregate queries fails.

    Examples
    --------
    >>> import irw
    >>> sets = irw.table_sets("rosenberg_selfesteem")
    >>> sets["items"]
    >>> sets["resp"]
    >>> irw.table_sets("condon_2024_sapa_personality", per_item=True)["per_item"]
    """
    source = normalize_source(source)
    datasets = _get_datasets(source)
    return _table_sets(datasets, table_name, source=source, per_item=per_item)


def itemtext(table_name: str) -> Union[pd.DataFrame, str]:
    """
    Get item-level text for a table.
    
    Parameters
    ----------
    table_name : str
        Name of the IRW table.
        
    Returns
    -------
    pandas.DataFrame or str
        DataFrame with item text if available, otherwise a message string
        saying IRW has none for this table.

    Raises
    ------
    Exception
        If the lookup or download fails. A failure is deliberately not
        reported as absence: the two are indistinguishable to a caller that
        branches on the return type, so a transient Redivis fault used to
        become a factual claim that IRW ships no item text for the table
        (issue #42). Callers that want the quiet behaviour should catch.

    Notes
    -----
    IRW item text is reconstructed from published articles, codebooks, and
    supplementary materials using a largely automated pipeline with partial
    human review, and is provided **for research purposes only**. We make no
    guarantee that the text is accurate, complete, or correctly aligned with
    the ``item`` identifiers in the corresponding IRW response data; the
    original source document is always authoritative. Users are responsible
    for verifying item text against that source before drawing substantive
    conclusions. Documented discrepancies are listed at
    https://itemresponsewarehouse.org/itemtext_issues.html

    Note also that the licenses recorded for IRW response data do not extend to
    the instruments themselves. Inclusion of item text here implies no license
    to reuse an instrument; copyright and related rights remain with the
    original rights holders, and users are responsible for obtaining any
    permissions their intended use requires. The exception is a table whose
    wording its source released under an open licence (CC BY-SA, CC BY-NC,
    ...): that licence is warned about after the fetch, stored on the frame as
    ``df.attrs["wording_licence"]`` and returned by :func:`itemtext_licence`.
    """
    _itemtext_disclaimer()
    result = _get_table_itemtext(table_name)
    if isinstance(result, pd.DataFrame):
        # A licensed wording table says so every time it is fetched, and the
        # record rides on the frame: the licence travels with the data.
        licence = _itemtext_licence_notice(table_name)
        if licence is not None:
            result.attrs["wording_licence"] = dict(licence)
    return result


def save_bibtex(
    table_names: Union[str, List[str]], 
    output_file: Optional[str] = None,
    source: str = "core",
) -> List[str]:
    """
    Get/save BibTeX entries for one or more IRW tables.
    
    Updates the BibTeX key to match the table name. Attempts to fetch BibTeX
    from the bibliography table first, then falls back to DOI-based lookup if needed.

    A table the IRW found through another collection, such as openESM, also
    gets that collection's own entry (e.g. ``siepe2026openesm``), added once
    however many of its tables are requested.
    
    If output_file is provided, saves entries to file. Otherwise, returns entries.
    
    Parameters
    ----------
    table_names : str or list of str
        Single table name or list of table names for which BibTeX entries are generated.
    output_file : str, optional
        File path to save BibTeX entries. If None, returns entries instead.
    source : str, default "core"
        The data family the tables are in: "core", "nom", "sim",
        "comp" or "conj". Each family has its own bibliography, so a table is
        only found under its own family (as in R's ``irw_save_bibtex(source = )``).
        
    Returns
    -------
    list of str
        List of valid BibTeX entries.
        
    Examples
    --------
    >>> import irw
    >>> 
    >>> # Get BibTeX for a single table
    >>> bibtex = irw.save_bibtex("agn_kay_2025")
    >>> 
    >>> # Save BibTeX for multiple tables to file
    >>> irw.save_bibtex(["agn_kay_2025", "pks_probability"], "refs.bib")
    >>>
    >>> # A table from another source
    >>> irw.save_bibtex("kreps_2020_covid_vaccine", source="conj")
    """
    import re
    import urllib.request
    source = normalize_source(source)
    from urllib.error import URLError
    
    # Normalize input to list
    if isinstance(table_names, str):
        table_names = [table_names]
    
    # Initialize lists
    valid_entries = []
    missing_tables = []
    missing_doi_tables = []
    sources_via = []
    
    # Fetch the full biblio table once (uses cache)
    from .utils.redivis.table_metadata import get_biblio_table
    from .utils.redivis.table_metadata import _known_table_names
    
    biblio_df = get_biblio_table(source)
    # The metadata, not a live listing of the warehouses: a citation for a
    # table withdrawn last week is still the right citation, and asking the
    # warehouses would cost a listing per shard (ben-domingue/irw#3127).
    existing_tables = _known_table_names(source)
    
    # Process each table name
    for table_name in table_names:
        # Check if table exists in IRW
        if table_name.lower() not in existing_tables:
            missing_tables.append(table_name)
            continue
        
        # Get the corresponding row from biblio (case-insensitive)
        biblio_entry = biblio_df[biblio_df['table'].str.lower() == table_name.lower()]
        if biblio_entry.empty:
            missing_doi_tables.append(table_name)
            continue
        
        # A table found through an intermediary such as openESM also cites
        # that intermediary (ben-domingue/irw#2421); collected here, appended
        # once per source after the tables' own entries.
        if 'Source_via' in biblio_entry.columns:
            via = biblio_entry.iloc[0].get('Source_via')
            if via is not None and pd.notna(via) and str(via).strip():
                sources_via.append(str(via).strip())

        # Get BibTeX and DOI from the row
        bibtex = biblio_entry.iloc[0].get('BibTex') if 'BibTex' in biblio_entry.columns else None
        doi = biblio_entry.iloc[0].get('DOI__for_paper_') if 'DOI__for_paper_' in biblio_entry.columns else None
        
        # Clean BibTeX
        if bibtex is not None and pd.notna(bibtex):
            bibtex = str(bibtex).strip()
        else:
            bibtex = None
        
        # Step 1: Try manual BibTeX
        if bibtex and '@' in bibtex:
            # Valid BibTeX found
            pass
        else:
            # Step 2: Try DOI-based BibTeX
            bibtex = None
            if doi is not None and pd.notna(doi):
                doi_str = str(doi).strip()
                if doi_str:
                    try:
                        # Fetch BibTeX from DOI.org
                        url = f"https://doi.org/{doi_str}"
                        req = urllib.request.Request(
                            url,
                            headers={'Accept': 'application/x-bibtex'}
                        )
                        with urllib.request.urlopen(req, timeout=10) as response:
                            fetched_bibtex = response.read().decode('utf-8').strip()
                            if fetched_bibtex and '@' in fetched_bibtex:
                                bibtex = fetched_bibtex
                    except (URLError, Exception):
                        pass
        
        # Step 3: If all else fails
        if not bibtex or '@' not in bibtex:
            missing_doi_tables.append(table_name)
            continue
        
        # Step 4: Replace BibTeX key with table name
        # Pattern: @type{key, -> @type{table_name,
        bibtex = re.sub(
            r'@(\w+)\{[^,]+,',
            f'@\\1{{{table_name},',
            bibtex,
            count=1
        )
        
        valid_entries.append(bibtex)

    valid_entries.extend(aggregator_bibtex(sources_via))
    
    # Remove duplicates while preserving order
    if valid_entries:
        seen = set()
        unique_entries = []
        for entry in valid_entries:
            if entry not in seen:
                seen.add(entry)
                unique_entries.append(entry)
        
        if output_file:
            # Save to file
            with open(output_file, 'w', encoding='utf-8') as f:
                for entry in unique_entries:
                    f.write(entry + '\n\n')
        
        return unique_entries
    
    return valid_entries


def download(table_name: str, path: Optional[str] = None, overwrite: bool = False) -> str:
    """
    Download a table using Redivis's native download method.
    
    Parameters
    ----------
    table_name : str
        Name of the IRW table.
    path : str, optional
        Path to save file. If None, saves in current directory with table name.
    overwrite : bool, default False
        Whether to overwrite existing file.
        
    Returns
    -------
    str
        Path to saved file.
    """
    from .utils.redivis.tables import (
        _get_table,
        _format_error,
        _search_datasets,
        _terminal_error_message,
    )
    import os

    from .utils.redivis.pins import IRWVersionUnavailable

    all_datasets = []
    for source in ["core", "sim", "comp", "nom"]:
        try:
            datasets = _get_datasets(source)
        except IRWVersionUnavailable:
            # A source with no release at the pinned IRW version holds none of
            # that version's tables; searching the others is the right answer.
            continue
        all_datasets.extend(datasets if isinstance(datasets, list) else [datasets])

    def _download_from(ds):
        table_obj = _get_table(ds, table_name)
        if not hasattr(table_obj, "download"):
            raise ValueError(f"Table '{table_name}' does not support downloading.")
        table_obj.download(path=path, overwrite=overwrite)
        return path if path is not None else os.path.join(os.getcwd(), table_name)

    saved_path, last_other, terminal = _search_datasets(all_datasets, _download_from)
    if terminal is not None:
        # download() is the path most likely to hit the export quota, and it is
        # where "invalid format" was most misleading.
        raise ValueError(_terminal_error_message(terminal, table_name)) from terminal
    if saved_path is not None:
        return saved_path

    if last_other is not None:
        raise ValueError(
            f"Error downloading table '{table_name}': {_format_error(last_other)}"
        ) from last_other
    raise ValueError(f"Table '{table_name}' does not exist in the IRW database.")


def long2resp(
    df: pd.DataFrame,
    wave: Optional[int] = None,
    occasion: Optional[Mapping[str, Any]] = None,
    id_density_threshold: Optional[float] = 0.1,
    agg_method: Optional[Literal["mean", "mode", "median", "first"]] = None,
    check_resp: bool = False,
    resp_col: str = "resp",
) -> Union[pd.DataFrame, Tuple[pd.DataFrame, Dict]]:
    """
    Convert IRW long-format data to wide-format response matrix.
    
    Parameters
    ----------
    df : pandas.DataFrame
        Long-format DataFrame with columns: id, item, the column named by
        ``resp_col`` (and optionally wave). Typically obtained from irw.fetch().
    wave : int, optional
        Filter by wave. Defaults to most frequent wave if None.
    occasion : mapping, optional
        The occasion to keep for any other occasion column the standard
        defines (``rater``, ``session``, ``trial_number``, ...), e.g.
        ``occasion={"rater": "2"}``. Such a column is never chosen for you:
        when it keys a repeated id-item pair, either pass ``agg_method`` to
        aggregate across it deliberately or this raises. The choices made are
        on ``attrs["irw_occasion"]``, the columns pooled on
        ``attrs["irw_occasion_pooled"]``.
    id_density_threshold : float, optional
        Minimum response density (0.0-1.0). None to disable. Default 0.1.
    agg_method : str, optional
        How to handle multiple id-item pairs: "mean", "mode", "median", "first".
        Defaults to "mean", or to "first" when no response is a number.
    check_resp : bool, default False
        If True, also run ``irw.check_resp()`` with its default thresholds and
        return ``(wide, checks)``.
    resp_col : str, default "resp"
        Column holding the response values, e.g. ``"text"`` for nominal data.
        
    Returns
    -------
    pandas.DataFrame or tuple
        Wide-format response matrix where rows are ids and columns are items.
        With ``check_resp=True``, a ``(wide, checks)`` tuple.
        
    Examples
    --------
    >>> import irw
    >>> 
    >>> # Fetch data
    >>> df = irw.fetch("agn_kay_2025")
    >>> 
    >>> # Convert to wide format
    >>> resp_matrix = irw.long2resp(df)
    >>> 
    >>> # ...and get the response diagnostics while doing it
    >>> resp_matrix, checks = irw.long2resp(df, check_resp=True)
    """
    return _long2resp(
        df,
        wave=wave,
        occasion=occasion,
        id_density_threshold=id_density_threshold,
        agg_method=agg_method,
        check_resp=check_resp,
        resp_col=resp_col,
    )


def get_filters(source: str = "core") -> List[str]:
    """
    Get list of available filter parameter names.

    Parameters
    ----------
    source : str, default "core"
        The data family. Options: "core", "nom", "sim", "comp". Filters
        the family refuses outright are left out.
    
    Returns
    -------
    list[str]
        List of all available filter parameter names.
        
    Examples
    --------
    >>> import irw
    >>> filters = irw.get_filters()
    >>> print(filters)  # ['n_responses', 'n_participants', ...]
    """
    source = normalize_source(source)
    return _get_filters_func(source)


def describe_filter(filter_name: str, source: str = "core") -> Optional[Dict]:
    """
    Describe a filter and show available values.
    
    Parameters
    ----------
    filter_name : str
        Name of the filter to describe.
    source : str, default "core"
        The data family whose values to report. Options: "core",
        "nom", "sim", "comp". Raises ValueError for a filter the family refuses,
        e.g. a tag filter for "sim" or "comp".
        
    Returns
    -------
    dict or None
        Dictionary with 'description' and 'values', or None if not found.
    """
    source = normalize_source(source)
    return _describe_filter(_get_datasets(source), filter_name, source)


def list_tables_with_itemtext() -> List[str]:
    """
    List tables that have item-level text available.
    
    Returns
    -------
    list of str
        Sorted list of table names with item text.

    Notes
    -----
    IRW item text is reconstructed from published articles, codebooks, and
    supplementary materials using a largely automated pipeline with partial
    human review, and is provided **for research purposes only**. We make no
    guarantee that the text is accurate, complete, or correctly aligned with
    the ``item`` identifiers in the corresponding IRW response data; the
    original source document is always authoritative. Users are responsible
    for verifying item text against that source before drawing substantive
    conclusions. Documented discrepancies are listed at
    https://itemresponsewarehouse.org/itemtext_issues.html

    Note also that the licenses recorded for IRW response data do not extend to
    the instruments themselves. Inclusion of item text here implies no license
    to reuse an instrument; copyright and related rights remain with the
    original rights holders, and users are responsible for obtaining any
    permissions their intended use requires.
    """
    _itemtext_disclaimer()
    available_tables = _list_itemtext_tables()
    return sorted(list(available_tables))



def collections(kind: Optional[Union[str, List[str]]] = None) -> pd.DataFrame:
    """
    List IRW collections: labelled groupings of tables.

    Collections cover study designs ("rct", "clustered", "q_matrix"), instrument
    families ("big_five", "promis") and constructs ("depression", "math"). A
    table can belong to several at once.

    The ``coverage`` column says how much of the warehouse each collection's
    rule actually searched, and it matters whenever you need *all* of
    something:

    - ``metadata-complete``  — searched every documented table.
    - ``tagged-subset-only`` — searched only the tables whose tags include a
      construct name (about half; the definition states the exact count). The
      gap is uneven across the warehouses and does NOT track their age: in
      October 2026 the newest shard was 100% covered and the thinnest was
      shard 3 at 26%. Not exhaustive; do not describe these as "all".
    - ``curated-only``       — every member chosen by hand.

    Build-it-yourself tables: some tables IRW may not repost, so it publishes a
    recipe that rebuilds them from the source instead (see :func:`recipes`).
    They can belong to collections but are counted apart: ``n_tables`` counts
    tables :func:`fetch` can download, and ``n_recipe_tables`` the extra ones
    you build in R with ``irw::irw_build()``.

    Parameters
    ----------
    kind : str or list of str, optional
        Restrict to "design", "instrument" and/or "construct".

    Returns
    -------
    pandas.DataFrame
        One row per collection.

    Examples
    --------
    >>> import irw
    >>> irw.collections()
    >>> irw.collections(kind="instrument")
    """
    reg = _get_collections_table().copy()

    # n_tables in the published registry is the build-time count. Membership is
    # filtered to live tables on fetch, so recompute rather than hand back a
    # number that may overstate what can actually be retrieved.
    #
    # If membership cannot be fetched, keep the published counts rather than
    # failing: the registry is useful on its own, and this is the only part of
    # collections() that needs the large table.
    try:
        members = _get_collection_members_table()
    except Exception:
        members = pd.DataFrame(columns=["table", "collection"])
    if not members.empty:
        live = members.groupby("collection")["table"].nunique()
        reg["n_tables"] = reg["collection"].map(live).fillna(0).astype("Int64")

    # Build-it-yourself tables are counted apart, so n_tables stays "what
    # fetch() can download" (ben-domingue/irw#3956). A failed read leaves the
    # count unknown (NA), never 0: 0 would claim the collection has none.
    try:
        rmem = _get_recipe_collection_members_table()
    except Exception:
        reg["n_recipe_tables"] = pd.array([pd.NA] * len(reg), dtype="Int64")
    else:
        rn = rmem.groupby("collection")["table"].nunique()
        reg["n_recipe_tables"] = reg["collection"].map(rn).fillna(0).astype("Int64")

    if kind is not None:
        want = [kind] if isinstance(kind, str) else list(kind)
        valid = set(reg["kind"].dropna().unique())
        unknown = [k for k in want if k not in valid]
        if unknown:
            raise ValueError(
                f"Unknown kind(s): {unknown}. Valid: {sorted(valid)}."
            )
        reg = reg[reg["kind"].isin(want)]

    return reg.sort_values(["kind", "collection"]).reset_index(drop=True)


def collection(name: str, quiet: bool = False, recipes: bool = False) -> List[str]:
    """
    Get the table names in one IRW collection.

    By default the result can be passed straight to :func:`fetch` or
    :func:`save_bibtex`. When the collection also has build-it-yourself tables,
    which are not on Redivis, the message says so; ``recipes=True`` adds them.

    Prints the collection's definition and, when it does not cover the whole
    warehouse, says so — see the ``coverage`` note in :func:`collections`.

    Parameters
    ----------
    name : str
        A single collection name, e.g. "big_five".
    quiet : bool, default False
        Suppress the definition/coverage message.
    recipes : bool, default False
        Also return the collection's build-it-yourself tables, which
        :func:`fetch` cannot download: build them in R with
        ``irw::irw_build()`` (see :func:`recipes`). Default False, so every
        name returned can be fetched.

    Returns
    -------
    list of str
        Sorted table names.

    Examples
    --------
    >>> import irw
    >>> tabs = irw.collection("depression")
    >>> dat = irw.fetch(tabs)
    >>> # Cross-collection: math assessments administered in booklets
    >>> sorted(set(irw.collection("math")) & set(irw.collection("multistage")))
    """
    if not isinstance(name, str):
        raise ValueError("`name` must be a single collection name. See irw.collections().")

    reg = _get_collections_table()
    known = list(reg["collection"])
    if name not in known:
        import difflib
        near = difflib.get_close_matches(name, known, n=3, cutoff=0.6)
        hint = (f" Did you mean: {near}?" if near
                else f" See irw.collections() for the {len(known)} available.")
        raise ValueError(f'No collection named "{name}".{hint}')

    members = _get_collection_members_table()
    tables = sorted(set(members.loc[members["collection"] == name, "table"]))
    rmem = _get_recipe_collection_members_table()
    rtables = sorted(set(rmem.loc[rmem["collection"] == name, "table"]))

    if not quiet:
        row = reg[reg["collection"] == name].iloc[0]
        print(f"{name}: {len(tables)} table{'' if len(tables) == 1 else 's'}")
        if pd.notna(row.get("definition")):
            print(f"  {row['definition']}")
        if row.get("coverage") != "metadata-complete":
            print(f"  Coverage: {row.get('coverage')} -- this collection does not "
                  f"search the whole warehouse; see irw.collections().")
        if rtables:
            n = len(rtables)
            add = "" if recipes else f'. Add them with irw.collection("{name}", recipes=True).'
            print(f"  {'Includes' if recipes else 'Plus'} {n} build-it-yourself "
                  f"table{'' if n == 1 else 's'}, not on Redivis (build in R with "
                  f"irw::irw_build()): {', '.join(rtables)}{add}")

    return sorted(set(tables) | set(rtables)) if recipes else tables


def collection_members(
    tables: Optional[Union[str, List[str]]] = None,
    collection: Optional[Union[str, List[str]]] = None,
    recipes: bool = False,
) -> pd.DataFrame:
    """
    IRW collection membership, one row per (table, collection) pair.

    Use this for the inverse question: what collections is a given table in?

    Parameters
    ----------
    tables : str or list of str, optional
        Restrict to these table names (case-insensitive).
    collection : str or list of str, optional
        Restrict to these collections.
    recipes : bool, default False
        Also return memberships of build-it-yourself tables (see
        :func:`recipes`).

    Returns
    -------
    pandas.DataFrame
        Columns: table, collection, basis, and availability: ``"hosted"``
        (download with :func:`fetch`) or ``"recipe"`` (build in R with
        ``irw::irw_build()``). A recipe table's ``basis`` is ``"recipe"``, or
        in an exact-instrument collection the usual identification.

    Examples
    --------
    >>> import irw
    >>> irw.collection_members(tables="frac20")
    """
    df = _get_collection_members_table().copy()
    df["availability"] = "hosted"
    if recipes:
        rmem = _get_recipe_collection_members_table().copy()
        rmem["availability"] = "recipe"
        df = pd.concat([df[list(rmem.columns)], rmem], ignore_index=True)

    if tables is not None:
        want = [tables] if isinstance(tables, str) else list(tables)
        want_lower = {t.lower() for t in want}
        df = df[df["table"].str.lower().isin(want_lower)]
    if collection is not None:
        want = [collection] if isinstance(collection, str) else list(collection)
        df = df[df["collection"].isin(want)]

    return df.sort_values(["table", "collection"]).reset_index(drop=True)


def version(
    date: Optional[Union[str, datetime.date, datetime.datetime]] = None,
    version: Optional[Union[int, str]] = None,
) -> pd.DataFrame:
    """
    Which IRW version was live, and the Redivis version of every dataset in it.

    IRW is eleven Redivis datasets versioned independently, so no Redivis
    version describes the corpus. The IRW version number does: it increments
    whenever any dataset is published and names one exact combination of the
    eleven, so a paper can cite it and a reader can reconstruct the data.

    Parameters
    ----------
    date : str, date, or datetime, optional
        Report the version that was live then, e.g. ``"2026-08-01"``. Defaults
        to the newest version.
    version : int, optional
        Report exactly what this IRW version held, e.g. ``332``. Mutually
        exclusive with ``date``.

    Returns
    -------
    pandas.DataFrame
        Columns ``dataset``, ``version``, ``released_at``, ``approximate``;
        one row per dataset. The IRW version number is in
        ``.attrs["irw_version"]``.

    Notes
    -----
    Date lookups before 2026-07-21 are approximate and warn. Redivis overwrote
    its own release timestamps for the older warehouse shards during a platform
    migration, so 142 of the corpus\' 332 released versions cannot be dated
    exactly; the manifest brackets those rather than asserting them.

    To make the session *read* a version rather than report it, use
    :func:`use_version`.

    Examples
    --------
    >>> irw.version()                     # doctest: +SKIP
    >>> irw.version(version=332)          # doctest: +SKIP
    >>> irw.version("2026-08-01")         # doctest: +SKIP
    """
    return _version(date, version=version)


def _cov_published_names() -> set:
    """Names of the published matrices in irw_cov (empty if it cannot be listed)."""
    try:
        return set(list_tables_basic(_get_datasets("cov"))["name"])
    except Exception:
        return set()


def recipes(refresh: bool = False) -> pd.DataFrame:
    """List the tables IRW may link to but not repost, which you build from a recipe.

    Some sources are free to download but carry no licence, or ask that their
    files be linked rather than posted elsewhere. For each such table the
    ``irw`` repository keeps a recipe -- an R script that builds the
    IRW-format table from the file you get from the source -- and a
    fingerprint of IRW's copy. These tables are not on Redivis, so ``fetch()``
    cannot return them. Build one in R with ``irw::irw_build(name)`` and check
    it here with ``verify()``.

    The list is read from ``recipes/manifest.csv`` in ben-domingue/irw once
    per session. Set ``IRW_RECIPES_REF`` to a commit to pin it.

    Parameters
    ----------
    refresh : bool
        Download the list again even if this session already has it.

    Returns
    -------
    pandas.DataFrame
        One row per table: ``table``, ``recipe``, ``source_title``,
        ``source_url``, ``access`` (``"open"`` or ``"registration"``),
        ``why_not_hosted``, ``you_need``, the counts ``n_responses``,
        ``n_participants``, ``n_items``, ``resp_sum`` and ``resp_na``,
        ``sha256`` of the canonical CSV, ``verified`` (date) and ``raw_dir``.
    """
    return _recipes.recipes(refresh=refresh)


def recipe_info(name: str) -> Dict[str, Any]:
    """Print where a recipe table's data comes from, what you need, and IRW's counts.

    Parameters
    ----------
    name : str
        A table listed by ``recipes()``.

    Returns
    -------
    dict
        The table's row of ``recipes()``.
    """
    return _recipes.recipe_info(name)


def verify(name: str, path_or_df: Any) -> pd.DataFrame:
    """Check a table you built from its recipe against IRW's copy.

    Compares the numbers of rows, participants and items, and the sum and
    number of missing values of ``resp``. Given the CSV file the recipe wrote,
    unedited, it also compares the file's SHA-256 with IRW's. A data frame is
    checked on counts only: the hash is of the CSV R writes, which Python
    cannot reproduce byte for byte. Counts catch almost every real difference,
    though not two values swapped between rows.

    Parameters
    ----------
    name : str
        A table listed by ``recipes()``.
    path_or_df : str, path or pandas.DataFrame
        The recipe's CSV output, or a data frame.

    Returns
    -------
    pandas.DataFrame
        One row per check (``check``, ``expected``, ``got``, ``ok``), with
        ``.attrs["matched"]`` True when all passed. The checks are also
        printed.
    """
    return _recipes.verify(name, path_or_df)
