"""
irw: A Python package for the Item Response Warehouse

This package provides programmatic access to the Item Response Warehouse (IRW),
an open repository of harmonized item response data.

Usage:
    import irw
    
    # Database operations
    irw.list_tables()
    irw.filter(construct_type="Affective/mental health")
    irw.info()  # Database info
    irw.info("agn_kay_2025")  # Table info
    
    # Table operations
    df = irw.fetch("agn_kay_2025")
    irw.itemtext("agn_kay_2025")
    irw.save_bibtex("agn_kay_2025")
    irw.download("agn_kay_2025")
    resp_matrix = irw.long2resp(df)
"""

# Suppress known warnings
import warnings
# Redivis suggests qualifying every table as `name:refid`. We deliberately do
# not for the IRW metadata tables: reference ids are reminted on every release,
# so a pinned id stops resolving in the next version. See config.META_TABLES.
warnings.filterwarnings(
    "ignore",
    message=".*No reference id was provided for the table.*",
    category=UserWarning,
)
warnings.filterwarnings(
    "ignore",
    message=".*pkg_resources is deprecated.*",
    category=UserWarning,
)

from .utils.conj_levels import conj_profiles, conj_respondents, conj_tasks
from .utils.conj_long import conj_long
from .utils.rank_compress import rank_compress
from .utils.cov import cov_compute, cov2list, cov2matrix

# Export all API functions
from .api import (
    has_credentials,
    list_tables,
    metadata,
    filter,
    info,
    fetch,
    disable_source_note,
    table_sets,
    itemtext,
    itemtext_licence,
    save_bibtex,
    download,
    long2resp,
    resp2long,
    check_resp,
    get_filters,
    describe_filter,
    list_tables_with_itemtext,
    collections,
    collection,
    collection_members,
    version,
    use_version,
    set_version,
    get_version,
    reset_version,
    simdata,
    simdata_comp,
    simu_diff,
    validate,
    merge,
    recode,
    decode,
    imv,
    covariates,
    covariate_labels,
    cache_dir,
    cache_info,
    clear_cache,
    set_cache,
    recipes,
    recipe_info,
    verify,
)
from .operations.recipes import IRWRecipeTable
from .operations.list_tables import IRWMetadataUnavailable
from .utils.redivis.auth import IRWCredentialsUnavailable
from .utils.redivis.pins import IRWVersionUnavailable
from .utils.redivis.table_metadata import CovariateLabelsUnavailable
from .utils.table_helpers import IRWTableNotFound

__all__ = [
    "IRWCredentialsUnavailable",
    "IRWMetadataUnavailable",
    "IRWVersionUnavailable",
    "CovariateLabelsUnavailable",
    "IRWTableNotFound",
    "IRWRecipeTable",
    "recipes",
    "recipe_info",
    "verify",
    "has_credentials",
    "list_tables",
    "metadata",
    "filter",
    "info",
    "fetch",
    "disable_source_note",
    "table_sets",
    "itemtext",
    "itemtext_licence",
    "save_bibtex",
    "download",
    "long2resp",
    "conj_long",
    "conj_respondents",
    "conj_tasks",
    "conj_profiles",
    "rank_compress",
    "cov_compute",
    "cov2matrix",
    "cov2list",
    "resp2long",
    "check_resp",
    "get_filters",
    "describe_filter",
    "list_tables_with_itemtext",
    "collections",
    "collection",
    "collection_members",
    "version",
    "use_version",
    "set_version",
    "get_version",
    "reset_version",
    "simdata",
    "simdata_comp",
    "simu_diff",
    "validate",
    "merge",
    "recode",
    "decode",
    "imv",
    "covariates",
    "covariate_labels",
    "cache_dir",
    "cache_info",
    "clear_cache",
    "set_cache",
]

# Single source of truth is config.VERSION -- these two literals had drifted
# apart (0.0.1 here, 0.0.2 there), so a user could not tell what they had.
from .config import VERSION as VERSION

__version__ = VERSION