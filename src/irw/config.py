"""Configuration constants for IRW package.

To add another main IRW Redivis warehouse, append a (user, dataset_ref) tuple to
MAIN_REFS below. All package operations (list_tables, fetch, filter, download,
info, etc.) discover tables across every entry in MAIN_REFS automatically — no
other code changes are required. Item text works the same way via ITEMTEXT_REFS,
the conjoint source via CONJ_REFS and the rankings source via RANK_REFS. All
four are lists because Redivis caps a dataset at 1000 tables.

See docs/DEVELOPERS.md for the full contributor checklist and test commands.
"""

from typing import Tuple, ClassVar

# Main IRW response-data warehouses on Redivis.
# Declared oldest-to-newest; fetch searches them newest-first, so a table present
# in more than one warehouse resolves to its most recent copy.
MAIN_REFS: ClassVar[Tuple[Tuple[str, str], ...]] = (
    ("datapages", "item_response_warehouse:as2e"),
    ("datapages", "item_response_warehouse_2:epbx"),
    ("datapages", "item_response_warehouse_3:5xaj"),
    ("datapages", "item_response_warehouse_4:980f"),
    ("datapages", "item_response_warehouse_5:3ykx"),
    ("datapages", "item_response_warehouse_6:fpe6"),
    ("datapages", "item_response_warehouse_7:ej0d"),
    ("datapages", "item_response_warehouse_8:8b1m"),
    ("datapages", "item_response_warehouse_9:7e99"),
    ("datapages", "item_response_warehouse_10:0q2k"),
    ("datapages", "item_response_warehouse_11:dts6"),
    ("datapages", "item_response_warehouse_12:ac1e"),
    ("datapages", "item_response_warehouse_13:f79t"),
    ("datapages", "item_response_warehouse_14:5zgg"),
    ("datapages", "item_response_warehouse_15:72gb"),
    ("datapages", "item_response_warehouse_16:cnee"),
)
SIM_REF: ClassVar[Tuple[str, str]] = ("datapages", "irw_simsyn:0btg")
COMP_REF: ClassVar[Tuple[str, str]] = ("datapages", "irw_competitions:cmd7")

# The nominal-response warehouse. Unlike sim and comp, this source is tagged --
# Rpkg's .irw_tag_sources is c("core", "nom") -- but it has no collections, so
# collections() must keep erroring for it rather than returning an empty frame.
NOM_REF: ClassVar[Tuple[str, str]] = ("datapages", "irw_nominal:614n")

# Conjoint experiments: one row per respondent x task x profile, no item/resp
# (see conj_long()). irw_meta publishes its conj_metadata (design counts and
# design facts per experiment -- its own shape, as every family outside core
# has) and conj_biblio; filter() takes its own conj filters
# (operations/filter.py).
#
# A shard list like MAIN_REFS, oldest-to-newest, searched newest-first:
# irw_conjoint is near Redivis' 1000-table cap. Append the next shard only once
# it has a PUBLISHED release, and in Rpkg and ben-domingue/irw too
# (docs/DEVELOPERS.md, "Adding a conjoint shard").
CONJ_REFS: ClassVar[Tuple[Tuple[str, str], ...]] = (
    ("datapages", "irw_conjoint:5wjx"),
    ("datapages", "irw_conjoint_2:142p"),
)

# Rankings: one row per respondent x task x marked position, resp a position
# (see rank_compress()). irw_meta publishes rank_metadata (counts plus the
# design record per table) and rank_biblio.
#
# A shard list, oldest-to-newest, searched newest-first: FairVote's cast vote
# records took the family past Redivis' 1000-table cap, so irw_rank_2 was added
# on 2026-11-01 with irw_rank held at ~950 tables. The datasets' display names
# on Redivis are IRW_rank and IRW_rank 2; the reference id resolves each.
# Append the next shard only once it has a PUBLISHED release, and in Rpkg
# and ben-domingue/irw too (docs/DEVELOPERS.md, "Adding a rankings shard").
RANK_REFS: ClassVar[Tuple[Tuple[str, str], ...]] = (
    ("datapages", "irw_rank:93f5"),
    ("datapages", "irw_rank_2:byyj"),
)

# Covariance matrices: published correlation and covariance matrices, one row
# per cell of the lower triangle (see cov2matrix()). One dataset; display name
# "IRW cov" on Redivis, first released 2026-11-17. Matrices computed from IRW
# tables are never stored there: fetch(source="cov") computes them
# (cov_compute()). irw_meta has cov_metadata (one row per matrix, released
# 2026-11-17) but no cov_biblio yet, so SOURCE_META_TABLES gives cov a
# "metadata" entry only and bibliography calls for it refuse.
COV_REF: ClassVar[Tuple[str, str]] = ("datapages", "irw_cov:4e2q")

# Main IRW metadata dataset references (only for main IRW)
META_REF: ClassVar[Tuple[str, str]] = ("datapages", "irw_meta:bdxt")

# IRW item text shards on Redivis.
# Redivis caps a dataset at 1000 tables, so item text shards the way response
# data does. Declared oldest-to-newest; lookups search newest-first, so a table
# present in more than one shard resolves to its most recent copy.
# See Rpkg/inst/developer/warehouses.md for the checklist to add one.
ITEMTEXT_REFS: ClassVar[Tuple[Tuple[str, str], ...]] = (
    ("datapages", "irw_text:07b6"),
    ("datapages", "irw_text_2:ae47"),
    ("datapages", "irw_text_3:9g4m"),
    ("datapages", "irw_text_4:ez5r"),
)

# Main IRW metadata table references.
#
# Address these by BARE NAME, never by the qualified `name:refid` form. Redivis
# mints a fresh reference id for every table on every release, so a hardcoded id
# stops resolving inside the next version: v19.3 had metadata:h5gs, v21.0 has
# metadata:hb7q. The package always asks for the latest version tag, so a stale
# id yields "Not found" and every metadata-dependent call degrades -- info()
# raises, and list_tables(include_metadata=True) and filter() silently fall back
# to names only. The redivis client warns you to prefer the qualified reference;
# for these tables, do not. (The R package addresses tables by name and was
# never affected.)
META_TABLES: ClassVar[dict[str, str]] = {
    "metadata": "metadata",
    "tags": "tags",
    "biblio": "biblio",
    # Collections (issue #1633). `collections` is the registry, one row per
    # collection; `collection_members` is long, one row per (table, collection).
    "collections": "collections",
    "collection_members": "collection_members",
    # Build-it-yourself (recipe) tables' memberships (ben-domingue/irw#3956):
    # same columns as collection_members, kept apart so that no recipe row
    # reaches a client that would hand it to fetch(). Absent from irw_meta
    # versions before #3956; get_recipe_collection_members_table() reads that
    # as empty.
    "recipe_collection_members": "recipe_collection_members",
    # Value labels for coded covariates (ben-domingue/irw#1775): long, one row
    # per (table, covariate, code), all text. Opt-in only -- read by
    # irw.covariate_labels() and covariates(labels=True), never by fetch().
    "covariate_labels": "covariate_labels",
}

# The table sources. "core" is the spelling both clients and the site use
# (Rpkg's .irw_sources, overview.qmd's `source =` column); Python said "main"
# until #138, so "main" lives on in SOURCE_ALIASES as a working alias.
SOURCES: Tuple[str, ...] = ("core", "nom", "sim", "comp", "conj", "rank", "cov")

# Accepted spellings that are not canonical, mapped to the canonical one.
# normalize_source() resolves these ONCE, at the public API boundary; nothing
# below api.py (or mcp.py's _validate_source) ever sees a non-canonical value.
# That is deliberate rather than tidy: `source` reaches a dozen `== "core"`
# comparisons, one of them _meta_cache_key(), where an unnormalised "main"
# would key identical metadata under a second namespace and let the two copies
# drift apart inside one session.
SOURCE_ALIASES: ClassVar[dict[str, str]] = {"main": "core"}


def normalize_source(source: str) -> str:
    """The canonical spelling of `source`, resolving SOURCE_ALIASES.

    An unknown source is returned unchanged, for the caller's own validation to
    reject. Those messages list SOURCES only: the alias exists so that code
    written against the old spelling keeps working, not as a name to teach.
    """
    return SOURCE_ALIASES.get(source, source)

# Each source's metadata, tags and bibliography tables in irw_meta, by bare name
# for the reason given above META_TABLES. A source with no "tags" entry has no
# tags table, which mirrors Rpkg's .irw_tag_sources: sim and comp are untagged
# by design (Rpkg/inst/developer/tags.md), so asking for their tags errors.
SOURCE_META_TABLES: ClassVar[dict[str, dict[str, str]]] = {
    "core": {"metadata": "metadata", "tags": "tags", "biblio": "biblio"},
    "nom": {"metadata": "nominal_metadata", "tags": "nominal_tags", "biblio": "nominal_biblio"},
    "sim": {"metadata": "simsyn_metadata", "biblio": "simsyn_biblio"},
    "comp": {"metadata": "comps_metadata", "biblio": "comps_biblio"},
    "conj": {"metadata": "conj_metadata", "biblio": "conj_biblio"},
    "rank": {"metadata": "rank_metadata", "biblio": "rank_biblio"},
    # cov_biblio first published 2026-11-18.
    "cov": {"metadata": "cov_metadata", "biblio": "cov_biblio"},
}

# Rpkg's .irw_tag_sources and .irw_collection_sources. Code tests membership
# here rather than `source == "core"`, and a source outside either list must
# ERROR when asked for tags or collections, not return an empty frame: an empty
# frame filters every table away and reads as "no matches" instead of "wrong
# question".
TAG_SOURCES: Tuple[str, ...] = tuple(
    source for source, tables in SOURCE_META_TABLES.items() if "tags" in tables
)
COLLECTION_SOURCES: Tuple[str, ...] = ("core",)

# Package metadata
PACKAGE_NAME: str = "irw"
# The one place the package version is written in Python. `irw.__version__`
# re-exports this, and tests/test_version_string.py asserts it matches
# pyproject.toml. Bump it whenever a change needs to reach existing installs:
# the briefing's `pip install git+...` line resolves the version, sees it
# already installed and SKIPS -- even with --upgrade -- so an unchanged version
# string means users silently keep the old code.
#
# Between releases this carries a `.devN` suffix, so the number `main` declares
# can never equal a number on PyPI -- which is the state that made the skip
# above happen for real (#125). A release PR replaces the suffix with the
# number being published; `.github/scripts/check_unpublished_version.py`
# enforces the invariant on every PR.
VERSION: str = "0.9.1.dev0"
DESCRIPTION: str = "A Python package for the Item Response Warehouse (IRW)"

__all__ = [
    "MAIN_REFS",
    "SIM_REF", 
    "COMP_REF",
    "NOM_REF",
    "CONJ_REFS",
    "RANK_REFS",
    "COV_REF",
    "META_REF",
    "ITEMTEXT_REFS",
    "META_TABLES",
    "SOURCES",
    "SOURCE_ALIASES",
    "normalize_source",
    "SOURCE_META_TABLES",
    "TAG_SOURCES",
    "COLLECTION_SOURCES",
    "PACKAGE_NAME",
    "VERSION",
    "DESCRIPTION",
]
