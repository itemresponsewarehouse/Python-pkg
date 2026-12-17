# Developer notes

Internal documentation for contributors to the `irw` Python package.

## Sharding, and why these are lists

**Redivis caps any dataset at 1000 tables.** That is the only reason IRW spans
several datasets, and it applies to item text as well as response data. So there
are two shard lists in `src/irw/config.py`, `MAIN_REFS` and `ITEMTEXT_REFS`, and
they behave identically: declared oldest-to-newest, searched newest-first, an
unopenable shard skipped rather than fatal.

## Discovery: the ref lists are a floor, not the whole truth

Since 2026-10-20, `utils/redivis/shard_discovery.py` reads the Redivis
organization catalog once per process
(`GET /api/v1/organizations/datapages/datasets` — documented, public, no
credentials) and appends any shard that continues a family already in
`config.py`. A shard seeded after a release used to be invisible to every
installed copy, and invisible *silently*: absent from the ref list, it was
never opened, never listed and never warned about, so `list_tables()`,
`metadata()` and `filter()` just came back short. The seventh core warehouse
released on 2026-10-15 with 761 tables that no released client could see
(ben-domingue/irw#3091).

Verified live against the warehouse with `MAIN_REFS` truncated to six — the
same numbers the R package produces, which is the point of keeping both
clients on one rule:

| configured | discovery | `list_tables()` |
|---|---|---|
| 6 shards | off | 5,689 |
| 6 shards | **on** | **6,450** |
| 7 shards | off | 6,450 |

**Edit `config.py` anyway.** Discovery is a safety net for users on an old
release, not a substitute for the config:

- it extends a family, it never invents one, so a *new family* still needs
  everything below;
- it adopts a shard only once that shard has a published version and is
  publicly readable;
- the filter vocabularies, docs and shard ordering still come from `config.py`;
- `sim`, `comp` and `nom` are single refs here and their initializers return
  one handle, so a continuation shard for them cannot be appended — it is
  *warned about* instead (`warn_if_extended`), which keeps the gap loud;
- off under `IRW_SHARD_DISCOVERY=0`, and silently inert with no network.

A process that discovers a shard logs a warning once, saying the installed irw
predates it.

## Resolution: the metadata already knows which shard holds a table

The shard search is newest-first and stops at the first hit, so a table in
`item_response_warehouse` costs a not-found lookup in every newer shard before
it is reached -- six of them today, one more per 1000 tables. The published
`irw_meta` `metadata` table has carried a `dataset` column naming the exact
core shard for every table since #3127, so `utils/redivis/shard_resolution.py`
reads it and puts that shard first.

Two properties keep it honest:

- **Probe first, build on a miss.** The newest shard is tried before the map is
  read, so a just-uploaded table that the metadata does not mention yet still
  resolves by search, and a fetch from the newest shard pays nothing at all --
  not even the two requests that read the metadata version, which is why the
  free path (`shard_map(build=False)`) never touches the network.
- **Reorder, never truncate.** Every shard stays in the list, so the not-found
  path is reached in exactly the cases it was before. `_search_datasets`
  enforces this: its `on_miss` hook is ignored unless what it returns is a
  permutation of what it was given.

Measured live against the warehouse (requests counted by wrapping
`redivis.common.api_request.make_request`, disk cache off):

| fetch | resolution off | resolution on |
|---|---|---|
| `immer09_immer` (shard 1), first in process | 17 requests | **18** |
| `immer09_immer`, again in the same process | 10 requests | **4** |
| `rumangkit_2026b_eh` (shard 7), first | 11 requests | 11 |
| `rumangkit_2026b_eh`, again | 4 requests | 4 |

So the first fetch of an old table costs one extra request (the map read is
~6, the lookups it replaces ~5) and about 2s more wall time, and every later
fetch in that session saves six. That trade was ruled deliberately: in these
clients, fewer round trips beats wall time (#3127). A session that has already
called `filter()`, `metadata()` or `info()` has the metadata frame cached, and
then even the first fetch is a straight saving.

The deliberate wrong case: a table that exists in two shards with stale
metadata returns the older copy. Shadowed copies are a defect either way --
`red_up`'s `ELSEWHERE` check exists to stop them arising.

Off under `IRW_SHARD_RESOLUTION=0`. The R twin is `Rpkg/R/shard-resolution.R`;
keep the two in step.

## Adding a core IRW Redivis warehouse

Core IRW response tables can span multiple Redivis datasets ("warehouses").
Within *this package*, adding another one (e.g. a 7th warehouse) means updating
`MAIN_REFS` in `src/irw/config.py` and nothing else (the constant keeps its
historical name; the `source` value it serves is `"core"`):

```python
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
    ("datapages", "item_response_warehouse_11:xxxx"),  # new warehouse
)
```

Each entry is `(redivis_user, dataset_ref)`, where `dataset_ref` is the Redivis dataset slug (e.g. `item_response_warehouse_8:8b1m`).

No other code change is needed **here** -- but this package is one of three
that declare the same dataset list, and the other two are not optional. See
[Adding a warehouse everywhere else](#adding-a-warehouse-everywhere-else)
before opening a pull request. Within the package, it automatically:

- initializes every warehouse listed in `MAIN_REFS`
- lists tables from all of them (`list_tables`, `filter`, `info`, etc.)
- searches them **newest first** when fetching or downloading (`fetch`,
  `download`), so a table present in more than one warehouse resolves to its
  most recent copy. List `MAIN_REFS` oldest-to-newest; `_order_main_datasets()`
  reverses it. This matches the R package's `.irw_order_datasources()`.
- skips a warehouse it cannot open, with a logged warning, instead of failing
  every lookup. A newly created warehouse has no released version yet and is
  unreadable with a read-only token, so **publish a release on Redivis before
  shipping a new `MAIN_REFS` entry** or its tables will silently be missing. If
  no warehouse opens at all, `_init_datasets_from_refs` raises.

## Adding an item text shard

Identical in shape, on `ITEMTEXT_REFS`:

```python
ITEMTEXT_REFS: ClassVar[Tuple[Tuple[str, str], ...]] = (
    ("datapages", "irw_text:07b6"),
    ("datapages", "irw_text_2:xxxx"),  # new shard
)
```

No other code changes are needed. `_get_itemtext_datasets()` opens and orders
them, `_list_itemtext_tables()` returns the union, and `_get_itemtext_table()`
searches newest-first — so `itemtext()` keeps working for a table in any shard.

The same trap applies, and it is the one that bites: **publish a release of the
new shard on Redivis before shipping the config entry.** An unreleased dataset
is unreadable with a read-only token, and the package skips it with a logged
warning rather than an error, so its tables are simply missing and nobody sees
a failure.

## Adding a conjoint shard

`irw_conjoint` neared the cap in October 2026, so the conjoint source is a shard
list too, on `CONJ_REFS`, with the shape and trap of the two above:
`_init_conj_datasets()` opens every entry (an unreleased one is skipped with a
logged warning), orders them newest-first, and `list_tables(source="conj")`
warns when a table name is published in more than one shard rather than merging
the copies silently. Ship the entry together with `.irw_datasource_specs$conj`
in the R package and `IRW_CONJ_DATASETS` in `ben-domingue/irw`, Rpkg first; the
irw repo's parity check compares shard order for `conj`. Where NEW conjoint
tables are uploaded is `CONJ_DEFAULT` in the irw repo's `red_up/targets.py`,
not anything here.

## Adding a rankings shard

The rankings source (`source="rank"`, `RANK_REFS`) was registered as a shard
list from day one (October 2026, ben-domingue/irw#3024): FairVote's cast vote
records alone are 657 contests, and they took the family past the 1000-table
cap on 2026-11-01: `irw_rank_2:byyj` (display name `IRW_rank 2`) was added
beside `irw_rank:93f5` (`IRW_rank`), with `irw_rank` held at about 950 tables
and new tables going to `irw_rank_2`. The reference id is what resolves each.
`_init_rank_datasets()` has the shape and trap of `_init_conj_datasets()` above,
and the checklist is the conjoint one with `irw_rank_3`,
`.irw_datasource_specs$rank`, `IRW_RANK_DATASETS`, `RANK_DEFAULT` and
`18_rankings.R` in place of their conjoint twins. Rankings tables do have
`id`/`item`/`resp`, so the core helpers (`long2resp`, `table_sets`) read them;
what they need first is `rank_compress()`, and `fetch(dedup=True)` skips them
because duplicate marks are data.

Two things must ship together with this: `IRW_TEXT_DATASETS` in
`src/metadata/redivis_config.R` (the `ben-domingue/irw` repo) and
`.irw_itemtext_specs` in the R package. A config naming a shard the other two do
not is the drift recorded as `ben-domingue/irw#1733`. The full runbook lives in
`Rpkg/inst/developer/warehouses.md`.

### Verify the change

```bash
pip install pytest

# Fast, offline checks (mocked Redivis)
python -m pytest tests/test_main_refs.py tests/test_itemtext_refs.py -v

# Live Redivis checks (network + auth required)
RUN_REDIVIS_TESTS=1 python -m pytest tests/test_redivis_integration.py -v
```

After releasing or sharing the update, ask users to **restart their Python session** so in-process caches pick up the new warehouse list.

## MCP server (issue #1713)

The optional MCP server lives in `src/irw/mcp.py` and is deliberately separate
from the core API. Install it with `pip install "irw[mcp]"` on Python 3.10 or
newer. The server uses the official MCP Python SDK over stdio and registers the
nine read-only tools documented in the package README. Every response is
stamped with `irw_version` / `irw_released_at` from `current_version()`; a
manifest failure degrades to an unpinned result with a warning, never an error.

Two sources feed the tools. `PackageBackend` wraps the public `irw` API for
everything on Redivis. `GitHubSource` reads public files with no login and no
quota: the `data/` script listing and headers (`get_processing_notes`, which
also reads `metadata/table_scripts.csv`, the IRW repository's weekly
table-to-script index, for scripts not named after their table), the
per-table notes embedded in the site's `itemtext_issues.qmd` (the `rights`
object on `get_itemtext`), and `processing_notes/validator_overrides.csv`.
Both are injectable, which is how the offline tests run without a network.

Guards happen before the call that would cost something. Missing Redivis
credentials are a structured `authentication_required` error, not a hang: the
SDK's fallback is an interactive browser login that can never complete inside
a stdio server, so `PackageBackend.ensure_ready` checks for `REDIVIS_API_TOKEN`
or `~/.redivis/python_credentials` first.

It reads that file rather than only checking that it exists (irw#2157). A
credential can be present and unusable, and the three cases need different
answers: absent, expired, or unparseable. The SDK treats an unreadable
credential file as absent and an expired one as refreshable -- but its refresh
can need a browser, and `noninteractive()` has already replaced the login
function by then, so both used to surface as one opaque failure. The gate names
which it is. It only inspects: expiry is the SDK's business, and this server is
read-only.

`fetch_table` bounds its window on the wire: it passes `max_rows` and
`columns` to `irw.fetch()`, which forwards both to Redivis's read session, so
the rows outside the page are never sent. The `FETCH_MAX_RESPONSES` guard
(1,000,000, the same number as `llms.txt` section 3) survives only for
`wide=true` and `dedup=true`, which describe the whole table and so cannot be
expressed as a page; for those it reads `n_responses` from the catalogue and
refuses before downloading.

**Do not reimplement the package inside the adapter.** `search_tables` takes a
`filters` object, validates the names against `irw.get_filters()` and passes
it to `irw.filter()`; the tool description and the per-filter caveats are
generated from `FILTER_DESCRIPTIONS`, not `describe_filter()`, because the
latter loads the metadata tables to compute each filter's values and must
not run at server startup. The first version of the server filtered
over `list_tables()` by hand, accepted five filters where the package had
nineteen, and dropped the coverage caveats `FILTER_DESCRIPTIONS` already
carried -- which is how "no match" starts reading as "no data". If a filter is
missing, add it to `irw.filter()` (see `has_item_text`), not to the adapter.

Keep stdout clean: MCP protocol messages use stdout, while diagnostics belong
on stderr. The adapter captures human-readable output and warnings emitted by
the existing package APIs and returns warnings in the structured tool result.
Do not add OpenAI or other model-provider dependencies to this package.

Tests use a fake backend and a fake GitHub source and do not require Redivis
credentials or a network. The live machine checks in `tests/test_mcp_live.py`
follow `briefing-check/` in the site repository -- every assertion is one a
silent no-op cannot satisfy -- and are opt-in:

```bash
RUN_REDIVIS_TESTS=1 python -m pytest tests/test_mcp_live.py -v
```

They download one 72-row table and nothing else.

## Collections (issue #1633)

Labelled groupings of IRW tables — study designs (`rct`, `q_matrix`), instrument
families (`big_five`), constructs (`depression`). A table can be in several.

Two Redivis tables in `irw_meta`, registered in `config.py`'s `META_TABLES`:
`collections:va83` (the registry, one row per collection) and
`collection_members:j7rp` (long, one row per `(table, collection)`).

Public surface: `irw.collections()`, `irw.collection(name)`,
`irw.collection_members()`, and `collection=` on `irw.filter()`.

Three things to know before changing any of it:

- **`get_collections_table()` is deliberately not filtered to existing tables.**
  The registry has no `table` column; filtering would empty it.
- **Membership is joined into `_table_info()` as a *list* column**, not merged
  directly — a plain merge on a long table multiplies rows per table.
  `_apply_tag_filter` handles list values, so no new filter primitive exists.
  (It did not handle them until 2026-08-29: `pd.isna()` raises on a list, which
  made the `isinstance(row_value, (list, tuple))` branch unreachable. Fixed;
  `tests/test_collections.py` pins both the list and string paths.)
- **`n_tables` is recomputed** in `irw.collections()` from live membership
  rather than read from the published registry column, which is a build-time
  count taken before live filtering.
- **Recipe tables live in a third table, `recipe_collection_members`**
  (ben-domingue/irw#3956), same columns. `collection_members` is returned as
  published (ben-domingue/irw#3127), so a recipe row there would reach every
  installed client and `fetch()` would fail on it. They appear only with
  `recipes=True` on `collection()` and `collection_members()` (which marks
  every row's `availability`), and `collections()` counts them in
  `n_recipe_tables`, never in `n_tables`.
  `get_recipe_collection_members_table()` checks the listing first: an
  irw_meta version without the table reads as empty, a failed read raises.
  Mirrors Rpkg#258.

Adding a collection needs no change here at all — it is one line in
`src/collections/registry.csv` in the main repo. That is the point of the long
format. See `Rpkg/inst/developer/collections.md`.


## Adding a warehouse everywhere else

The dataset list is declared once per language, because there are three clients
in three runtimes with no shared build:

| repo | file | carries |
|---|---|---|
| `Python-pkg` | `src/irw/config.py` | names **+ version hashes** |
| `Rpkg` | `R/redivis-config.R` | names **+ version hashes** |
| `irw` | `metadata/redivis_config.R` | dataset **names** only |

All three must list the same datasets, in the same order for the sharded
sources (`MAIN_REFS`, `ITEMTEXT_REFS`, `CONJ_REFS` and `RANK_REFS` here). The order is not cosmetic: every
client searches shards newest-first so a table resolves to its most recent copy,
and a file listing them differently would quietly resolve some tables to a stale
shard while every name still matched.

A shard added here and nowhere else is reachable from Python and invisible from
R -- and the reverse has already happened. `irw_nominal` was in both R configs
and in no Python file at all, so `source="nom"` did not exist for Python users
for months; it was found by hand rather than by anything mechanical
(`ben-domingue/irw#1733`).

The duplication is deliberate. Publishing the registry as a Redivis table was
considered and rejected: it would put a network round-trip and a bootstrap
dependency in every client's cold start, so a client that could not reach
Redivis could no longer learn its own configuration. Instead,
`irw/metadata/check_config_parity.py` compares the three on every pull request
to the `irw` repository and fails when they disagree.

**Land this package and `Rpkg` before `irw`.** The check reads both packages at
their default branch, so while a shard exists in `irw` and not yet here, it
reports a real disagreement and the `irw` pull request stays red. Merging the
two package pull requests first makes it pass. That ordering is intended, not a
limitation to work around -- during that window the configs genuinely disagree.

The full cross-repo runbook, including the Redivis and metadata steps that have
no Python side, is `Rpkg/inst/developer/warehouses.md`.

## Cadence: when to release, and what waits

Decided in [ben-domingue/irw#3091](https://github.com/ben-domingue/irw/issues/3091),
which is the decision of record; the R side's half is `inst/developer/releases.md`
in `Rpkg`.

**This package releases continuously** — on merge of anything user-visible.
PyPI imposes no frequency norm, so the Python client can track the warehouse
closely. The R package cannot: CRAN's policy asks an established package for no
more than one release every one to two months, so `irw` on CRAN goes out four
times a year (mid-March, mid-June, mid-September, mid-December). The two
packages are therefore on different clocks by design, and do not release
together.

**One rule couples them.** A release that changes *corpus reach* — a new shard,
a new family, anything that changes which tables a user can see — does not go
out unless the matching R change is on `main` and queued for the next CRAN cut.
The R README carries a note about what the CRAN version lacks; that note is
honest only if the R change exists. Shipping reach to PyPI first and leaving R
to catch up turns it into a stale apology.

This does not apply to fixes, new functions or anything that errors loudly when
missing — those go out when they are ready, as they always have.

## Cutting a release

The package is on PyPI as [`irw`](https://pypi.org/project/irw/). Users install
`pip install irw`; `pip install git+https://...` still works and is now the
development install.

1. **Bump both version literals in one PR** — `pyproject.toml` `[project]
   version` and `VERSION` in `src/irw/config.py`. Between releases these carry
   a `.devN` suffix, so a release PR is where the suffix comes off:
   `0.8.0.dev0` → `0.8.0`. `tests/test_version_string.py` fails if the two
   disagree, so this is one commit, not two.
2. Merge it, and let `tests.yml` go green on `main`.
3. `git tag vX.Y.Z && git push origin vX.Y.Z`.
4. **Bump `main` to the next development version** — `0.8.1.dev0` — in a
   follow-up PR, before anything else merges. The `version` job in `tests.yml`
   fails until you do, which is the point: `main` must never declare a number
   that is already on PyPI.

The tag fires `.github/workflows/release.yml`, which builds, runs
`twine check`, publishes to PyPI, and creates the GitHub release with the
artifacts attached. There is no other step.

**`main` must never declare a published number.** This is the other half of
the same failure and it is the one that hides: both literals agree, the tag
machinery is happy, and `pip install git+https://...` resolves a version it
already has, skips even under `--upgrade`, and reports success. Anyone told to
install from the repo to get a fix gets the release. `main` sat like that from
2026-10-18 to 2026-10-26 (#125). The `.devN` suffix makes it unrepresentable
rather than caught, and `.github/scripts/check_unpublished_version.py` -- the
`version` job on every PR -- asserts it against PyPI's simple index, skipping
if PyPI is unreachable so an outage cannot block a merge.

**Never move a tag onto an unbumped commit.** A fix that lands on `main` without
a version bump does not reach anyone: pip resolves the version, sees it already
installed and skips even under `--upgrade`. That is not hypothetical — it left
Rpkg v1.1.2 broken against `irw_meta` v21.0 for three days (`Rpkg#153`).
`.github/scripts/check_release_version.py` runs before the build and refuses a
tag that disagrees with either literal; run it locally with the tag you intend
to push if you want the check early.

**PyPI version numbers are burn-once.** A number cannot be re-uploaded, even
after the release is deleted. To rehearse without spending one, run `release`
via `workflow_dispatch` — that does everything except the upload.

**Authentication is Trusted Publishing (OIDC), not a token.** There is no
credential in this repository. PyPI is configured to trust
`itemresponsewarehouse/Python-pkg`, workflow `release.yml`, environment `pypi`
— so renaming the workflow file or the environment breaks publishing until the
publisher entry is updated at
<https://pypi.org/manage/project/irw/settings/publishing/>.
