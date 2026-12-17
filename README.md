# `irw`: A Python Package for the Item Response Warehouse

This repository hosts the Python package `irw`, which provides programmatic access to the [Item Response Warehouse (IRW)](https://itemresponsewarehouse.org/), an open repository of harmonized item response data hosted on Redivis.

Project map: [`ARCHITECTURE.md`](https://github.com/ben-domingue/irw/blob/main/ARCHITECTURE.md) in `ben-domingue/irw` — which repo owns
what, where the data lives, and which document is authoritative when two disagree.

## Installation

**Recommended: Use a virtual environment** (prevents conflicts with other packages):

```bash
# Create and activate a virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install the package
python -m pip install --upgrade pip
python -m pip install irw
```

To upgrade an existing install:

```bash
python -m pip install --upgrade irw
```

### Development install

To run against unreleased code on `main`:

```bash
python -m pip install "git+https://github.com/itemresponsewarehouse/Python-pkg.git"
```

`main` always declares a development version (`X.Y.Z.devN`), which is higher
than the released `X.Y.Z-1` and is never a number PyPI has, so this does
upgrade an existing install. It is still pip resolving by version number
rather than by commit: two different commits on `main` carry the same
`.devN`, so moving between them wants `--force-reinstall`.

### Requirements

- Python 3.9 or higher
- pip 

If you encounter any installation issues, please [open an issue](https://github.com/itemresponsewarehouse/Python-pkg/issues).

## IMPORTANT: Redivis Authentication

The IRW tables are hosted on [Redivis](https://redivis.com), a data management platform. To access these datasets, you'll need to:

1. Have a Redivis account (create one at <https://redivis.com/?createAccount> if you don't have one).

2. Authenticate using the Redivis Python Client:
   1. When you first use a function in `irw` that connects to Redivis (e.g. `list_tables()`), a browser window will open, prompting you to sign in to your Redivis account.
   2. After signing in, click **Allow** to grant access for the Redivis Python Client.
   3. Once authentication is successful, close the browser window. You will see the message "Authentication was successful" in console.

**Note:** You only need to authenticate once per session. For detailed instructions, refer to the [Redivis Python Client documentation](https://apidocs.redivis.com/client-libraries/redivis-python).

**An account is needed here even though IRW is public, and that differs from the
R client.** The warehouse itself is openly readable — the [R
package](https://github.com/itemresponsewarehouse/Rpkg) reads tables with no
login at all — but the Redivis *Python* SDK sends an `Authorization: Bearer`
header on every request, including reads, so there is no anonymous path for this
client or for the MCP server built on it. It is a property of the SDK rather
than of IRW's permissions, so it is not something this package can work around;
it is reported upstream. If you want to read IRW without an account, use the R
client, or download a table from its page on the
[website](https://itemresponsewarehouse.org/) (under 100 MB needs no login).

In a script, a cron job or a CI runner there is nobody to complete that browser
login, so `irw` stops with an error naming what is missing rather than waiting
on it. Ask first with `irw.has_credentials()`, which is R's
`irw_has_credentials()` under another name:

```python
import irw

if not irw.has_credentials():
    raise SystemExit("set REDIVIS_API_TOKEN, or log in once interactively")
df = irw.fetch("frac20")
```

It reports that a credential is present, not that Redivis will accept it, so a
`True` followed by an authentication error is possible. To wait on the login
anyway — a script being run by hand through a pipe, say — set
`IRW_ALLOW_INTERACTIVE_LOGIN=1`.

## Usage Examples

See the `examples/` directory:
- `example.py` - Complete workflow example
- `available_methods.md` - Reference guide for all available methods

Example workflow:
```python
import irw

# Get database information
irw.info()  # Every data family, with totals

# View available tables
tables = irw.list_tables()
tables_with_metadata = irw.list_tables(include_metadata=True)

# Get table info
irw.info("agn_kay_2025")  # Table metadata

# Fetch a table
df = irw.fetch("agn_kay_2025")
# Convert to response matrix
resp_matrix = irw.long2resp(df)
checks = irw.check_resp(df)            # single-category items, sparse categories
df_again = irw.resp2long(resp_matrix)  # and back to long format

# Person-level columns (e.g. cov_group), one row per id, in the matrix's row order
covs = irw.covariates(df, align=resp_matrix)
# Coded covariates (cov_gender in {1, 2}): the source's own value labels.
# Opt-in; fetch() output never changes. 1 can mean female in one table, male in another.
irw.covariate_labels("cucchi_2018_rfq")   # table, covariate, code, label
covs = irw.covariates(df, labels=True, table="agn_kay_2025")  # labelled cov_* -> Categorical

# Item and response sets without downloading (no export quota)
sets = irw.table_sets("agn_kay_2025")  # dict: table, n_rows, items, resp, per_item

# Explore available filters
filters = irw.get_filters()  # Returns list of filter names
irw.describe_filter('construct_type')  # Get values for a specific filter

# Filter and fetch tables
filtered = irw.filter(n_responses=[1000, None], construct_type="Affective/mental health")
dfs = irw.fetch(filtered)

# Filter by psychometric property, not just shape: how far the item means spread
# across the response range, whether the items hang together, floor/ceiling share.
# Classical and model-free -- no IRT model is fitted -- so defined for every core table.
irw.filter(mean_abs_item_rest_r=[0.4, None], prop_items_extreme=0)
# Signed near zero but absolute high means a reverse-keyed scale: IRW does not
# harmonise response direction, so the gap between the two is the tell.
irw.filter(mean_item_rest_r=[None, 0.1], mean_abs_item_rest_r=[0.3, None])

# The data families. "core" is the default and the response-data warehouses;
# "main" is accepted as an alias: it was Python's own spelling until #138.
# The others: "nom" (nominal responses, tagged), "sim", "comp", "conj", "rank"
irw.filter(source="nom", construct_type="Cognitive/educational")
irw.describe_filter("license", source="comp")
irw.filter(source="comp", n_actors=[2, 10])  # R's irw_filter_comp()

# Get BibTeX citation
irw.save_bibtex("agn_kay_2025")  # Returns BibTeX entry
irw.save_bibtex("amboseli_baboons_g1", source="comp")  # any source: core, nom, sim, comp, conj, rank
# Per-table metadata for a source (R's irw_metadata())
irw.metadata(source="conj")  # design counts, facts and topic tags per conjoint experiment
irw.conj_respondents(irw.fetch("kreps_2020_covid_vaccine", source="conj"))  # one row per person; conj_tasks() and conj_profiles() give the other two levels
irw.filter(source="conj", domain="immigration_asylum")  # the immigration conjoints; see describe_filter("domain", source="conj")
irw.metadata(source="rank")  # rankings tables (ranked-choice ballots, jury rankings): counts and the design record per table
irw.rank_compress(irw.fetch("eurovision_2016_final", source="rank"))  # positions renumbered 1..k per ranking, later repeat marks dropped; ties="keep" for tables with ties
# Download table
irw.download("agn_kay_2025", path="data.csv")

# Reassemble a study deposited as several tables (same DOI / BibTeX)
merged = irw.merge("ajaykumar_2023_nasa_tlx")  # reports N before fetching; confirm=True to be asked

# Browse collections: labelled groupings of tables
irw.collections()                     # all collections, with coverage and table counts
tabs = irw.collection("depression")   # the table names in one collection
irw.collection_members(tables="frac20")  # which collections is this table in?
irw.collection("big_five", recipes=True)  # also the build-it-yourself tables (see below)

# Simulate IRW-shaped data (no network, no Redivis quota)
sim = irw.simdata(n_id=500, n_item=20, model="2PL", seed=1)   # id / item / resp
pairs = irw.simdata_comp(n_agent=100, n_pairs=10000, nu=0.1)  # agent_a / agent_b / winner
b = irw.simu_diff(num_items=20, difficulty_pool=pool, seed=1)  # difficulties shaped like pool's (dataset / difficulty / SE)

# Swap awkward identifiers for short codes (P0001, I0001), and back again
recoded, key = irw.recode(df)         # keep `key`: it is the only record of the mapping
original = irw.decode(recoded, key)   # also decodes long2resp() column names

# Compare two models' predicted probabilities for the same 0/1 outcomes
irw.imv(preds, "p1", "p2")  # preds has resp, p1, p2; the gain from p1 to p2 (not symmetric)

# Check your own table against the IRW format before depositing it
report = irw.validate("my_table.csv")  # needs `pip install irw-validate`
report.ok                              # False if anything blocks

# Which version of IRW is this? (cite this number)
irw.version()                         # newest IRW version and its dataset pins
irw.version("2026-08-01")             # what was live on that date
irw.version(version=332)              # exactly what v332 held

# Read the corpus as one IRW version held it, for the rest of the session
irw.use_version(332)                  # every dataset pinned to its v332 tag
df = irw.fetch("gilbert_meta_12")     # v332's copy, today and next year
irw.get_version()                     # the Redivis tag each dataset is read at
irw.set_version("irw_meta", "v19.3")  # or pin a single dataset
irw.reset_version()                   # back to the current release
```

## Caching and releases

Table listings and metadata are cached in memory so repeated calls do not
re-query Redivis. The cache is keyed on each dataset's current version tag, so
a release invalidates it: a process that has been running since before a
release does not go on serving what the release withdrew. That matters most
for item text, where withdrawals are how IRW stops distributing instrument
wording it may not distribute.

Version tags are re-checked at most once every 300 seconds per dataset. Set
`IRW_VERSION_TTL_SECONDS` to change that window -- `0` re-checks on every
lookup, at the cost of one small metadata request each time. To drop
everything cached in the current process:

```python
from irw.utils.redivis.cache import metadata_cache
metadata_cache.clear()
```

### Tables on disk

`fetch()` and `itemtext()` also keep every table they download on disk, so a
new process does not export it again. Every export counts against Redivis'
30-day export cap. A copy is used for as long as the table is unchanged:
it is filed under the table's Redivis content hash, and a fetch still asks
Redivis for the table first, so a rebuilt table is downloaded again and a
withdrawn one is never served from disk. The R package reads and writes the
same files.

```python
irw.cache_dir()             # ~/.cache/irw, ~/Library/Caches/irw, or %LOCALAPPDATA%\irw\Cache
irw.cache_info()            # one row per cached table, with its size
irw.clear_cache("lessR_Mach4")  # or clear_cache() for everything
irw.set_cache(False)        # this session; IRW_CACHE=0 for all of them
```

Set `IRW_CACHE_DIR` to put the cache somewhere else. Only whole tables are
saved: a `max_rows` or `columns` fetch of a table that is not cached yet goes
to Redivis and saves nothing, but a table already cached serves both
locally.

A version pin (`use_version()`, `set_version()`, `reset_version()`) clears the
whole in-process cache, and pinned dataset handles are cached under keys that
name their pins, so a pinned session is never served data cached from the
current release, or the reverse. Unpinning means the current release's
metadata is downloaded again.

## Tables you build yourself

Some sources are free to download but IRW may not repost them (no licence, or
terms that ask for links rather than copies): the General Social Survey, the
European Social Survey and others. For these the `irw` repository keeps a
recipe, an R script that builds the IRW-format table from your own download,
plus a fingerprint of IRW's copy. They are not on Redivis, so `fetch()` raises
`irw.IRWRecipeTable` with instructions instead of returning them.

```python
irw.recipes()                          # what can be built, and what you need
irw.recipe_info("gss_wordsum")
# build in R: irw::irw_build("gss_wordsum"), which writes gss_wordsum.csv
irw.verify("gss_wordsum", "gss_wordsum.csv")   # counts and hash vs IRW's copy
```

Building is R-only. `verify()` checks counts (rows, participants, items, sum
and missing count of `resp`) for a data frame, and the SHA-256 as well for the
CSV the recipe wrote. Set `IRW_RECIPES_REF` to a commit to pin the list.

Recipe tables can belong to collections, but stay out of `irw.collection()` and
`irw.collection_members()` unless you pass `recipes=True`, so every name a
default call returns can be fetched. `irw.collections()` counts them apart, in
`n_recipe_tables`.

## Validating your own data

`irw.validate()` checks a table against the IRW format standard — the rules in
`datastandard.md` — and reports what would block a deposit. It uploads nothing
and contacts nothing.

```python
import irw, irw_validate

report = irw.validate("my_table.csv")     # or a DataFrame
report.ok                                  # False if anything blocks
print(irw_validate.format_report(report))
```

The checks live in a separate package, `irw-validate`, which is not installed
with this one:

```
pip install irw-validate          # or: pip install irw[validate]
```

It is kept separate on purpose. This package is a read client and most of its
users never deposit anything, so the checker is fetched only by those who need
it — and it needs pandas and nothing else: no Redivis account, no credentials,
no network. `irw.validate()` raises an `ImportError` naming that command if it
is missing.

Severity depends on the profile: `profile="upload"` (the default) is the
deposit gate, and `profile="core"` is the five-check subset that IRW's
standalone R script implements, for agreement between the two.

## MCP server

IRW can run as a local, read-only Model Context Protocol server for an
MCP-capable research assistant (issue ben-domingue/irw#1713). Nine tools:

| Tool | What it does | Costs Redivis quota? |
|---|---|---|
| `search_tables` | free-text search plus `irw.filter()`'s own filters, passed straight through; a summary card per hit, each saying whether it is `tagged` | no |
| `describe_filter` | what one filter means and which values it takes | no |
| `describe_table` | statistics, tags, bibliography, and the source value labels of coded `cov_*` columns for one table | no |
| `get_processing_notes` | the header of the script that built the table, from the IRW GitHub repository (found by name, or through the repository's table-to-script index when the script is named for something else): whether `id` links across waves, what a `cov_*` means, what was excluded | no (no login either) |
| `describe_columns` | what each column means and where that is written, as the table's web page shows it (`column_docs.csv`, ben-domingue/irw#2763): the IRW data standard's definition (`cluster_id`, `treat`, ...), the source column the build script renamed it from (`source_column`, with the line), a covariate's value labels, or `documented: false` with the source link as the codebook. Tables newer than the weekly rebuild are scanned live | no |
| `fetch_table` | a bounded page of rows, bounded on the wire | a page |
| `get_itemtext` | a bounded page of item text with a `rights` object: response-data licence, the instrument-rights rule, and the table's public notes | small |
| `list_collections` | the labelled collections | no |
| `get_citation` | BibTeX for the original data producers | no |

`search_tables` does not define its own filter vocabulary. It takes a `filters`
object, checks the names against `irw.get_filters()` and hands it to
`irw.filter()`, so the server cannot drift from the package and cannot offer a
smaller filter set than it has. `describe_filter` exposes
`irw.describe_filter()` so an assistant can look up a tag vocabulary rather
than guess at a spelling. One deliberate difference from `irw.filter()`: no
default `density` filter is applied, because its `[0.5, 1]` default silently
removes sparse tables from a search nobody asked to be about density.

Every response carries an observed `irw_version` and `irw_released_at` when
the public manifest is available, plus `retrieved_at`. This does not pin reads
from independently versioned Redivis tables: `data_pinned` is explicitly false.
Processing-script links do use an immutable Git commit. The server's own
version is the `irw` package version, not the data.

The MCP server requires Python 3.10 or newer because the current MCP SDK does.
It does not make OpenAI calls and does not require an OpenAI key; the host
application is responsible for the model. Redivis authentication is still
handled by the `irw` package.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install ".[mcp]"
.venv/bin/python -c "import sys; from pathlib import Path; print(Path(sys.executable).with_name('irw-mcp'))"
```

These commands install the local checkout. For an index installation, use
`pip install "irw[mcp]>=0.1.4"` -- 0.1.4 is the first release that includes this
server. On Windows, use `.venv\Scripts\python.exe` instead.

Authenticate with Redivis **before** first use. The Redivis SDK's interactive
browser login cannot complete inside an MCP server, so the server refuses to
start a call without credentials (error code `authentication_required`) rather
than hanging.

Run one call in a regular terminal:

```bash
python -c "import irw; irw.list_tables()"
```

That signs you in through Redivis's OAuth device flow and caches the result in
`~/.redivis`. **This is the way to do it.** The access token it stores is
short-lived and rotates, the credential is yours rather than shared, and Redivis
can revoke it.

If you genuinely cannot use a browser -- a headless server, or CI --
`REDIVIS_API_TOKEN` in the MCP host's environment is read instead. Prefer the
browser flow where you have one: an API token is a long-lived
password-equivalent with no expiry, and the Redivis SDK itself emits a
deprecation warning when one is used from an interactive session.

Configure an MCP host to start the installed launcher by its absolute path.
Add the `irw` entry to any existing `mcpServers` object; do not replace other
servers. Tokens set in a terminal are not necessarily inherited by a desktop
application: configure the host's environment without committing secrets.

```json
{
  "mcpServers": {
    "irw": {
      "command": "/absolute/path/to/.venv/bin/irw-mcp",
      "args": []
    }
  }
}
```

`fetch_table` and `get_itemtext` return bounded pages (default 100 rows,
`offset` for the next page, `has_more` and `truncated` fields; maximum 1,000
response rows and 500 item-text rows). These are storage-order previews, not
random samples. Follow `next_offset`; a full page does not prove another row
exists. Ordinary response-data windows are bounded on the wire:
`fetch_table` passes `max_rows` and `columns` to `irw.fetch()`, which hands
both to Redivis's read session. Each page reads `offset + limit` rows, including
the prefix discarded for later pages; this sum is capped at 10,000. Item text
may require fetching an entire text shard before paging. Rows come back
columnar -- `columns` names the fields and each entry of `rows` is a list of
values in that order -- which is about half the response size of repeating
every column name on every row.

Because only the window is downloaded, `total_rows` is `null` and `has_more`
reports whether the window came back full; `total_rows_estimate` carries the
catalogue's response count. Claiming the window size as the table's size would
be the more convenient answer and the wrong one.

`wide=true` and `dedup=true` are the exception. Both are computed over the
whole table -- dedup can only drop the duplicates it can see, and the reshape
uses whatever rows it is given -- so they cannot be bounded to a page. Those
calls download the table, say so in `warnings`, and are refused above
1,000,000 responses (error `table_too_large`) or when size is unknown
(`table_size_unknown`), following the size threshold the agents
briefing (`llms.txt`) gives researchers.

Responses have a 256 KiB application-JSON limit. Pages shrink only by complete
records and include `next_offset`; indivisible oversized records return an
error, not shortened wording or citations. `columns` selects output columns,
including item columns after `wide=true` reshaping. Numeric filter values must
be finite numbers or one/two-element numeric lists; malformed filters fail.

Processing notes are best-effort header extraction, not a complete execution
trace or proof of suitability. Ambiguous script families are reported without
choosing a script. Item text distinguishes `available`, `unavailable`, and
`fetch_failed`; an expected text retrieval failure is not an empty dataset.

The tool descriptions carry the traps the briefing documents: tags are
incomplete, so an untagged table is not a non-match; `longitudinal` is a grep
of the variable string; response direction is not recoded across items;
duplicate id-item rows can be real data; and the deposit licence is not an
instrument licence. The per-filter caveats come from the package's own
`FILTER_DESCRIPTIONS`, so a caveat added there reaches an assistant without
anyone editing the server. Item text may be reconstructed or incomplete;
verify it against the original source, and read `rights.public_notes`
(withdrawn wording, machine translations, known mismatches) before using it.

`rights.response_data_license` is IRW's **Derived License** for the response
data. IRW records an `Original License` for the source deposit separately, and
it is not carried in the metadata the package reads, so `rights` reports it as
`null` with a note rather than passing the derived licence off as an answer
about the source.

The process uses stdio, so it is intended to be launched by a local MCP host.
It is not a hosted HTTP endpoint and cannot be called directly by a static
GitHub Pages browser widget.

## Development

### Setting up Development Environment

1. **Clone the repository**:
   ```bash
   git clone https://github.com/itemresponsewarehouse/Python-pkg.git
   cd Python-pkg
   ```

2. **Create a virtual environment**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install development dependencies**:
   ```bash
   pip install -e .
   ```

## Feedback and Contributions

If you encounter issues or have suggestions for improving `irw`, please submit them on the [GitHub Issues page](https://github.com/itemresponsewarehouse/Python-pkg/issues). Contributions are welcome!
