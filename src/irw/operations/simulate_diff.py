"""Simulate item difficulties with the empirical shape of real IRW items.

Ports `irw_simu_diff()` from `Rpkg/R/simu_diff.r` (issue #25). The method is
Zhang, Liu, Molenaar & Domingue (2025), *Realistic Simulation of Item
Difficulties* (https://doi.org/10.31234/osf.io/jbhxy_v1): pick one dataset from
a pool of difficulty estimates, put 1000 normal draws around each estimate
using its standard error, smooth that mixture with a Gaussian kernel density,
and sample new difficulties from it by inverse CDF.

The smoothing step is R's `density()` reproduced exactly -- the `bw.nrd0`
bandwidth, linear binning, FFT convolution and the 10000-point output grid --
so that handed the same mixture, both languages build the same CDF and invert
it to the same numbers. `tests/test_simu_diff.py` checks that against values
R 4.4 printed. The random draws themselves follow `simdata()`'s promise: the
same *distribution* as R, not the same numbers (see `simulate.py`).

The default pool is R's built-in `diff_long`. A pip package has no `data()`,
so it is fetched as CSV from the `irw` repository once per session, the way
`operations/version.py` fetches the version manifest (`load_diff_long()`).

Deliberate divergences from R, all of which narrow what is accepted or remove
an R failure mode:

- **No NA outputs.** R inverts the CDF with `approxfun(..., rule = 1)`, which
  returns NA for any uniform below the first CDF value. Here those draws take
  the grid's lowest point instead. The first CDF value is tiny (about 2e-8 on
  the R reference input), so this changes what R would return for almost no
  draws -- but a NA difficulty fed into `simdata(b=...)` is an error.
- **Unknown ``irw_names`` are refused**, not silently dropped. R errors only
  when *none* of the names match; one typo in a list of five quietly shrinks
  the pool. An empty ``irw_names`` is refused too, with a message rather
  than a sampler error.
- **``irw_names`` together with ``difficulty_pool`` is refused.** R ignores
  ``irw_names`` when a pool is supplied.
- **Non-finite difficulties and negative or non-finite standard errors are
  refused** up front. In R they surface later as an `rnorm` warning and a
  `density()` error about missing values.
- **Seeding does not touch the global stream**, as in `simdata()`.
"""

from __future__ import annotations

import io
import urllib.error
import urllib.request
from typing import Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd

#: Columns a difficulty pool must have, as in R.
POOL_COLUMNS = ("dataset", "difficulty", "SE")

#: R's `diff_long`, as CSV in the `irw` repository. As with the version
#: manifest, the path is ``metadata/``: that repository's root is the directory
#: that appears as ``src/`` in a local working copy.
DIFF_LONG_URL = (
    "https://raw.githubusercontent.com/ben-domingue/irw/main/"
    "metadata/diff_long.csv"
)

#: `diff_long`'s columns, in R's order.
DIFF_LONG_COLUMNS = ("dataset", "item", "difficulty", "SE")

#: Session cache. One download per process.
_DIFF_LONG: Optional[pd.DataFrame] = None

#: Draws placed around each difficulty estimate (R: ``rnorm(1000, ...)``).
DRAWS_PER_ITEM = 1000

#: Points in the density grid the CDF is built on (R: ``density(n = 10000)``).
GRID_POINTS = 10000


def _bw_nrd0(x: np.ndarray) -> float:
    """R's `bw.nrd0()`, Silverman's rule of thumb, including its fallbacks."""
    hi = float(np.std(x, ddof=1))
    q75, q25 = np.percentile(x, [75, 25])  # numpy's default is R's type 7
    lo = min(hi, float(q75 - q25) / 1.34)
    # R: if (!lo) (lo <- hi) || (lo <- abs(x[1L])) || (lo <- 1)
    if not lo:
        lo = hi or abs(float(x[0])) or 1.0
    return 0.9 * lo * x.size ** (-0.2)


def _bin_dist(x: np.ndarray, lo: float, up: float, n: int) -> np.ndarray:
    """R's C-level `BinDist`: linear binning of equal-weight points.

    Returns a vector of length ``2 * n`` -- the upper half stays zero and is
    the padding the circular FFT convolution needs.
    """
    weight = 1.0 / x.size
    delta = (up - lo) / (n - 1)
    pos = (x - lo) / delta
    ix = np.floor(pos).astype(np.int64)
    fx = pos - ix

    y = np.zeros(2 * n)
    inside = (ix >= 0) & (ix <= n - 2)
    y += np.bincount(ix[inside], weights=weight * (1 - fx[inside]), minlength=2 * n)
    y += np.bincount(ix[inside] + 1, weights=weight * fx[inside], minlength=2 * n)
    # Points that fall just outside the binning range keep the share that
    # lands inside it, exactly as BinDist does.
    left = ix == -1
    y[0] += weight * fx[left].sum()
    right = ix == n - 1
    y[n - 1] += weight * (1 - fx[right]).sum()
    return y


def _r_density(x: np.ndarray, n: int = GRID_POINTS) -> Tuple[np.ndarray, np.ndarray]:
    """R's `density(x, n = n)` with its defaults: Gaussian kernel, `bw.nrd0`,
    ``cut = 3``, ``ext = 4`` and the R >= 4.4 grid coordinates.

    Returns the grid and the density values on it (R's ``$x`` and ``$y``).
    """
    bw = _bw_nrd0(x)
    if not np.isfinite(bw) or bw <= 0:
        raise ValueError("Could not choose a positive bandwidth for this pool.")

    n_user = n
    n_fft = max(n, 512)
    if n_fft > 512:
        n_fft = int(2 ** np.ceil(np.log2(n_fft)))

    start = float(x.min()) - 3 * bw
    stop = float(x.max()) + 3 * bw
    lo = start - 4 * bw
    up = stop + 4 * bw

    y = _bin_dist(x, lo, up, n_fft)
    kords = np.linspace(0.0, (2 * n_fft - 1) / (n_fft - 1) * (up - lo), 2 * n_fft)
    kords[n_fft + 1:] = -kords[n_fft - 1:0:-1]
    kords = np.exp(-0.5 * (kords / bw) ** 2) / (bw * np.sqrt(2 * np.pi))
    # numpy's ifft divides by the length, which is R's `/ length(y)`.
    conv = np.fft.ifft(np.fft.fft(y) * np.conj(np.fft.fft(kords)))
    dens = np.maximum(0.0, conv.real[:n_fft])

    xords = np.linspace(lo, up, n_fft)
    grid = np.linspace(start, stop, n_user)
    return grid, np.interp(grid, xords, dens)


def _inverse_cdf_sample(
    mixture: np.ndarray, num_items: int, rng: np.random.Generator
) -> np.ndarray:
    """Smooth the mixture, build its CDF on the grid, and invert uniforms."""
    grid, dens = _r_density(mixture)
    cdf = np.cumsum(dens) / dens.sum()
    # np.interp clamps below cdf[0] where R's approxfun returns NA; see the
    # module docstring.
    return np.interp(rng.random(num_items), cdf, grid)


def _check_count(value: object, name: str) -> int:
    if (isinstance(value, bool) or not isinstance(value, (int, np.integer))
            or value < 1):
        raise ValueError(f"'{name}' must be a positive integer, got {value!r}.")
    return int(value)


def _check_pool(pool: object) -> pd.DataFrame:
    """Validate a difficulty pool and return the three columns it needs."""
    if not isinstance(pool, pd.DataFrame):
        raise TypeError(
            "'difficulty_pool' must be a pandas DataFrame with columns "
            f"{', '.join(POOL_COLUMNS)}; got {type(pool).__name__}."
        )
    missing = [c for c in POOL_COLUMNS if c not in pool.columns]
    if missing:
        raise ValueError(
            "Difficulty pool must contain columns: "
            f"{', '.join(POOL_COLUMNS)} (missing: {', '.join(missing)})."
        )
    if pool.empty:
        raise ValueError("Difficulty pool has no rows.")
    out = pool.loc[:, list(POOL_COLUMNS)].copy()
    if out["dataset"].isna().any():
        raise ValueError("Difficulty pool has missing values in 'dataset'.")
    for col in ("difficulty", "SE"):
        try:
            out[col] = pd.to_numeric(out[col]).astype(float)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Difficulty pool column '{col}' is not numeric.") from exc
        if not np.all(np.isfinite(out[col].to_numpy())):
            raise ValueError(
                f"Difficulty pool column '{col}' contains missing or non-finite values."
            )
    if (out["SE"] < 0).any():
        raise ValueError("Difficulty pool column 'SE' contains negative values.")
    return out


def load_diff_long(refresh: bool = False) -> pd.DataFrame:
    """The IRW difficulty pool: R's built-in `diff_long` dataset.

    Downloaded once per session from the `irw` repository rather than shipped
    in the wheel -- the route issue #25 leans towards, with
    `operations/version.py` as the precedent. R bundles it as
    `Rpkg/data/diff_long.rda`; this reads the same table as CSV.
    """
    global _DIFF_LONG
    if _DIFF_LONG is not None and not refresh:
        return _DIFF_LONG

    try:
        with urllib.request.urlopen(DIFF_LONG_URL, timeout=30) as response:
            body = response.read().decode("utf-8")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(
            f"Could not download the IRW difficulty pool from\n  {DIFF_LONG_URL}\n"
            f"({exc}). Check your internet connection, or pass your own pool "
            "as difficulty_pool= (columns dataset, difficulty, SE)."
        ) from exc

    frame = pd.read_csv(io.StringIO(body), dtype={"dataset": str, "item": str})
    found = tuple(frame.columns)
    if found[:len(DIFF_LONG_COLUMNS)] != DIFF_LONG_COLUMNS:
        # Written by one repository and read by an installed package, so the
        # two can drift; a guessed column mapping would be worse than an error.
        raise RuntimeError(
            "The IRW difficulty pool does not have the expected columns. "
            "This package may be out of date; please report it at "
            "https://github.com/itemresponsewarehouse/Python-pkg/issues\n"
            f"  expected: {list(DIFF_LONG_COLUMNS)}\n  found:    {list(found)}"
        )
    _DIFF_LONG = frame
    return frame


def simu_diff(
    num_items: int = 10,
    num_replications: int = 1,
    irw_names: Optional[Union[str, Sequence[str]]] = None,
    difficulty_pool: Optional[pd.DataFrame] = None,
    seed: Optional[int] = None,
) -> Union[np.ndarray, pd.DataFrame]:
    """
    Simulate item difficulties from IRW or custom difficulty pools.

    Each replication picks one dataset from the pool at random, places
    normal draws around each of its difficulty estimates (spread by the
    estimate's standard error), smooths that mixture with a kernel density
    estimate, and samples ``num_items`` new difficulties from it by inverse
    CDF (Zhang et al., 2025).

    Parameters
    ----------
    num_items : int, default 10
        Number of item difficulties to simulate per replication.
    num_replications : int, default 1
        Number of replications. Each one draws its dataset afresh.
    irw_names : str or sequence of str, optional
        Restrict the IRW pool to these datasets. Every name must be in the
        pool, and an empty selection is an error. Cannot be combined with
        ``difficulty_pool``.
    difficulty_pool : pandas.DataFrame, optional
        Your own pool, with columns ``dataset``, ``difficulty`` and ``SE``.
        Replaces the IRW pool. Without it, the IRW pool (R's ``diff_long``,
        see ``load_diff_long()``) is downloaded once per session.
    seed : int, optional
        Reproducible within Python. Same distribution as R, not the same
        numbers; see the module docstring.

    Returns
    -------
    numpy.ndarray or pandas.DataFrame
        With ``num_replications=1``, an array of ``num_items`` difficulties.
        Otherwise a frame with columns ``replication`` (1-based) and
        ``difficulty``, ``num_items`` rows per replication -- the same two
        shapes R returns.

    References
    ----------
    Zhang, L., Liu, Y., Molenaar, D., & Domingue, B. (2025). Realistic
    Simulation of Item Difficulties. https://doi.org/10.31234/osf.io/jbhxy_v1

    Examples
    --------
    >>> import pandas as pd
    >>> import irw
    >>> pool = pd.DataFrame({"dataset": "x", "difficulty": [-0.2, 0.1],
    ...                      "SE": [0.1, 0.2]})
    >>> irw.simu_diff(num_items=5, difficulty_pool=pool, seed=1).shape
    (5,)
    >>> sims = irw.simu_diff(num_items=5, num_replications=3,
    ...                      difficulty_pool=pool, seed=1)
    >>> sims.columns.tolist(), len(sims)
    (['replication', 'difficulty'], 15)
    """
    num_items = _check_count(num_items, "num_items")
    num_replications = _check_count(num_replications, "num_replications")

    if difficulty_pool is not None:
        if irw_names is not None:
            raise ValueError(
                "'irw_names' filters the IRW pool and cannot be combined with "
                "'difficulty_pool'; filter your pool before passing it."
            )
        pool = _check_pool(difficulty_pool)
    else:
        names = None
        if irw_names is not None:
            names = [irw_names] if isinstance(irw_names, str) else list(irw_names)
            if not names:
                # Easy to hit when the names come from a filter that matched
                # nothing; without this the sampler fails with "high <= 0".
                raise ValueError(
                    "'irw_names' is empty; pass at least one dataset name, "
                    "or leave it as None to use the whole IRW pool."
                )
        pool = _check_pool(load_diff_long())
        if names is not None:
            unknown = sorted(set(names) - set(pool["dataset"]))
            if unknown:
                raise ValueError(
                    "Not in the IRW difficulty pool: " + ", ".join(unknown)
                )
            pool = pool[pool["dataset"].isin(names)]

    rng = np.random.default_rng(seed)
    datasets = pd.unique(pool["dataset"])
    # observed=True: a categorical 'dataset' column would otherwise make
    # pandas 2 warn (and older pandas build empty groups for unused levels).
    groups = {
        name: frame
        for name, frame in pool.groupby("dataset", sort=False, observed=True)
    }

    draws = []
    for _ in range(num_replications):
        chosen = groups[datasets[rng.integers(datasets.size)]]
        mixture = rng.normal(
            loc=chosen["difficulty"].to_numpy()[:, np.newaxis],
            scale=chosen["SE"].to_numpy()[:, np.newaxis],
            size=(len(chosen), DRAWS_PER_ITEM),
        ).ravel()
        draws.append(_inverse_cdf_sample(mixture, num_items, rng))

    if num_replications == 1:
        return draws[0]
    return pd.DataFrame(
        {
            "replication": np.repeat(np.arange(1, num_replications + 1), num_items),
            "difficulty": np.concatenate(draws),
        }
    )
