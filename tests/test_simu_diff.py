"""simu_diff() must build the CDF R builds, and sample the distribution R samples.

Port of `irw_simu_diff()` (issue #25). Two kinds of check, as in
`test_simulate.py`:

- **Exact, against R.** The kernel-density step is deterministic given its
  input, so it is compared number for number with what R printed. The input is
  RNG-free (normal quantiles at `ppoints()`), so it is the same in both
  languages without shipping a fixture. To regenerate the reference values:

      x <- c(qnorm(ppoints(500), -1, 0.3), qnorm(ppoints(300), 1.2, 0.5))
      d <- density(x, n = 10000)
      cdf <- cumsum(d$y) / sum(d$y)
      inv <- approxfun(cdf, d$x, ties = "ordered")
      sprintf("%.17g", c(d$bw, d$x[c(1, 2500, 5000, 7500, 10000)],
                         d$y[c(1, 2500, 5000, 7500, 10000)], cdf[1],
                         inv(c(0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999)))))

  The values below are from R 4.4.1. R 4.4.0 changed `density()`'s grid
  coordinates (`old.coords = FALSE`); the port follows the current behaviour.

- **Distributional.** The random draws are R's distribution, not R's numbers,
  so they are checked against what the method implies, with tolerances well
  outside Monte Carlo error at the sample sizes used.

No network: tests pass their own pool, or mock the download of the default one.
"""

import warnings
from statistics import NormalDist

import numpy as np
import pandas as pd
import pytest

import irw
from irw.operations.simulate_diff import (
    _bw_nrd0,
    _inverse_cdf_sample,
    _r_density,
    simu_diff,
)

TOY_POOL = pd.DataFrame(
    {"dataset": "x", "difficulty": [-0.2, 0.1], "SE": [0.1, 0.2]}
)


def _ppoints(n):
    a = 3 / 8 if n <= 10 else 0.5
    return (np.arange(1, n + 1) - a) / (n + 1 - 2 * a)


def _qnorm(p, mean, sd):
    dist = NormalDist(mean, sd)
    return np.array([dist.inv_cdf(v) for v in p])


def _reference_input():
    return np.concatenate([
        _qnorm(_ppoints(500), -1.0, 0.3),
        _qnorm(_ppoints(300), 1.2, 0.5),
    ])


# --- exact parity with R's density() and approxfun() ------------------------

R_BW = 0.26800904187834196
R_INDEX = [1, 2500, 5000, 7500, 10000]  # 1-based, as R printed them
R_X = [-2.73109681748537, -1.1808811488978304, 0.36995485409090501,
       1.9207908570796404, 3.4716268600683748]
R_Y = [3.8541262244949825e-05, 0.56023144376577849, 0.092196926532126189,
       0.11764834028534149, 2.3939687066481094e-05]
R_CDF_1 = 2.3908585255690913e-08
R_U = [0.001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999]
R_INV = [-2.1803646992391514, -1.862266427184565, -1.4003464453779564,
         -1.1022257421895365, -0.66203966103841383, 0.95533589894485227,
         1.5530688981814784, 2.2955637845536856, 2.765564096656314]


def test_bandwidth_matches_r_bw_nrd0():
    assert _bw_nrd0(_reference_input()) == pytest.approx(R_BW, rel=1e-12)


def test_density_grid_and_values_match_r():
    grid, dens = _r_density(_reference_input())
    assert grid.shape == dens.shape == (10000,)
    idx = [i - 1 for i in R_INDEX]
    np.testing.assert_allclose(grid[idx], R_X, rtol=0, atol=1e-12)
    # Relative: the tails are around 1e-5, where an absolute tolerance would
    # pass anything.
    np.testing.assert_allclose(dens[idx], R_Y, rtol=1e-9)


def test_inverse_cdf_matches_r_approxfun():
    grid, dens = _r_density(_reference_input())
    cdf = np.cumsum(dens) / dens.sum()
    assert cdf[0] == pytest.approx(R_CDF_1, rel=1e-9)
    np.testing.assert_allclose(np.interp(R_U, cdf, grid), R_INV, rtol=0, atol=1e-10)


def test_bandwidth_fallbacks_follow_r():
    # sd and IQR both zero: R falls back to abs(x[1]), then to 1.
    assert _bw_nrd0(np.full(1000, 2.0)) == pytest.approx(0.9 * 2.0 * 1000 ** -0.2)
    assert _bw_nrd0(np.zeros(1000)) == pytest.approx(0.9 * 1000 ** -0.2)


class _FixedUniforms:
    def __init__(self, values):
        self.values = np.asarray(values, dtype=float)

    def random(self, size):
        assert size == self.values.size
        return self.values


def test_uniforms_below_the_first_cdf_value_are_not_nan():
    # R's approxfun returns NA here; the port takes the grid's lowest point.
    x = _reference_input()
    grid, _ = _r_density(x)
    out = _inverse_cdf_sample(x, 2, _FixedUniforms([0.0, 1e-12]))
    assert np.all(np.isfinite(out))
    np.testing.assert_allclose(out, grid[0])


# --- shape ------------------------------------------------------------------

def test_one_replication_returns_a_vector_like_r():
    out = simu_diff(num_items=7, difficulty_pool=TOY_POOL, seed=1)
    assert isinstance(out, np.ndarray)
    assert out.shape == (7,)
    assert np.all(np.isfinite(out))


def test_several_replications_return_a_frame_like_r():
    out = simu_diff(num_items=4, num_replications=3, difficulty_pool=TOY_POOL, seed=1)
    assert isinstance(out, pd.DataFrame)
    assert list(out.columns) == ["replication", "difficulty"]
    assert list(out["replication"]) == [1] * 4 + [2] * 4 + [3] * 4
    assert pd.api.types.is_integer_dtype(out["replication"])
    assert np.all(np.isfinite(out["difficulty"]))


def test_seed_reproduces_within_python():
    a = simu_diff(num_items=20, num_replications=3, difficulty_pool=TOY_POOL, seed=7)
    b = simu_diff(num_items=20, num_replications=3, difficulty_pool=TOY_POOL, seed=7)
    c = simu_diff(num_items=20, num_replications=3, difficulty_pool=TOY_POOL, seed=8)
    pd.testing.assert_frame_equal(a, b)
    assert not a["difficulty"].equals(c["difficulty"])


def test_exported_at_package_level():
    assert irw.simu_diff is simu_diff
    assert "simu_diff" in irw.__all__


# --- distribution -----------------------------------------------------------

def test_single_item_pool_recovers_its_normal_smoothed_by_the_kernel():
    # One estimate at 1.5 with SE 0.5: the mixture is 1000 draws of N(1.5, 0.5)
    # and the density adds the kernel's variance, bw ~ 0.9 * 0.5 * 1000^-0.2.
    pool = pd.DataFrame({"dataset": "one", "difficulty": [1.5], "SE": [0.5]})
    out = simu_diff(num_items=50_000, difficulty_pool=pool, seed=3)
    bw = 0.9 * 0.5 * 1000 ** -0.2
    expected_sd = np.sqrt(0.5 ** 2 + bw ** 2)
    # The 1000-draw mixture itself moves the mean by ~0.016 (1 SE) and the sd
    # by ~0.011; the 50k sample adds ~0.002. Tolerances are ~5 SE.
    assert out.mean() == pytest.approx(1.5, abs=0.08)
    assert out.std(ddof=1) == pytest.approx(expected_sd, abs=0.06)


def test_each_replication_draws_from_one_dataset():
    pool = pd.DataFrame({
        "dataset": ["low"] * 3 + ["high"] * 3,
        "difficulty": [-6.0, -5.5, -5.0, 5.0, 5.5, 6.0],
        "SE": [0.1] * 6,
    })
    out = simu_diff(num_items=20, num_replications=400, difficulty_pool=pool, seed=11)
    sides = out.groupby("replication")["difficulty"].agg(lambda d: set(np.sign(d)))
    # No replication mixes the two datasets...
    assert all(len(s) == 1 for s in sides)
    # ...and the dataset is chosen uniformly: 400 Bernoulli(0.5) draws have an
    # SE of 0.025 on the share, so 0.35-0.65 is six SEs either side.
    share_high = np.mean([s == {1.0} for s in sides])
    assert 0.35 < share_high < 0.65


def test_categorical_dataset_column_samples_without_warnings():
    # pandas 2 warns from groupby on a categorical key unless observed= is
    # passed; the unused level must not become a dataset to draw from either.
    pool = pd.DataFrame({
        "dataset": pd.Categorical(["low"] * 3 + ["high"] * 3,
                                  categories=["low", "high", "unused"]),
        "difficulty": [-6.0, -5.5, -5.0, 5.0, 5.5, 6.0],
        "SE": [0.1] * 6,
    })
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        out = simu_diff(num_items=5, num_replications=50, difficulty_pool=pool,
                        seed=3)
    assert len(out) == 250
    assert np.all(np.abs(out["difficulty"]) > 3)


def test_zero_se_items_still_sample():
    pool = pd.DataFrame({"dataset": "z", "difficulty": [0.0, 1.0], "SE": [0.0, 0.0]})
    out = simu_diff(num_items=1000, difficulty_pool=pool, seed=1)
    assert np.all(np.isfinite(out))
    assert out.min() > -2 and out.max() < 3


# R's irw_simu_diff() on TOY_POOL (the pool in R's own examples), 200000 draws
# per call, over set.seed(0:39) in R 4.4.1: mean and sd of the quantile.
#
#     r <- t(sapply(0:39, function(s) { set.seed(s); quantile(irw_simu_diff(
#       num_items = 200000, difficulty_pool = toy), c(0.5, 0.95)) }))
#     colMeans(r); apply(r, 2, sd)
R_TOY_Q = [0.5, 0.95]
R_TOY_MEAN = [-0.0956, 0.3633]
R_TOY_SD = [0.0041, 0.0092]


def test_draws_match_r_irw_simu_diff_in_distribution():
    # Not R's numbers (different generators), R's distribution: the mean
    # quantile over 10 Python seeds against the mean over R's 40. Each quantile
    # moves mostly with the 2000-draw mixture, so its spread is about the same
    # at 100k draws as at 200k. Tolerance is 4 SE of the difference, taking
    # R's sd for both sides (Python's seed-to-seed sd is within ~20% of it).
    n_py = 10
    py = np.array([
        np.quantile(simu_diff(num_items=100_000, difficulty_pool=TOY_POOL, seed=s), R_TOY_Q)
        for s in range(n_py)
    ])
    sd = np.asarray(R_TOY_SD)
    tol = 4 * np.sqrt(sd ** 2 / 40 + sd ** 2 / n_py)
    np.testing.assert_array_less(np.abs(py.mean(axis=0) - R_TOY_MEAN), tol)


# --- what is refused --------------------------------------------------------

@pytest.mark.parametrize("bad", [0, -1, 2.5, True, "3", None])
def test_counts_must_be_positive_integers(bad):
    with pytest.raises(ValueError, match="num_items"):
        simu_diff(num_items=bad, difficulty_pool=TOY_POOL)
    with pytest.raises(ValueError, match="num_replications"):
        simu_diff(num_replications=bad, difficulty_pool=TOY_POOL)


def test_pool_must_be_a_dataframe():
    with pytest.raises(TypeError, match="DataFrame"):
        simu_diff(difficulty_pool={"dataset": ["x"], "difficulty": [0], "SE": [1]})


def test_pool_must_have_the_r_columns():
    with pytest.raises(ValueError, match="missing: SE"):
        simu_diff(difficulty_pool=TOY_POOL.drop(columns="SE"))


def test_empty_pool_is_refused():
    with pytest.raises(ValueError, match="no rows"):
        simu_diff(difficulty_pool=TOY_POOL.iloc[0:0])


@pytest.mark.parametrize("column, value", [
    ("difficulty", np.nan), ("difficulty", np.inf), ("SE", np.nan), ("SE", -0.1),
])
def test_bad_values_are_refused_up_front(column, value):
    pool = TOY_POOL.copy()
    pool.loc[0, column] = value
    with pytest.raises(ValueError, match=column):
        simu_diff(difficulty_pool=pool)


def test_irw_names_with_a_custom_pool_is_refused():
    # R silently ignores irw_names here.
    with pytest.raises(ValueError, match="cannot be combined"):
        simu_diff(irw_names=["x"], difficulty_pool=TOY_POOL)


# --- the default pool (R's diff_long), downloaded once per session ----------

import io  # noqa: E402
import urllib.error  # noqa: E402

import irw.operations.simulate_diff as mod  # noqa: E402

DIFF_LONG = pd.DataFrame({
    "dataset": ["a"] * 3 + ["b"] * 2,
    "item": ["1", "2", "3", "1", "2"],
    "difficulty": [-1.0, 0.0, 1.0, 2.0, 2.5],
    "SE": [0.1, 0.1, 0.1, 0.2, 0.2],
})


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def no_cache(monkeypatch):
    monkeypatch.setattr(mod, "_DIFF_LONG", None)


def test_default_pool_is_downloaded_once_and_cached(monkeypatch, no_cache):
    calls = []

    def fake_urlopen(url, timeout):
        calls.append(url)
        return _Response(DIFF_LONG.to_csv(index=False).encode())

    monkeypatch.setattr(mod.urllib.request, "urlopen", fake_urlopen)
    out = simu_diff(num_items=5, seed=1)
    simu_diff(num_items=5, seed=2)
    assert out.shape == (5,)
    assert calls == [mod.DIFF_LONG_URL]
    # Item labels stay strings, as in R, even when they look like numbers.
    assert mod.load_diff_long()["item"].tolist() == DIFF_LONG["item"].tolist()


def test_irw_names_restricts_the_default_pool(monkeypatch):
    monkeypatch.setattr(mod, "_DIFF_LONG", DIFF_LONG)
    out = simu_diff(num_items=200, num_replications=20, irw_names="b", seed=1)
    # Dataset b sits at 2.0-2.5; dataset a would put mass near -1.
    assert out["difficulty"].min() > 0.5


def test_unknown_irw_names_are_refused_even_alongside_known_ones(monkeypatch):
    # R only errors when none match; one typo would quietly shrink the pool.
    monkeypatch.setattr(mod, "_DIFF_LONG", DIFF_LONG)
    with pytest.raises(ValueError, match="Not in the IRW difficulty pool: typo"):
        simu_diff(irw_names=["a", "typo"])


@pytest.mark.parametrize("empty", [[], (), np.array([], dtype=str)])
def test_empty_irw_names_is_refused_before_downloading(monkeypatch, no_cache, empty):
    # Easy to hit when the names come from a filter that matched nothing.
    def fail(url, timeout):
        raise AssertionError("should not download")

    monkeypatch.setattr(mod.urllib.request, "urlopen", fail)
    with pytest.raises(ValueError, match="'irw_names' is empty"):
        simu_diff(irw_names=empty)


def test_download_failure_points_at_difficulty_pool(monkeypatch, no_cache):
    def fail(url, timeout):
        raise urllib.error.URLError("offline")

    monkeypatch.setattr(mod.urllib.request, "urlopen", fail)
    with pytest.raises(RuntimeError, match="difficulty_pool="):
        simu_diff()


def test_a_pool_file_with_moved_columns_is_refused(monkeypatch, no_cache):
    renamed = DIFF_LONG.rename(columns={"SE": "se"})
    monkeypatch.setattr(
        mod.urllib.request, "urlopen",
        lambda url, timeout: _Response(renamed.to_csv(index=False).encode()),
    )
    with pytest.raises(RuntimeError, match="expected columns"):
        simu_diff()
