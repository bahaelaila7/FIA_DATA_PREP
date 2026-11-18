"""D103, measured before registering, outside the model: does the bare form forecast as the open reference does?

The form: the growth of interval t of tree i is  r_it = m(x_it) + d_it :
    m      the population, a boosted regression on what is known without the tree's growth (the conditions, the diameter and crown at the
           interval's start, the visit: years, neighbours' increments, events, climate), fitted on every interval of the fit plots
    d_it   the tree's departure from the population in that interval. Two readings of it:
             constant   d_it = a_i + e_it: one effect per tree for life, and independent noise
             by lag     d has the covariance the fit plots' trees show between intervals k apart (so a departure may drift)
The covariance by lag is taken from the fit plots' residuals. On the D102 instances (a tree's last record hidden) the forecast of the
hidden interval is the population's m plus the best linear forecast of its departure from the tree's visible departures; the diameter
is grown from the last visible record. Two scales for r:
    relative   the annual increment of log diameter (the scale of the lines B2 and B3)
    log        the log of the annual increment in inches (floored at FLOOR: diameters are recorded to 0.1 in)
The exact reading (what a model with this form fits): the noise is where it arises. The inches a tree grows in an interval are
    years x population rate x exp(offset + a_i), read with a noise in inches (two tape readings) and a departure in proportion,
a_i ~ N(0, spread^2); offset, spread, noise and departure are fitted by the marginal likelihood of the fit plots' trees (a_i summed
out on a grid). The reading error is Gaussian or Student-t (its degrees of freedom fitted too). The forecast is the mean, and the
median, of the log diameter over a_i's posterior given the tree's visible intervals.
With persistence: an interval that follows a measured one keeps a share of that interval's departure from the tree's own level,
    log rate = population + offset + a_i + share x (u - offset - a_i),   u = the log of (the measured rate before / its population rate)
the share one number, or one for a tree that was below the population and one for a tree above. With no level: a_i = 0.
With the reading error filtered: a reading is the tree's diameter plus an error of its own, and an interval starts from the diameter as
the readings so far give it (a Kalman filter along the tree's records: reading variance R, the departure's variance (departure x the
expected inches)^2), not from the last reading: the gain on a reading is 0 when readings are exact (the form above) and 1 - gain is 0
when the growth has no departure (one curve from the first record, D98).
Reported on the same instances as the lines (B1 the tree's own rate, B2 without history, B3 with it), with the paired plot bootstrap
against B3, and by visible records.

  python -I nimiwae103_open.py DATA LINES [--fold 0] [--json FILE] [--population FILE]      LINES: d102_lines.parquet (--lines102)
      --population: the population's fitted values are kept in FILE and read from it when it is there (the fit is most of the minutes)
  python -I nimiwae103_open.py --selftest"""
import json, math, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))      # python -I leaves the script's folder out
import numpy as np, pandas as pd, torch
from nimiwae import forecast
from nimiwae.compare import bootstrap
from nimiwae.constants import TREE_KEY
from nimiwae.folds import split_plots

FLOOR = 0.01                  # in / yr
MAX_LAG = 4                   # intervals further apart share the covariance of this lag
GRID = np.linspace(-4, 4, 81)          # the tree effect in units of its spread
FIT_SHARE = 4                 # the exact reading's four numbers are fitted on every 4th tree of the fit plots (by natural key)
FEATURES = forecast.CONDITIONS + ['l3', 'start_dia', 'start_ht', 'start_cr', 'start_cclcd', 'start_canopy_pct', 'years'] + forecast.VISIT
SCALES = dict(relative=(lambda t: (np.log(t.end_dia) - np.log(t.start_dia)) / t.years, lambda t, r: np.log(t.start_dia) + t.years * np.clip(r, 0, None)),
              log=(lambda t: np.log(np.maximum((t.end_dia - t.start_dia) / t.years, FLOOR)), lambda t, r: np.log(t.start_dia + t.years * np.exp(r))))


def intervals(rows):
    """one row per pair of consecutive measured records of a lineage: the tree, the later record's visit (invyr, what is known of it),
    the earlier record's own values (start_*), the years between, the later diameter, and `back`: 0 for the tree's last interval, 1 for
    the one before it, ..."""
    records = rows[rows.slot_kind == 'real'].assign(_date=pd.to_datetime(rows.measdate)).sort_values(TREE_KEY + ['_date'])
    by_tree = records.groupby(TREE_KEY, sort=False)
    events = [c for c in rows.columns if c.startswith(('trt_s', 'dst_s'))]
    out = records[TREE_KEY + ['invyr', 'plot_key'] + forecast.VISIT + events].copy()
    for name in forecast.CONDITIONS: out[name] = by_tree[name].transform('first')            # of the tree's place, from its first record (as the lines take them)
    out['l3'] = by_tree.epa_l3.transform('first')
    for name in ('dia', 'ht', 'cr', 'cclcd', 'canopy_pct'): out[f'start_{name}'] = by_tree[name].shift(1)
    out['years'] = (records._date - by_tree._date.shift(1)).dt.days / 365.25
    out['end_dia'], out['back'] = records.dia, by_tree.cumcount(ascending=False)
    out = out[by_tree.cumcount() > 0]
    assert out.start_dia.gt(0).all() and out.end_dia.gt(0).all() and out.years.gt(0).all(), 'an interval without two diameters or with no time between'
    return out


def covariance_by_lag(wide):
    """wide: trees x positions (0 = the tree's last interval), residuals less their mean, NaN where a tree has no such interval
    -> the covariance of two intervals k apart, k = 0 .. MAX_LAG (further lags pooled into the last), and the pairs behind each"""
    products, pairs = np.zeros(MAX_LAG + 1), np.zeros(MAX_LAG + 1)
    for i in range(wide.shape[1]):
        for j in range(i, wide.shape[1]):
            both = wide[:, i] * wide[:, j]
            lag = min(j - i, MAX_LAG)
            products[lag] += np.nansum(both); pairs[lag] += np.isfinite(both).sum()
    return products / np.maximum(pairs, 1), pairs


def forecast_weights(covariance, n):
    """the best linear forecast of a departure from the n before it: the weights on them, the nearest first"""
    lag = lambda k: covariance[np.minimum(k, MAX_LAG)]
    index = np.arange(n)
    return np.linalg.solve(lag(np.abs(index[:, None] - index[None, :])), lag(index + 1))


def departure_forecast(visible, covariance):
    """visible: instances x positions (0 = the interval before the hidden one), NaN beyond a tree's visible intervals (they are the
    nearest ones, without holes) -> the forecast of the hidden interval's departure"""
    count = np.isfinite(visible).sum(1)
    assert (np.isfinite(visible).cumprod(1).sum(1) == count).all(), 'a tree\'s visible intervals are not its nearest ones'
    out = np.zeros(len(visible))
    for n in np.unique(count[count > 0]):
        out[count == n] = visible[count == n, :n] @ forecast_weights(covariance, n)
    return out


def constant(covariance, pairs):
    """the covariance of a tree effect that is the same for life: one value at every lag above 0 (the pairs' mean)"""
    shared = (covariance[1:] * pairs[1:]).sum() / pairs[1:].sum()
    return np.concatenate([covariance[:1], np.full(MAX_LAG, shared)])


def _log_rate(parameters, grid, previous):
    """[intervals, grid]: the log of the rate over the population's, by the tree effect; previous: the departure u of the interval
    before (NaN: none measured)"""
    level = parameters['offset'] + torch.exp(parameters['spread']) * grid[None]
    if 'share' not in parameters: return level.expand(len(previous), -1)
    share = torch.sigmoid(parameters['share'])
    share = share[(torch.nan_to_num(previous) >= 0).long()] if len(share) == 2 else share.expand(len(previous))
    return level + (share * ~torch.isnan(previous))[:, None] * (torch.nan_to_num(previous)[:, None] - level)


def effect_log_weights(parameters, inches, expected, previous, tree, n_trees):
    """[trees, grid]: the log of (the prior weight of each value of the tree effect x the density of the tree's increments given it).
    inches: what each interval grew as recorded; expected: its years x population rate; previous: the departure of the interval before;
    tree: the interval's tree, 0 .. n_trees - 1; parameters: offset, spread, noise (in), departure (logs but the offset), and for a
    Student-t error df (the log of the degrees of freedom - 2), with persistence share (logit; one, or below / above)"""
    grid = torch.as_tensor(GRID, dtype=expected.dtype)
    mean = expected[:, None] * torch.exp(_log_rate(parameters, grid, previous))
    variance = torch.exp(2 * parameters['noise']) + (torch.exp(parameters['departure']) * mean) ** 2
    squared = (inches[:, None] - mean) ** 2 / variance
    if 'df' not in parameters: density = -0.5 * (torch.log(2 * math.pi * variance) + squared)
    else:
        df = 2 + torch.exp(parameters['df'])
        density = torch.lgamma((df + 1) / 2) - torch.lgamma(df / 2) - 0.5 * torch.log(df * math.pi * variance) - (df + 1) / 2 * torch.log1p(squared / df)
    return torch.log_softmax(-0.5 * grid ** 2, 0)[None] + torch.zeros(n_trees, len(GRID), dtype=expected.dtype).index_add(0, tree, density)


def fit_parameters(inches, expected, previous, tree, n_trees, student=False, shares=0, level=True):
    """the numbers at the largest marginal likelihood of the trees' increments -> parameters, the mean log likelihood per tree.
    shares: 0 none, 1 one share, 2 below / above; level False: no tree effect (its spread held at nothing)"""
    start = dict(offset=[0.0], spread=[math.log(0.5) if level else -12.0], noise=[math.log(0.1)], departure=[math.log(0.3)], **dict(df=[math.log(2.0)]) if student else {},
                 **dict(share=[-1.0] * shares) if shares else {})
    parameters = {name: torch.tensor(value[0] if name != 'share' else value, dtype=torch.float64, requires_grad=name != 'spread' or level) for name, value in start.items()}
    free = [value for value in parameters.values() if value.requires_grad]
    optimizer = torch.optim.LBFGS(free, max_iter=300, line_search_fn='strong_wolfe', tolerance_grad=1e-10, tolerance_change=1e-13)
    def closure():
        optimizer.zero_grad()
        loss = -torch.logsumexp(effect_log_weights(parameters, inches, expected, previous, tree, n_trees), 1).mean()
        loss.backward()
        return loss
    optimizer.step(closure)
    return {name: value.detach() for name, value in parameters.items()}, -float(closure().detach())


def filter_log_weights(parameters, first_dia, end_dia, expected, tree, step, n_trees):
    """the reading error filtered -> [trees, grid] the log weights as effect_log_weights, and the filtered diameter after the tree's last
    interval given. first_dia [trees]: the tree's first reading; end_dia, expected: each interval's later reading and years x population
    rate; step: the interval's place in its tree's life among those given (0 the first, no holes); parameters: offset, spread, reading
    (the log of a reading's sd, in), departure, df"""
    grid = torch.as_tensor(GRID, dtype=expected.dtype)
    rate = torch.exp(parameters['offset'] + torch.exp(parameters['spread']) * grid)[None]
    reading, departure, df = torch.exp(2 * parameters['reading']), torch.exp(parameters['departure']), 2 + torch.exp(parameters['df'])
    state, uncertainty = first_dia[:, None].expand(-1, len(GRID)), reading.expand(n_trees, len(GRID))        # the diameter and its variance, by the tree effect
    log_weights = torch.log_softmax(-0.5 * grid ** 2, 0)[None].expand(n_trees, -1)
    for position in range(int(step.max()) + 1 if len(step) else 0):
        rows = torch.nonzero(step == position)[:, 0]
        trees, mean = tree[rows], expected[rows, None] * rate
        predicted, variance = state[trees] + mean, uncertainty[trees] + (departure * mean) ** 2
        total, innovation = variance + reading, end_dia[rows, None] - predicted
        density = torch.lgamma((df + 1) / 2) - torch.lgamma(df / 2) - 0.5 * torch.log(df * math.pi * total) - (df + 1) / 2 * torch.log1p(innovation ** 2 / total / df)
        gain = variance / total
        log_weights = log_weights.index_add(0, trees, density)
        state, uncertainty = state.index_copy(0, trees, predicted + gain * innovation), uncertainty.index_copy(0, trees, (1 - gain) * variance)
    return log_weights, state


def maximise(parameters, log_weights):
    """parameters: {name: tensor}, the free ones requiring a gradient -> the mean log marginal likelihood per tree at its largest"""
    optimizer = torch.optim.LBFGS([value for value in parameters.values() if value.requires_grad], max_iter=300, line_search_fn='strong_wolfe', tolerance_grad=1e-10, tolerance_change=1e-13)
    def closure():
        optimizer.zero_grad()
        loss = -torch.logsumexp(log_weights(parameters), 1).mean()
        loss.backward()
        return loss
    optimizer.step(closure)
    return -float(closure().detach())


def effect_forecast(parameters, log_weights, start, expected, previous, start_by_effect=None):
    """the mean and the median of the log diameter at the hidden record over the tree effect's posterior (log_weights [trees, grid], not
    normalised). The median is read at the effect's median: the diameter rises with the effect (the share is below 1).
    start_by_effect [trees, grid]: the diameter the interval starts from where it depends on the effect (the filtered diameter)"""
    grid = torch.as_tensor(GRID, dtype=expected.dtype)
    log_dia = torch.log((start[:, None] if start_by_effect is None else start_by_effect) + expected[:, None] * torch.exp(_log_rate(parameters, grid, previous)))
    posterior = torch.softmax(log_weights, 1)
    return (posterior * log_dia).sum(1), log_dia.gather(1, (posterior.cumsum(1) >= 0.5).float().argmax(1)[:, None])[:, 0]


def persistence(before, after, bins=10):
    """the median departure of an interval by the tenth its tree's previous departure falls in -> [(median before, median after, n)]"""
    edges = np.quantile(before, np.linspace(0, 1, bins + 1))
    which = np.clip(np.searchsorted(edges, before, side='right') - 1, 0, bins - 1)
    return [(float(np.median(before[which == b])), float(np.median(after[which == b])), int((which == b).sum())) for b in range(bins)]


def selftest():
    generator = torch.Generator().manual_seed(0)
    n, per_tree = 20000, 4
    true = dict(offset=0.1, spread=math.log(0.5), noise=math.log(0.08), departure=math.log(0.2))
    effect, expected = 0.5 * torch.randn(n, generator=generator, dtype=torch.float64), 0.5 + torch.rand(n * per_tree, generator=generator, dtype=torch.float64)
    tree, none = torch.arange(n).repeat_interleave(per_tree), torch.full((n * per_tree,), float('nan'), dtype=torch.float64)
    mean = expected * torch.exp(true['offset'] + effect[tree])
    inches = mean + torch.sqrt(0.08 ** 2 + (0.2 * mean) ** 2) * torch.randn(n * per_tree, generator=generator, dtype=torch.float64)
    seen = torch.arange(n * per_tree) % per_tree < per_tree - 1                             # the last interval of every tree is forecast
    worst = lambda fitted, truth: max(abs(float(fitted[name]) - value) for name, value in truth.items())
    fitted, _ = fit_parameters(inches[seen], expected[seen], none[seen], tree[seen], n)
    assert worst(fitted, true) < 0.05, fitted
    start, truth = torch.full((n,), 8.0, dtype=torch.float64), torch.log(8.0 + inches[~seen])
    weights = lambda fitted, rows, previous=none: effect_log_weights(fitted, inches[rows], expected[rows], previous[rows], tree[rows], n)
    error = lambda fitted, w, previous=none: float((effect_forecast(fitted, w, start, expected[~seen], previous[~seen])[0] - truth).abs().mean())
    with_tree, without = error(fitted, weights(fitted, seen)), error(fitted, weights(fitted, seen & False))
    assert with_tree < 0.8 * without, (with_tree, without)
    student, _ = fit_parameters(inches[seen], expected[seen], none[seen], tree[seen], n, student=True)        # Gaussian data: many degrees of freedom, the same four numbers
    assert worst(student, true) < 0.06 and 2 + float(torch.exp(student['df'])) > 20, student
    mean, median = effect_forecast(fitted, weights(fitted, seen), start, expected[~seen], none[~seen])
    assert (mean - median).abs().max() < 0.05 and (mean - median).abs().mean() < 0.005
    # persistence: made as the form says, with a share of 0.6 of the departure before; the share is recovered, and forecasts with it are better
    first, level = torch.arange(n * per_tree) % per_tree == 0, true['offset'] + effect[tree]
    inches, previous = torch.zeros(n * per_tree, dtype=torch.float64), torch.full((n * per_tree,), float('nan'), dtype=torch.float64)
    for position in range(per_tree):
        here = torch.nonzero(torch.arange(n * per_tree) % per_tree == position)[:, 0]
        if position: previous[here] = torch.log(inches[here - 1].clamp(min=1e-3) / expected[here - 1])
        mean = expected[here] * torch.exp(level[here] + (0.6 * (previous[here] - level[here]) if position else 0.0))
        inches[here] = mean + torch.sqrt(0.08 ** 2 + (0.2 * mean) ** 2) * torch.randn(n, generator=generator, dtype=torch.float64)
    truth = torch.log(8.0 + inches[~seen])
    shared, _ = fit_parameters(inches[seen], expected[seen], previous[seen], tree[seen], n, shares=1)
    plain, _ = fit_parameters(inches[seen], expected[seen], none[seen], tree[seen], n)
    assert abs(float(torch.sigmoid(shared['share'])) - 0.6) < 0.05, shared
    with_share, with_level = error(shared, weights(shared, seen, previous), previous), error(plain, weights(plain, seen))
    assert with_share < 0.95 * with_level, (with_share, with_level)
    two, _ = fit_parameters(inches[seen], expected[seen], previous[seen], tree[seen], n, shares=2)
    assert (torch.sigmoid(two['share']) - 0.6).abs().max() < 0.07, two
    only, _ = fit_parameters(inches[seen], expected[seen], previous[seen], tree[seen], n, shares=1, level=False)
    assert float(only['spread']) == -12.0 and float(torch.sigmoid(only['share'])) > 0.6, only          # without a level the share takes its place
    # the reading error filtered: made with a reading sd of 0.1 in; it is recovered, and a forecast from the filtered diameter is better
    made = dict(offset=0.1, spread=math.log(0.5), reading=math.log(0.1), departure=math.log(0.2))
    step, mean = torch.arange(n * per_tree) % per_tree, expected * torch.exp(made['offset'] + effect[tree])
    growth = (mean * (1 + 0.2 * torch.randn(n * per_tree, generator=generator, dtype=torch.float64))).view(n, per_tree).cumsum(1)
    readings = 8.0 + torch.cat([torch.zeros(n, 1, dtype=torch.float64), growth], 1) + 0.1 * torch.randn(n, per_tree + 1, generator=generator, dtype=torch.float64)
    first_dia, end_dia = readings[:, 0], readings[:, 1:].reshape(-1)
    parameters = {name: torch.tensor(value, dtype=torch.float64, requires_grad=True) for name, value in dict(offset=0.0, spread=math.log(0.3), reading=math.log(0.05), departure=math.log(0.4), df=math.log(2.0)).items()}
    maximise(parameters, lambda q: filter_log_weights(q, first_dia, end_dia[seen], expected[seen], tree[seen], step[seen], n)[0])
    assert worst(parameters, made) < 0.08 and 2 + float(torch.exp(parameters['df'])) > 15, parameters
    with torch.no_grad():
        weights_f, state = filter_log_weights(parameters, first_dia, end_dia[seen], expected[seen], tree[seen], step[seen], n)
        exact = dict(parameters, reading=torch.tensor(-12.0, dtype=torch.float64))                       # readings taken as exact: the interval starts at the last one
        weights_0, state_0 = filter_log_weights(exact, first_dia, end_dia[seen], expected[seen], tree[seen], step[seen], n)
        assert torch.allclose(state_0, readings[:, per_tree - 1, None].expand(-1, len(GRID)), atol=1e-6)
        truth_f = torch.log(readings[:, per_tree])
        filtered, restarted = (float((effect_forecast(parameters, w, torch.zeros(n, dtype=torch.float64), expected[~seen], none[~seen], start_by_effect=x)[1] - truth_f).abs().mean()) for w, x in ((weights_f, state), (weights_0, state_0)))
    assert filtered < 0.99 * restarted, (filtered, restarted)
    fitted = [float(fitted[name]) for name in ('offset', 'spread', 'noise', 'departure')]
    slope = persistence(np.arange(1000.0), 0.5 * np.arange(1000.0))
    assert len(slope) == 10 and all(abs(after - 0.5 * before) < 1e-9 and n == 100 for before, after, n in slope), slope
    rng = np.random.default_rng(0)
    trees, length, s, sigma = 20000, 5, 0.6, 0.3
    # a tree effect for life: the covariance is s^2 at every lag, the forecast weights are the shrunk mean's
    made = rng.normal(0, s, (trees, 1)) + rng.normal(0, sigma, (trees, length))
    covariance, pairs = covariance_by_lag(made)
    assert abs(covariance[0] - (s ** 2 + sigma ** 2)) < 0.01 and np.abs(covariance[1:] - s ** 2).max() < 0.01 and pairs[0] == trees * length and pairs[1] == trees * (length - 1), covariance
    exact = np.array([s ** 2 + sigma ** 2] + [s ** 2] * MAX_LAG)
    assert np.allclose(forecast_weights(exact, 3), s ** 2 / (sigma ** 2 + 3 * s ** 2)), forecast_weights(exact, 3)
    # a departure that drifts (it keeps 0.6 of itself per interval): the forecast by lag is better than the constant one, and both than none
    drift = np.zeros((trees, length + 1)); drift[:, -1] = rng.normal(0, 1, trees)
    for position in range(length - 1, -1, -1): drift[:, position] = 0.6 * drift[:, position + 1] + rng.normal(0, 0.8, trees)      # position 0 is the latest
    hidden, visible = drift[:, 0], drift[:, 1:4].copy()
    visible[: trees // 2, 2] = np.nan                                                     # half of the trees have two visible intervals
    covariance, pairs = covariance_by_lag(drift[:, 1:])
    error = lambda forecast: np.abs(forecast - hidden).mean()
    by_lag, for_life, none = error(departure_forecast(visible, covariance)), error(departure_forecast(visible, constant(covariance, pairs))), error(0)
    assert by_lag < for_life < none, (by_lag, for_life, none)
    holes = visible.copy(); holes[0, 0] = np.nan
    try: departure_forecast(holes, covariance); raise SystemExit('a hole among the visible intervals was not refused')
    except AssertionError: pass
    frame = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1, tree=1, invyr=[2000, 2005, 2010], plot_key='p', slot_kind='real',
                              measdate=pd.to_datetime(['2000-06-15', '2005-06-15', '2010-06-15']), dia=[5.0, 6.0, 6.0], ht=30.0, cr=40.0, cclcd=3.0, canopy_pct=50.0, epa_l3='65',
                              **{c: 1.0 for c in forecast.CONDITIONS + forecast.VISIT}))
    got = intervals(frame)
    assert list(got.start_dia) == [5.0, 6.0] and list(got.end_dia) == [6.0, 6.0] and list(got.back) == [1, 0] and list(got.invyr) == [2005, 2010]
    assert np.allclose(SCALES['log'][0](got), [np.log(1.0 / got.years.iloc[0]), np.log(FLOOR)]) and np.allclose(SCALES['relative'][0](got), [np.log(1.2) / got.years.iloc[0], 0])
    assert np.allclose(SCALES['relative'][1](got, SCALES['relative'][0](got)), np.log(got.end_dia)) and np.allclose(SCALES['log'][1](got.iloc[:1], SCALES['log'][0](got.iloc[:1])), np.log(6.0))
    print('selftest: the covariance by lag, the forecast weights (a tree effect for life gives the shrunk mean), the drifting departure, the intervals, the two scales and '
          f'the exact reading (its four numbers recovered: {", ".join(f"{v:.3f}" for v in fitted)}; forecast error {with_tree:.4f} with the tree, {without:.4f} without) PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    from sklearn.ensemble import HistGradientBoostingRegressor
    import pyarrow.parquet as pq
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, lines_path, fold = arguments[0], arguments[1], int(option('--fold', 0))
    keep = set(TREE_KEY + ['invyr', 'plot_key', 'split', 'slot_kind', 'measdate', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct', 'epa_l3'] + forecast.CONDITIONS + forecast.VISIT)
    wanted = [c for c in pq.read_schema(f'{data}/seq.parquet').names if c in keep or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), fold)
    table = intervals(rows)
    table['l3'] = table.l3.map({v: i for i, v in enumerate(sorted(table.l3.dropna().unique()))})
    columns = FEATURES + [c for c in table.columns if c.startswith(('trt_s', 'dst_s'))]
    table['tree_id'] = table.groupby(TREE_KEY).ngroup()                                   # in the order of the natural key
    is_fit, is_held = table.plot_key.isin(set(fit_plots)).to_numpy(), table.plot_key.isin(set(held_plots)).to_numpy()
    lines = pd.read_parquet(lines_path)
    lines = lines[lines.hide == 1]
    hidden = table[is_held].merge(lines[forecast.INSTANCE + ['loss_b1', 'loss_b2', 'loss_b3', 'visible']], on=forecast.INSTANCE, how='inner')      # the interval that ends at the hidden record
    assert len(hidden) == len(lines) and (hidden.back == 0).all(), 'the lines\' instances are not the last intervals of this frame\'s held trees'
    rng, result = np.random.default_rng(0), dict(fit_intervals=int(is_fit.sum()), instances=int(len(hidden)), lines={name: float(hidden[f'loss_{name}'].mean()) for name in ('b1', 'b2', 'b3')}, scales={})
    wide = lambda part, value: part.pivot(index='tree_id', columns='back', values=value)
    kept = option('--population', None)
    population = pd.read_parquet(kept) if kept and os.path.exists(kept) else None
    assert population is None or (len(population) == len(table) and np.array_equal(population.end_dia.to_numpy(), table.end_dia.to_numpy())), 'the kept population is of another frame'
    fitted = {}
    for scale, (target, grown) in SCALES.items():
        table['r'] = target(table)
        if population is None:
            model = HistGradientBoostingRegressor(loss='absolute_error', max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in forecast.CATEGORIES], random_state=0)
            model.fit(table.loc[is_fit, columns].to_numpy(float), table.loc[is_fit, 'r'].to_numpy(float))
        table['m'] = fitted[scale] = model.predict(table[columns].to_numpy(float)) if population is None else population[scale].to_numpy()
        centre = float((table.r - table.m)[is_fit].mean())
        table['e'] = table.r - table.m - centre
        covariance, pairs = covariance_by_lag(wide(table[is_fit], 'e').to_numpy())
        visible = wide(table[is_held & (table.back > 0)], 'e').reindex(hidden.tree_id).to_numpy()            # position 0: the interval before the hidden one
        assert (np.isfinite(visible).sum(1) == hidden.visible.to_numpy() - 1).all(), 'an instance\'s visible intervals are not its visible records less one'
        m = table.set_index(TREE_KEY + ['invyr']).m.reindex(pd.MultiIndex.from_frame(hidden[TREE_KEY + ['invyr']])).to_numpy()
        truth = np.log(hidden.end_dia.to_numpy())
        losses = {name: np.abs(np.asarray(grown(hidden, m + departure)) - truth) for name, departure in
                  (('no tree effect', 0.0), ('a tree effect for life', departure_forecast(visible, constant(covariance, pairs))), ('a departure by lag', departure_forecast(visible, covariance)))}
        pair = wide(table[is_fit & (table.back <= 1).to_numpy()], 'e').dropna()
        entry = dict(sd=float(np.sqrt(covariance[0])), correlation_by_lag=[float(c / covariance[0]) for c in covariance[1:]], pairs=[int(p) for p in pairs],
                     weights={str(n): [float(w) for w in forecast_weights(covariance, n)] for n in (1, 2, 3)}, persistence=persistence(pair[1].to_numpy(), pair[0].to_numpy()), forms={})
        print(f'the median departure of a tree\'s last interval by the tenth of its departure before (before -> after): ' + ', '.join(f'{b:+.3f} -> {a:+.3f}' for b, a, _ in entry['persistence']))
        print(f'--- scale {scale}: departures sd {entry["sd"]:.4f}; their correlation between intervals 1, 2, 3, {MAX_LAG}+ apart: ' + ', '.join(f'{c:.3f}' for c in entry['correlation_by_lag'])
              + f' ({", ".join(f"{p:,}" for p in entry["pairs"][1:])} pairs); weights by lag on the last 1 / 2 / 3: ' + ' | '.join(', '.join(f'{w:.2f}' for w in ws) for ws in entry['weights'].values()), flush=True)
        for name, loss in losses.items():
            against = bootstrap(pd.DataFrame(dict(plot_key=hidden.plot_key.to_numpy(), la=hidden.loss_b3.to_numpy(), lb=loss)), rng)
            by_visible = {str(k): float(loss[(hidden.visible >= k).to_numpy() & (hidden.visible < upper).to_numpy()].mean()) for k, upper in ((2, 3), (3, 4), (4, 999))}
            entry['forms'][name] = dict(F=float(loss.mean()), against_b2=float(loss.mean() / hidden.loss_b2.mean() - 1), against_b3=against, by_visible=by_visible)
            print(f'{name:24s} F {loss.mean():.4f} | against B2 {100 * entry["forms"][name]["against_b2"]:+.1f} %, against B3 {100 * against["ratio"]:+.1f} % ({100 * against["ratio_p05"]:+.1f} to {100 * against["ratio_p95"]:+.1f}) | visible records 2 / 3 / 4+: '
                  + ' / '.join(f'{v:.4f}' for v in by_visible.values()), flush=True)
        result['scales'][scale] = entry
        if scale == 'log': table['rate'] = np.exp(table.m)                                 # the population's rate, in / yr
    if kept and population is None: pd.DataFrame(dict(end_dia=table.end_dia.to_numpy(), **fitted)).to_parquet(kept)
    # the exact reading
    tensor = lambda values: torch.tensor(np.asarray(values, dtype=float))
    table['inches'], table['expected'] = table.end_dia - table.start_dia, table.years * table.rate
    table['u'] = np.log(np.maximum(table.inches / table.years, FLOOR)) - np.log(table.rate)                        # the measured departure of the interval
    table['previous'] = table.sort_values(['tree_id', 'back']).groupby('tree_id', sort=False).u.shift(-1)       # of the interval before (back + 1); NaN at a tree's first
    part = table[is_fit & (table.tree_id % FIT_SHARE == 0).to_numpy()]
    codes, trees = pd.factorize(part.tree_id)
    position = pd.Series(np.arange(len(hidden)), index=hidden.tree_id.to_numpy())
    seen = table[is_held & (table.back > 0).to_numpy() & table.tree_id.isin(position.index).to_numpy()]
    at_hidden = table.set_index(TREE_KEY + ['invyr'])[['expected', 'previous']].reindex(pd.MultiIndex.from_frame(hidden[TREE_KEY + ['invyr']]))
    assert at_hidden.previous.notna().all(), 'a forecast without a measured interval before it'
    result['exact'] = {}
    forms = (('gaussian', dict()), ('student', dict(student=True)), ('student, a share of the departure before', dict(student=True, shares=1)),
             ('student, a share below and one above', dict(student=True, shares=2)), ('student, a share and no level', dict(student=True, shares=1, level=False)))
    for family, options in forms:
        uses = lambda rows: tensor(rows.previous) if options.get('shares') else torch.full((len(rows),), float('nan'), dtype=torch.float64)
        parameters, likelihood = fit_parameters(tensor(part.inches), tensor(part.expected), uses(part), torch.as_tensor(codes), len(trees), **options)
        with torch.no_grad():
            given = lambda rows: effect_log_weights(parameters, tensor(rows.inches), tensor(rows.expected), uses(rows), torch.as_tensor(position.reindex(rows.tree_id).to_numpy()), len(hidden))
            read = lambda w: [np.abs(value.numpy() - truth) for value in effect_forecast(parameters, w, tensor(hidden.start_dia), tensor(at_hidden.expected), uses(at_hidden))]
            losses = dict(zip(('no visible interval, mean', 'no visible interval, median', 'the form, mean', 'the form, median'), read(given(seen.iloc[:0])) + read(given(seen))))
            for nearest in (1, 2):            # does an old interval still tell of the tree? the effect from its nearest intervals alone
                losses[f'from the nearest {nearest}, median'] = read(given(seen[seen.back <= nearest]))[1]
        entry = dict(offset=float(parameters['offset']), spread=float(torch.exp(parameters['spread'])), noise_inches=float(torch.exp(parameters['noise'])), departure=float(torch.exp(parameters['departure'])),
                     degrees_of_freedom=2 + float(torch.exp(parameters['df'])) if 'df' in parameters else None, share=[float(v) for v in torch.sigmoid(parameters['share'])] if 'share' in parameters else None,
                     fit_trees=int(len(trees)), log_likelihood_per_tree=likelihood, forms={})
        print(f'--- the exact reading, {family}; fitted on {len(trees):,} trees (log likelihood per tree {likelihood:.4f}): offset {entry["offset"]:+.3f}, tree effect spread {entry["spread"]:.3f} (log rate), '
              f'noise {entry["noise_inches"]:.3f} in, departure {entry["departure"]:.3f}' + (f', degrees of freedom {entry["degrees_of_freedom"]:.2f}' if entry['degrees_of_freedom'] else '')
              + (f', share {" / ".join(f"{v:.3f}" for v in entry["share"])}' if entry['share'] else ''), flush=True)
        for name, loss in losses.items():
            against = bootstrap(pd.DataFrame(dict(plot_key=hidden.plot_key.to_numpy(), la=hidden.loss_b3.to_numpy(), lb=loss)), rng)
            by_visible = {str(k): float(loss[(hidden.visible >= k).to_numpy() & (hidden.visible < upper).to_numpy()].mean()) for k, upper in ((2, 3), (3, 4), (4, 999))}
            entry['forms'][name] = dict(F=float(loss.mean()), against_b2=float(loss.mean() / hidden.loss_b2.mean() - 1), against_b3=against, by_visible=by_visible)
            print(f'{name:28s} F {loss.mean():.4f} | against B2 {100 * entry["forms"][name]["against_b2"]:+.1f} %, against B3 {100 * against["ratio"]:+.1f} % ({100 * against["ratio_p05"]:+.1f} to {100 * against["ratio_p95"]:+.1f}) | visible records 2 / 3 / 4+: '
                  + ' / '.join(f'{v:.4f}' for v in by_visible.values()), flush=True)
        result['exact'][family] = entry
    # the reading error filtered
    def filtered_inputs(rows, n_trees, code):
        """the tensors of filter_log_weights for the intervals `rows` of trees coded 0 .. n_trees - 1 by `code`"""
        rows = rows.assign(code=code, step=rows.groupby('tree_id').back.transform('max') - rows.back)
        first = rows[rows.step == 0].set_index('code').start_dia.reindex(np.arange(n_trees))
        assert first.notna().all(), 'a tree without a first interval'
        return tensor(first), tensor(rows.end_dia), tensor(rows.expected), torch.as_tensor(rows.code.to_numpy()), torch.as_tensor(rows.step.to_numpy())
    parameters = {name: torch.tensor(value, dtype=torch.float64, requires_grad=True) for name, value in dict(offset=0.0, spread=math.log(0.5), reading=math.log(0.07), departure=math.log(0.3), df=math.log(2.0)).items()}
    inputs = filtered_inputs(part, len(trees), codes)
    likelihood = maximise(parameters, lambda q: filter_log_weights(q, *inputs, len(trees))[0])
    with torch.no_grad():
        weights, state = filter_log_weights(parameters, *filtered_inputs(seen, len(hidden), position.reindex(seen.tree_id).to_numpy()), len(hidden))
        none = torch.full((len(hidden),), float('nan'), dtype=torch.float64)
        loss = np.abs(effect_forecast(parameters, weights, tensor(hidden.start_dia), tensor(at_hidden.expected), none, start_by_effect=state)[1].numpy() - truth)
    against = bootstrap(pd.DataFrame(dict(plot_key=hidden.plot_key.to_numpy(), la=hidden.loss_b3.to_numpy(), lb=loss)), rng)
    by_visible = {str(k): float(loss[(hidden.visible >= k).to_numpy() & (hidden.visible < upper).to_numpy()].mean()) for k, upper in ((2, 3), (3, 4), (4, 999))}
    entry = dict(offset=float(parameters['offset']), spread=float(torch.exp(parameters['spread'])), reading_inches=float(torch.exp(parameters['reading'])), departure=float(torch.exp(parameters['departure'])),
                 degrees_of_freedom=2 + float(torch.exp(parameters['df'])), log_likelihood_per_tree=likelihood, F=float(loss.mean()), against_b2=float(loss.mean() / hidden.loss_b2.mean() - 1), against_b3=against, by_visible=by_visible)
    print(f'--- the exact reading, student, the reading error filtered (log likelihood per tree {likelihood:.4f}): offset {entry["offset"]:+.3f}, tree effect spread {entry["spread"]:.3f}, a reading\'s sd {entry["reading_inches"]:.3f} in, '
          f'departure {entry["departure"]:.3f}, degrees of freedom {entry["degrees_of_freedom"]:.2f}\n{"the form, median":28s} F {loss.mean():.4f} | against B2 {100 * entry["against_b2"]:+.1f} %, against B3 {100 * against["ratio"]:+.1f} % '
          f'({100 * against["ratio_p05"]:+.1f} to {100 * against["ratio_p95"]:+.1f}) | visible records 2 / 3 / 4+: ' + ' / '.join(f'{v:.4f}' for v in by_visible.values()), flush=True)
    result['filtered'] = entry
    by_visible = {str(k): {name: float(part[f'loss_{name}'].mean()) for name in ('b1', 'b2', 'b3')} | dict(n=int(len(part))) for k, part in hidden.groupby(pd.cut(hidden.visible, [2, 3, 4, 999], right=False), observed=True)}
    result['lines_by_visible'] = by_visible
    print(f'the lines on the same {len(hidden):,} forecasts: B1 {result["lines"]["b1"]:.4f}, B2 {result["lines"]["b2"]:.4f}, B3 {result["lines"]["b3"]:.4f}; by visible records: '
          + ' | '.join(f'{k} (n {v["n"]:,}): B1 {v["b1"]:.4f} B2 {v["b2"]:.4f} B3 {v["b3"]:.4f}' for k, v in by_visible.items()))
    if '--json' in arguments: json.dump(result, open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
