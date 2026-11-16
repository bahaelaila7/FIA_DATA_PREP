"""Constants fixed from the fit plots before training and saved in the vocabulary; nothing here is learned in the model.

  age_coupling (D74, D78)  the age prior shifted by the tree's observed growth rate
  miss_eps     (D76)       the rate at which a tally-size tree on a sampled spot goes unrecorded
  miss_rho     (D85)       the rate at which a missed tree is missed again
  age_tail     (D85)       the width of the age prior below its median

calibrate_* measures one from a batch of fit trees; apply_constants puts those a vocabulary holds onto a batch."""
import contextlib, math
import numpy as np, torch
from .constants import (ABSENCE, HALF_UNIT, YEAR_CHANNEL, RATE_FLOOR, COUPLING_MIN_DIA, COUPLING_WEST_RATIO, SAPLING_COUPLING, SAPLING_RATE_RANGE,
                        MISS_DIA_RANGE, MISS_QUANTILE, TAIL_MIN_ANCHORS)


@contextlib.contextmanager
def one_thread():
    """PyTorch on one thread inside. Its float32 exp / log differ in the last bit with how a tensor is split across threads, so the same
    rows would give slightly different tensors and constants in two processes, and two starts of one setup would drift apart."""
    threads = torch.get_num_threads()
    torch.set_num_threads(1)
    try: yield
    finally: torch.set_num_threads(threads)


def _single_threaded(function):
    def wrapped(*args, **kwargs):
        with one_thread(): return function(*args, **kwargs)
    wrapped.__name__, wrapped.__doc__ = function.__name__, function.__doc__
    return wrapped


def reset_constants(batch):
    """no coupling, no misses, a Gaussian age prior"""
    n, T = batch['valid'].shape
    batch['age_prior_shift'], batch['age_prior_sd_factor'] = torch.zeros(n), torch.ones(n)
    batch['miss_keep'] = torch.ones(n, T)          # D76: 1 - eps where a not-yet-listed tree can be missed
    batch['age_lower_tail'] = torch.ones(n)        # D85: width factor of the age prior below its median


def apply_constants(batch, vocabulary):
    if 'age_coupling' in vocabulary: apply_coupling(batch, vocabulary['age_coupling'])
    if 'miss_eps' in vocabulary: apply_miss(batch, vocabulary['miss_eps'])
    if 'miss_rho' in vocabulary: apply_repeated_miss(batch, vocabulary['miss_eps'], vocabulary['miss_rho'])   # D85: replaces the static factor
    if 'age_tail' in vocabulary: apply_tail(batch, vocabulary['age_tail'])


def _years(batch):
    return batch['covariates'][..., YEAR_CHANNEL] * 20.0


def _anchor_total_ages(batch, keep):
    """the anchors of trees `keep`: (tree index, total age at the tree's age slot implied by the anchor), for implied ages above half a year"""
    years = _years(batch)
    tree, slot = torch.nonzero(batch['has_anchor'] > 0, as_tuple=True)
    tree, slot = tree[keep[tree]], slot[keep[tree]]
    total = torch.exp(batch['log_anchor_age'][tree, slot]) + batch['years_to_breast_height'][tree] - (years[tree, slot] - years.gather(1, batch['age_slot'][:, None])[tree, 0])
    return tree[total > 0.5], total[total > 0.5]


# ---- D74 / D78: the age prior follows the tree's observed growth rate

def coupling_eligible(batch):
    """a prior, an observed growth rate, DIA >= 5 in and a crown class at the prior's slot"""
    return ((batch['has_age_prior'] > 0) & (batch['has_growth_rate'] > 0) & (batch['dia_at_age_slot'] >= COUPLING_MIN_DIA)
            & (batch['crown_class_at_age_slot'] >= 1) & (batch['crown_class_at_age_slot'] <= 5))


def sapling_eligible(batch):
    """D78: a prior, an observed growth rate, 0 < DIA < 5 in at the prior's slot"""
    return (batch['has_age_prior'] > 0) & (batch['has_growth_rate'] > 0) & (batch['dia_at_age_slot'] > 0) & (batch['dia_at_age_slot'] < COUPLING_MIN_DIA)


def _sapling_rate(batch, coupling):
    return batch['log_growth_rate'].clamp(coupling['sapling']['lo'], coupling['sapling']['hi'])


def apply_coupling(batch, coupling):
    """log age = prior mean + delta_c (log rate - m_c) + prior sd x w_c x z0 on eligible trees, by crown class c; saplings (D78): their
    own delta on the clamped rate, no width change"""
    crown_class = batch['crown_class_at_age_slot'].clamp(0, 5)
    by_class = lambda name, none: torch.tensor([none] + [coupling[name][str(c)] for c in range(1, 6)])
    delta, centre, width = by_class('delta', 0.0), by_class('m', 0.0), by_class('w', 1.0)
    eligible = coupling_eligible(batch)
    batch['age_prior_shift'] = torch.where(eligible, delta[crown_class] * (batch['log_growth_rate'] - centre[crown_class]), torch.zeros_like(batch['age_prior_mean']))
    batch['age_prior_sd_factor'] = torch.where(eligible, width[crown_class], torch.ones_like(batch['age_prior_sd']))
    if 'sapling' in coupling:
        sapling = coupling['sapling']
        batch['age_prior_shift'] = torch.where(sapling_eligible(batch), sapling['delta'] * (_sapling_rate(batch, coupling) - sapling['m']), batch['age_prior_shift'])


@_single_threaded
def calibrate_coupling(batch, log=print, sapling=False):
    """Regress log(total age) - prior mean on the log rate over the anchors of eligible trees of crown classes 1-3: delta, and the width
    factor w = residual sd with the rate / without. Classes 4, 5: delta x COUPLING_WEST_RATIO, w = 1. m_c = the mean log rate of every
    eligible tree of class c, so each class keeps its prior level and the coupling only reorders trees within it."""
    eligible = coupling_eligible(batch)
    tree, total = _anchor_total_ages(batch, eligible & (batch['crown_class_at_age_slot'] <= 3))
    y = (torch.log(total) - batch['age_prior_mean'][tree]).double().numpy()
    x = batch['log_growth_rate'][tree].double().numpy()
    assert len(y) >= 200, f'too few anchors to calibrate the coupling: {len(y)}'
    X = np.column_stack([np.ones_like(x), x])
    coefficients, *_ = np.linalg.lstsq(X, y, rcond=None)
    delta, width = float(coefficients[1]), float((y - X @ coefficients).std() / (y - y.mean()).std())
    in_class = lambda c: eligible & (batch['crown_class_at_age_slot'] == c)
    coupling = dict(delta={str(c): delta for c in (1, 2, 3)} | {str(c): delta * COUPLING_WEST_RATIO[c] for c in (4, 5)},
                    w={str(c): width for c in (1, 2, 3)} | {'4': 1.0, '5': 1.0},
                    m={str(c): float(batch['log_growth_rate'][in_class(c)].double().mean()) if bool(in_class(c).any()) else 0.0 for c in range(1, 6)},
                    n_anchor_rows=int(len(y)), n_anchor_trees=int(len(torch.unique(tree))), intercept=float(coefficients[0]), rate_floor=RATE_FLOOR)
    if sapling:                                           # D78: delta fixed from the western test; the centre from these fit trees
        s = dict(sapling=dict(delta=SAPLING_COUPLING, lo=math.log(SAPLING_RATE_RANGE[0]), hi=math.log(SAPLING_RATE_RANGE[1]), m=0.0))
        saplings = sapling_eligible(batch)
        assert int(saplings.sum()) >= 200, f'too few saplings with a rate: {int(saplings.sum())}'
        s['sapling']['m'], s['sapling']['n'] = float(_sapling_rate(batch, s)[saplings].double().mean()), int(saplings.sum())
        coupling |= s
        log(f'D78 sapling coupling: delta {SAPLING_COUPLING:+.4f}, rate clamped to {SAPLING_RATE_RANGE}, m_s {s["sapling"]["m"]:.3f} over {s["sapling"]["n"]:,} saplings')
    log(f'D74 coupling calibrated on {coupling["n_anchor_rows"]:,} anchor rows ({coupling["n_anchor_trees"]:,} trees): delta {delta:+.3f} per log (in / yr), '
        f'width factor {width:.3f}, intercept {coefficients[0]:+.3f}; m by class {", ".join(f"{k}: {v:.2f}" for k, v in coupling["m"].items())}')
    return coupling


# ---- D76 / D85: unrecorded trees on sampled spots

def unlisted_subplot_slots(batch):
    """[trees, slots] before the first visible record with a tally limit above the existence level: an unlisted tree there has no label and
    only the "sampled, no record" term speaks"""
    slots = torch.arange(batch['valid'].shape[1], device=batch['valid'].device)[None]
    return (slots < batch['first_record'][:, None]) & (batch['log_tally_limit'] > batch['log_existence_limit'] + 1e-6) & (batch['valid'] > 0)


def apply_miss(batch, eps):
    """D76: at those slots P(no record) = 1 - p_sampled (1 - eps) g sigma(x): the term's sampled share is scaled by miss_keep = 1 - eps"""
    batch['miss_keep'] = torch.where(unlisted_subplot_slots(batch), torch.full_like(batch['valid'], 1.0 - eps), torch.ones_like(batch['valid']))


def apply_repeated_miss(batch, eps, rho):
    """D85: misses are correlated at those slots: the static factor goes and the likelihood builds 1 - eps_t per draw (repeated_miss_keep)"""
    batch['miss_keep'] = torch.ones_like(batch['valid'])
    batch['miss_eligible'] = (unlisted_subplot_slots(batch) & (batch['absence'] == ABSENCE['cutoff']) & (batch['sampled'] > 0)).float()
    batch['miss_rate'] = torch.full_like(batch['age_prior_mean'], float(eps))
    batch['repeat_miss_rate'] = torch.full_like(batch['age_prior_mean'], float(rho))


def repeated_miss_keep(sampled_share, log_born, at_limit, batch):
    """D85 am. 1: [K, trees, slots] the keep factor 1 - eps_t at the eligible slots (1 elsewhere), eps_t = eps + (rho - eps) Q_t, Q_t the
    probability, given the absences at the earlier eligible slots, that the tree was already missed at one of them. At a slot the tree is
    present, past breast height and tally-size with q = p_sampled g sigma(x); unrecorded there, it was missed with
    m = q eps / (1 - q (1 - eps)) (a missed tree against one not there yet); Q_next = 1 - (1 - Q)(1 - m)."""
    eligible = batch['miss_eligible'][None]
    present = (sampled_share.clamp(0.0, 1.0) * torch.exp(log_born) * torch.sigmoid(at_limit) * eligible).clamp(max=1 - 1e-6)
    eps, rho = batch['miss_rate'][None], batch['repeat_miss_rate'][None]
    missed_before, keep = torch.zeros_like(present[..., 0]), []
    for t in range(present.shape[-1]):
        rate = eps + (rho - eps) * missed_before
        here = eligible[..., t] > 0
        keep.append(torch.where(here, 1 - rate, torch.ones_like(rate)))
        missed = present[..., t] * rate / (1 - present[..., t] * (1 - rate)).clamp(min=1e-12)
        missed_before = torch.where(here, 1 - (1 - missed_before) * (1 - missed), missed_before)
    return torch.stack(keep, -1)


@_single_threaded
def calibrate_miss(batch, log=print):
    """eps = the share of uncoded subplot-level debuts after a fully sampled earlier visit whose growth above that visit's limit, per year
    since it, exceeds G_MAX (they could not have been below the limit then: a miss). G_MAX = the MISS_QUANTILE of annual DIA growth between
    consecutive measured visible records of trees in MISS_DIA_RANGE at the first of them."""
    n, T = batch['valid'].shape
    years, dia, measured, trees = _years(batch), torch.exp(batch['log_dia']), batch['has_dia'] > 0, torch.arange(n)
    rates = []
    for j in range(T - 1):
        following = torch.full((n,), -1, dtype=torch.long)                   # the next measured slot after j
        for later in range(T - 1, j, -1): following = torch.where(measured[:, later], torch.full_like(following, later), following)
        pair = measured[:, j] & (following > j) & (dia[:, j] >= MISS_DIA_RANGE[0]) & (dia[:, j] < MISS_DIA_RANGE[1])
        nxt = following.clamp(min=0)
        span = years[trees, nxt] - years[:, j]
        rates.append(((dia[trees, nxt] - dia[:, j]) / span.clamp(min=1.0))[pair & (span >= 1.0)])
    rates = torch.cat(rates)
    assert len(rates) >= 1000, f'too few growth pairs for G_MAX: {len(rates)}'
    largest_growth = float(torch.quantile(rates.double(), MISS_QUANTILE))
    debut = batch['first_record']
    before = (debut - 1).clamp(min=0)
    at = lambda name: batch[name][trees, before]
    uncoded = ((debut > 0) & (at('sampled') > 0) & (at('sampled_share') >= 1) & (at('recorded') == 0)
               & (at('log_tally_limit') > at('log_existence_limit') + 1e-6) & (at('absence') == ABSENCE['cutoff']))   # coded misses carry the missed mode
    limit = torch.exp(at('log_tally_limit')) + HALF_UNIT
    span = (years[trees, debut] - years[trees, before]).clamp(min=0.5)
    implausible = uncoded & (batch['has_dia'][trees, debut] > 0) & ((dia[trees, debut] - limit) / span > largest_growth)
    n_uncoded = int(uncoded.sum())
    assert n_uncoded >= 500, f'too few uncoded subplot-level debuts to calibrate eps: {n_uncoded}'
    eps = float(implausible.sum()) / n_uncoded
    log(f'D76 crew-miss rate calibrated: G_MAX {largest_growth:.3f} in / yr (q{MISS_QUANTILE} of {len(rates):,} growth pairs of {MISS_DIA_RANGE[0]}-{MISS_DIA_RANGE[1]} in trees); '
        f'{int(implausible.sum()):,} of {n_uncoded:,} uncoded subplot-level debuts need more: eps {eps:.4f}')
    return eps


@_single_threaded
def calibrate_repeated_miss(batch, log=print):
    """rho from the coded misses (the missed mode at the visit before a debut >= 5 in at subplot level): their sampled pre-debut
    subplot-level visits at which the diameter, backcast from the debut with the tree's observed rate (else its wood type's median), was at
    or above the limit are tally-size empty visits; rho = trees with >= 2 of them / trees with >= 1"""
    n, T = batch['valid'].shape
    trees, debut, years, dia = torch.arange(n), batch['first_record'], _years(batch), torch.exp(batch['log_dia'])
    before = (debut - 1).clamp(min=0)
    above_existence = batch['log_tally_limit'] > batch['log_existence_limit'] + 1e-6
    coded = ((debut > 0) & (batch['absence'][trees, before] == ABSENCE['missed']) & (batch['has_dia'][trees, debut] > 0) & (dia[trees, debut] >= 5.0)
             & above_existence[trees, before])
    rate, has_rate = torch.exp(batch['log_growth_rate']), batch['has_growth_rate'] > 0
    of_wood = lambda w: coded & has_rate & (batch['softwood'] == w)
    median = {w: float(rate[of_wood(w)].median()) if bool(of_wood(w).any()) else 0.2 for w in (0.0, 1.0)}
    rate = torch.where(has_rate, rate, torch.where(batch['softwood'] > 0, torch.tensor(median[1.0]), torch.tensor(median[0.0])))
    slots = torch.arange(T)[None]
    empty = (slots < debut[:, None]) & (batch['valid'] > 0) & (batch['sampled'] > 0) & above_existence
    backcast = dia[trees, debut][:, None] - rate[:, None] * (years[trees, debut][:, None] - years)
    tally_size_empty = (empty & (backcast >= torch.exp(batch['log_tally_limit']) + HALF_UNIT)).sum(1)[coded]
    once, twice = int((tally_size_empty >= 1).sum()), int((tally_size_empty >= 2).sum())
    assert once >= 500, f'too few coded misses with a tally-size empty visit to calibrate rho: {once}'
    rho = twice / once
    log(f'D85 repeated-miss rate calibrated on {int(coded.sum()):,} coded misses: {twice:,} of {once:,} with >= 1 tally-size empty visit had >= 2: rho {rho:.3f} (fallback rates {median})')
    return rho


# ---- D85: the lower tail of the age prior

def age_scale(z0, batch):
    """the age-scale value of the latent z0: stretched by the tree's lower-tail width below the prior median"""
    width = batch['age_lower_tail'] if 'age_lower_tail' in batch else torch.ones_like(z0[0] if z0.dim() > 1 else z0)
    while width.dim() < z0.dim(): width = width[None]
    return torch.where(z0 < 0, width * z0, z0)


def apply_tail(batch, width):
    """one width for every tree, or (am. 4) {'N': .., 'P': ..} per direct age model: planted-model priors take 'P', natural-model priors
    'N', trees without a prior keep 1"""
    like = batch['age_prior_mean']
    if not isinstance(width, dict):
        batch['age_lower_tail'] = torch.full_like(like, float(width))
        return
    planted = batch['age_prior_planted'] if 'age_prior_planted' in batch else torch.zeros_like(like)
    has_prior = batch['has_age_prior'] if 'has_age_prior' in batch else torch.ones_like(like)
    batch['age_lower_tail'] = torch.where(has_prior > 0, torch.where(planted > 0, torch.full_like(like, float(width['P'])), torch.full_like(like, float(width['N']))),
                                          torch.ones_like(like))


@_single_threaded
def calibrate_tail(batch, log=print):
    """per direct model ('N' natural, 'P' planted): the half-normal fit sqrt(mean z^2) of the anchors below the coupled prior's median,
    clipped to [0.5, 1]; a model with fewer than TAIL_MIN_ANCHORS such anchors takes the pooled width. The upper side is reported only."""
    has_prior = batch['has_age_prior'] > 0 if 'has_age_prior' in batch else torch.ones(batch['valid'].shape[0], dtype=torch.bool)
    tree, total = _anchor_total_ages(batch, has_prior)
    z = ((torch.log(total) - batch['age_prior_mean'][tree] - batch['age_prior_shift'][tree]) / (batch['age_prior_sd'][tree] * batch['age_prior_sd_factor'][tree])).double()
    planted = (batch['age_prior_planted'][tree] > 0) if 'age_prior_planted' in batch else torch.zeros_like(z, dtype=torch.bool)
    width = lambda z: float(min(1.0, max(0.5, torch.sqrt((z[z < 0] ** 2).mean()))))
    assert int((z < 0).sum()) >= TAIL_MIN_ANCHORS, f'too few anchors below the prior median to calibrate the lower tail: {int((z < 0).sum())}'
    pooled, out = width(z), {}
    for model, chosen in (('N', ~planted), ('P', planted)):
        zm = z[chosen]
        below = int((zm < 0).sum())
        out[model] = width(zm) if below >= TAIL_MIN_ANCHORS else pooled
        log(f'D85 lower tail, {model} model: {len(zm):,} anchor rows, {below:,} below the prior median'
            + (f': sigma_L {out[model]:.3f}' if below >= TAIL_MIN_ANCHORS else f' (< {TAIL_MIN_ANCHORS}): the pooled sigma_L {pooled:.3f}')
            + (f'; upper side {float(torch.sqrt((zm[zm >= 0] ** 2).mean())):.3f} (not applied)' if int((zm >= 0).sum()) else ''))
    log(f'D85 lower tail: sigma_L N {out["N"]:.3f}, P {out["P"]:.3f} (pooled {pooled:.3f}, {len(z):,} anchor rows)')
    return out
