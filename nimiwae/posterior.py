"""What a trained model says about a tree: the posterior over its latents, and the products made from it.

    AgeGrid              the exact grid over the age latent, the rest of z by importance draws (D70 am. 14)
    age_posterior        P(age latent | x) on the grid
    summaries            per-slot posterior summaries of a batch (impute); by draws, or with the age on the grid
    lineage_draws        coherent draws of whole lineages; by draws, or with the age on the grid
    grid_products        summaries, draws and age quantiles of one batch from ONE draw set (D90 item 5)
    impute               per slot: P(exists), P(dead / cut), size given existence and its 10 / 90 %, basal area
    sample_lineages      the cohort product: lineage draws with one appearance, at most one end, sizes bounded by the tree's records
    stand_totals         stems and basal area per visit from completed lineages
    predictions          impute's columns on the frame rows (nim_*)"""
import math
import numpy as np, pandas as pd, torch
from .constants import MAX_SLOTS, LATENT_DIM, HALF_UNIT, BASAL_AREA_PER_IN2, SCORE_GRID, PRODUCT_GRID
from .model import LOG_SQRT_2PI, dia_log_sd
from .tensors import build_tensors, subset

END_SLOTS = MAX_SLOTS + 1       # an end at each slot, or (the last index) alive through the span


def alive_mask(valid):
    """[1, trees, ends, slots]: slot t lies before end e (or the tree is alive through the span) and inside the frame"""
    n_slots = valid.sum(1).long()
    end = torch.arange(END_SLOTS, device=valid.device)[None, None, :, None]
    slot = torch.arange(MAX_SLOTS, device=valid.device)[None, None, None, :]
    return ((slot < end) | (end == MAX_SLOTS)).float() * (slot < n_slots[None, :, None, None]).float()


def weighted_median(values, weights):
    """the weighted median over the first dimension; weights [K, trees] or [K, trees, slots] summing to 1"""
    ordered, order = torch.sort(values, 0)
    cumulative = torch.cumsum((weights[..., None] if weights.dim() < values.dim() else weights).expand_as(values).gather(0, order), 0)
    return ordered.gather(0, (cumulative < 0.5).sum(0, keepdim=True).clamp(max=values.shape[0] - 1))[0]


def within_records(values, observed, has, monotone=False, lower=True):
    """D54 am. 7: imputed slots bounded by the tree's own measurements: at least the largest at or before, at most the smallest at or
    after (where a tree's records decrease the bounds cross and the slot is clamped between them); observed slots keep their value"""
    LOW, HIGH = -1e9, 1e9
    low = torch.cummax(torch.where(has > 0, observed, torch.full_like(observed, LOW)), 1).values
    high = torch.flip(torch.cummin(torch.flip(torch.where(has > 0, observed, torch.full_like(observed, HIGH)), [1]), 1).values, [1])
    a, b = torch.minimum(low, high), torch.maximum(low, high)
    a = torch.where(low <= LOW / 2, torch.full_like(a, LOW), a)
    b = torch.where(high >= HIGH / 2, torch.full_like(b, HIGH), b)
    a = torch.where((low > LOW / 2) & (high >= HIGH / 2), low, a)
    b = torch.where((high < HIGH / 2) & (low <= LOW / 2), high, b)
    if not lower: a = torch.full_like(a, LOW)
    out = torch.minimum(torch.maximum(values, a), b)
    if monotone: out = torch.cummax(out, 1).values      # per-slot medians can dip as the mix of existing draws changes
    return torch.where(has > 0, observed, out)


def grid_quantiles(grid, probability, quantiles):
    """quantiles [len(quantiles), trees] of a grid posterior, each node holding its cell; piecewise linear in the cumulative probability"""
    step = grid[1] - grid[0]
    edges = torch.cat([grid[:1] - step / 2, grid + step / 2])
    cdf = torch.cat([torch.zeros_like(probability[:, :1]), probability.cumsum(1)], 1).contiguous()
    q = torch.as_tensor(quantiles, dtype=cdf.dtype)
    cell = torch.stack([torch.searchsorted(cdf, x.expand(cdf.shape[0], 1).contiguous()).clamp(1, grid.shape[0])[:, 0] for x in q])
    trees = torch.arange(cdf.shape[0])
    low, high = cdf[trees, cell - 1], cdf[trees, cell]
    return edges[cell - 1] + (q[:, None] - low) / (high - low).clamp(min=1e-12) * step


# ---- the age grid

class AgeGrid:
    """The decoder never reads the age latent, so the rest of z is drawn once (K draws from q), the decoder runs once on those draws and
    is cached, and only the age terms (birth gate, gated tally rule, anchors) are re-scored at each of the G grid values. joint(i) scores
    the draws at grid value i; its 'log_weight_grid' = log p(x, age = g, rest_k) - log q(rest_k), so a posterior over (g, k) is their softmax
    over both (a Riemann sum over the uniform grid). Use as a context manager: the model's cache is always cleared on exit."""

    def __init__(self, model, batch, K=100, G=61, zmax=3.6):
        assert model.age, 'the grid is over the age latent'
        self.model, self.batch, self.K = model, batch, K
        self.mean, self.log_var = model.encode(batch, use_cache=False)
        self.grid = torch.linspace(-zmax, zmax, G, device=self.mean.device)
        self.rest, log_q = model.sample_latent(self.mean, self.log_var, K)
        self.log_q_rest = log_q - self._log_q_age(self.rest[..., 0])            # exact: no inverse pass through a flow
        self.disturbance = self.effects = None                                  # the form's other latents are drawn once too: neither reads the age
        if model.disturbance is not None:
            mean, log_var = model.disturbance_posterior(self.rest, batch)
            self.disturbance = (mean + torch.exp(0.5 * log_var) * torch.randn_like(mean), mean, log_var)
        if model.n_effects:
            mean, log_var = model.effect_posterior()
            self.effects = (mean[None] + torch.exp(0.5 * log_var)[None] * torch.randn(K, *mean.shape, device=mean.device), mean, log_var)

    def _log_q_age(self, x):
        return -0.5 * (x - self.mean[:, 0]) ** 2 / torch.exp(self.log_var[:, 0]) - 0.5 * self.log_var[:, 0] - LOG_SQRT_2PI

    def __enter__(self):
        z = self.rest.clone()
        z[..., 0] = 0.0
        self.model.cached = None
        decoded = self.model.decode(z, self.batch, self.disturbance[0].clamp(0.0, 1.0) if self.disturbance else None, self.effects[0] if self.effects else None)
        self.model.cached = dict(posterior=(self.mean, self.log_var), decoded=decoded,
                                 **({'disturbance': self.disturbance} if self.disturbance else {}), **({'effects': self.effects} if self.effects else {}))
        return self

    def __exit__(self, *exception):
        self.model.cached = None

    def joint(self, i):
        z = self.rest.clone()
        z[..., 0] = self.grid[i]
        log_q_age = self._log_q_age(self.grid[i])
        out = self.model.joint(self.batch, self.K, z=z, log_q_z=log_q_age[None] + self.log_q_rest)
        out['log_weight_grid'] = out['log_weight'] + log_q_age[None]
        return out

    def log_weights(self):
        """[G, K, trees]"""
        return torch.stack([self.joint(i)['log_weight_grid'] for i in range(len(self.grid))])


@torch.no_grad()
def age_posterior(model, batch, K=100, G=SCORE_GRID['G'], zmax=SCORE_GRID['zmax']):
    """-> the grid, and [trees, G] the exact posterior of the age latent on it"""
    with AgeGrid(model, batch, K, G, zmax) as grid:
        return grid.grid, torch.softmax(torch.logsumexp(grid.log_weights(), 1).T, 1)


# ---- posteriors of one batch

def _end_weights(out):
    """[K, trees, ends, 2]: the weight of draw k with end e and cause f"""
    return torch.softmax(out['log_weight'], 0)[..., None, None] * torch.exp(out['log_end_posterior'])


def _exists_weights(end_weights, valid, exists):
    """[K, trees, slots]: the weight of draw k being alive and existing at slot t"""
    return (end_weights.sum(-1)[..., None] * alive_mask(valid)).sum(2) * exists


def summaries(model, batch, K):
    """what impute needs, by K importance draws of every latent: end_weight [K, trees, ends, 2], exists_weight [K, trees, slots], the size
    paths dia, ht [K, trees, slots] and the measurement scale"""
    out = model.joint(batch, K)
    weights = _end_weights(out)
    return dict(end_weight=weights, exists_weight=_exists_weights(weights, batch['valid'], out['exists']), dia=out['dia'], ht=out['ht'], log_sd_dia=out['log_sd_dia'])


def lineage_draws(model, batch, K, n_draws):
    """n_draws posterior draws per tree of (z, end, cause) from K importance draws: the draw's size paths dia, ht [trees, draws, slots],
    end, cause [trees, draws], whether it is born [trees, draws, slots] and, for age models, its ages"""
    out = model.joint(batch, K)
    weights = _end_weights(out)
    n = weights.shape[1]
    picked = torch.multinomial(weights.permute(1, 0, 2, 3).reshape(n, -1) + 1e-30, n_draws, replacement=True)
    k, end_cause = picked // (END_SLOTS * 2), picked % (END_SLOTS * 2)
    tree = torch.arange(n)[:, None].expand(-1, n_draws)
    draws = dict(dia=out['dia'][k, tree], ht=out['ht'][k, tree], end=end_cause // 2, cause=end_cause % 2, born=out['born'][k, tree])
    if model.age: draws['age'] = model.ages(out['z'], batch)[k, tree]
    return draws


@torch.no_grad()
def grid_products(model, batch, K=2000, n_draws=0, quantiles=None, G=PRODUCT_GRID['G'], zmax=PRODUCT_GRID['zmax']):
    """One draw set (one AgeGrid, one set of weights P(g, k | x)) -> (summaries, lineage draws, ages at the age quantiles, the effective
    number of (g, k) pairs, the effective number of draws of the rest of z), so medians, draws and ages cannot disagree beyond the
    posterior itself. n_draws = 0: no draws; quantiles None: no ages."""
    with AgeGrid(model, batch, K, G, zmax) as grid:
        log_weights = grid.log_weights()
        n_grid, K, n = log_weights.shape
        device = log_weights.device
        weights = torch.softmax(log_weights.reshape(n_grid * K, n), 0)                         # P(g, k | x) per tree
        effective, effective_rest = 1.0 / (weights ** 2).sum(0), 1.0 / (weights.reshape(n_grid, K, n).sum(0) ** 2).sum(0)
        if n_draws:                                                                            # each draw: a grid age and a draw of the rest, then an end and cause
            picked = torch.multinomial(weights.T + 1e-30, n_draws, replacement=True)
            grid_i, k = picked // K, picked % K
            tree = torch.arange(n, device=device)[:, None].expand(-1, n_draws)
            end = torch.full((n, n_draws), -1, dtype=torch.long, device=device)
            cause, born = end.clone(), torch.zeros(n, n_draws, MAX_SLOTS, dtype=torch.bool, device=device)
        weights, alive = weights.reshape(n_grid, K, n), alive_mask(batch['valid'])
        end_weight = exists_weight = 0.0
        for i in range(n_grid):
            out = grid.joint(i)
            end_posterior = torch.exp(out['log_end_posterior'])
            here = end_posterior * weights[i][..., None, None]
            end_weight, exists_weight = end_weight + here, exists_weight + (here.sum(-1)[..., None] * alive).sum(2) * out['exists']
            if n_draws and bool((grid_i == i).any()):
                at = grid_i == i
                of_draw = end_posterior[k, tree][at]
                end_cause = torch.multinomial(of_draw.reshape(of_draw.shape[0], -1) + 1e-30, 1)[:, 0]
                end[at], cause[at], born[at] = end_cause // 2, end_cause % 2, out['born'][k, tree][at]
        summary = dict(end_weight=end_weight, exists_weight=exists_weight, dia=out['dia'], ht=out['ht'], log_sd_dia=out['log_sd_dia'])   # sizes depend on k only
        draws = ages = None
        latent = lambda age_latent: torch.cat([age_latent[..., None], torch.zeros(*age_latent.shape, LATENT_DIM - 1, device=device)], -1)   # only the age latent enters ages()
        if n_draws:
            draws = dict(dia=out['dia'][k, tree], ht=out['ht'][k, tree], end=end, cause=cause, born=born,
                         age=model.ages(latent(grid.grid[grid_i].T), batch).permute(1, 0, 2), age_latent=grid.grid[grid_i])
        if quantiles is not None:
            age_probability = torch.softmax(torch.logsumexp(log_weights, 1).T, 1)
            ages = model.ages(latent(grid_quantiles(grid.grid.cpu(), age_probability.cpu(), list(quantiles)).to(device)), batch)
        return summary, draws, ages, effective, effective_rest


# ---- products

SUMMARY_COLUMNS = dict(p_exists='pE', p_dead='pDie', p_cut='pCut', log_dia='lD', log_ht='lH', q10='q10', q90='q90', basal_area='BA', log_dia_latent='lD_u')   # -> nim_<name> on the rows


def slot_summaries(posterior, batch, n_samples=200, interval_widths=None):
    """Per slot of one batch, from its posterior (summaries or grid_products; on the CPU): p_exists, p_dead, p_cut; log_dia_latent (the
    unconditional median of the latent diameter); size given existence: log_dia, log_ht (medians, within the tree's records; undefined
    where no draw exists), q10 / q90 of a measured log DIA, basal_area; the same before the bounds (log_dia_raw, basal_area_raw); in_span.
    interval_widths: {'pre': (small, large), 'post': (small, large)} width factors of the interval before the debut / after the last record,
    for trees imputed below / above 2 in (fit_width)."""
    widths = interval_widths or {'pre': (1.0, 1.0), 'post': (1.0, 1.0)}
    slots = torch.arange(MAX_SLOTS)
    end_weight, exists_weight = posterior['end_weight'], posterior['exists_weight']
    n = end_weight.shape[1]
    end, slot = torch.arange(END_SLOTS)[None, None, :, None], slots[None, None, None, :]
    gone = ((slot >= end) & (end < MAX_SLOTS)).float()
    p_dead, p_cut = (end_weight[..., 0][..., None] * gone).sum((0, 2)), (end_weight[..., 1][..., None] * gone).sum((0, 2))
    dia, ht = posterior['dia'], posterior['ht']
    log_dia_latent = torch.log(weighted_median(dia, end_weight.sum(-1).sum(-1)).clamp(min=1e-3))
    total = exists_weight.sum(0)
    given_existence, defined = exists_weight / total[None].clamp(min=1e-12), total > 1e-9
    log_dias, log_hts = torch.log(dia.clamp(min=1e-3)), torch.log(ht.clamp(min=1.0))
    log_dia, log_ht = weighted_median(log_dias, given_existence), weighted_median(log_hts, given_existence)
    basal_area = (given_existence * BASAL_AREA_PER_IN2 * dia ** 2).sum(0)
    measurement_sd = torch.sqrt(torch.exp(2 * dia_log_sd(log_dias)) + torch.exp(2 * posterior['log_sd_dia']))
    before_debut, after_last = slots[None] < batch['first_record'][:, None], slots[None] > batch['last_record'][:, None]
    q10, q90 = [], []
    for t in range(MAX_SLOTS):                             # the 10 / 90 % of a measurement: draws of the path plus measurement noise
        k = torch.multinomial(given_existence[:, :, t].T + 1e-12, n_samples, replacement=True)
        tree = torch.arange(n)[:, None]
        sample = log_dias[:, :, t].T[tree, k] + measurement_sd[:, :, t].T[tree, k] * torch.randn(n, n_samples)
        small = log_dia[:, t] < math.log(2.0)
        width = lambda kind: torch.where(small, torch.tensor(float(widths[kind][0])), torch.tensor(float(widths[kind][1])))
        factor = torch.where(before_debut[:, t], width('pre'), torch.where(after_last[:, t], width('post'), torch.ones(n)))
        q = torch.quantile(log_dia[:, t, None] + factor[:, None] * (sample - log_dia[:, t, None]), torch.tensor([0.1, 0.9]), dim=1)
        q10.append(q[0]); q90.append(q[1])
    bounded = within_records(log_dia, batch['log_dia'], batch['has_dia'], monotone=True)
    shift = bounded - log_dia
    undefined = lambda x: torch.where(defined | (batch['has_dia'] > 0), x, torch.full_like(x, float('nan')))
    return dict(p_exists=exists_weight.sum(0), p_dead=p_dead, p_cut=p_cut,
                log_dia_latent=within_records(log_dia_latent, batch['log_dia'], batch['has_dia'], lower=False),
                log_dia_raw=undefined(log_dia), basal_area_raw=undefined(basal_area), log_dia=undefined(bounded),
                log_ht=undefined(within_records(log_ht, batch['log_ht'], batch['has_ht'], monotone=True)),
                q10=undefined(torch.stack(q10, 1) + shift), q90=undefined(torch.stack(q90, 1) + shift), basal_area=undefined(basal_area * torch.exp(2 * shift)),
                in_span=batch['in_span'])


def coherent_lineages(draws, batch, n_draws):
    """lineage draws of one batch (lineage_draws or grid_products; on the CPU) -> tensors [trees, draws, ..]: exists (one contiguous
    interval: from the first slot at the tally level or with a visible record, until the end), dia, ht (within the tree's records; 0 where
    it does not exist), start, end, cause (-1: no end), age; NaN outside the tree's sampled span"""
    slots = torch.arange(MAX_SLOTS)[None, None]
    end, n = draws['end'], batch['valid'].shape[0]
    n_slots = batch['valid'].sum(1).long()[:, None, None]
    level = torch.exp(batch['log_existence_limit'][:, :1])[:, None]                             # the smallest tally level (less half a unit)
    per_draw = lambda x: x[:, None].expand(-1, n_draws, -1)
    candidate = ((draws['dia'] >= level) & draws['born']) | per_draw(batch['recorded'] > 0)     # not before birth (D70)
    first = torch.where(candidate.any(-1), torch.argmax(candidate.float(), -1), torch.full_like(end, MAX_SLOTS))
    exists = (slots >= first[..., None]) & ((slots < end[..., None]) | (end[..., None] == MAX_SLOTS)) & (slots < n_slots)

    def bounded(path, floor, observed, has):
        flat = within_records(torch.log(path.clamp(min=floor)).reshape(n * n_draws, MAX_SLOTS), per_draw(observed).reshape(n * n_draws, MAX_SLOTS),
                              per_draw(has).reshape(n * n_draws, MAX_SLOTS))
        return flat.reshape(n, n_draws, MAX_SLOTS)
    log_dia, log_ht = bounded(draws['dia'], 1e-3, batch['log_dia'], batch['has_dia']), bounded(draws['ht'], 1.0, batch['log_ht'], batch['has_ht'])
    log_dia = torch.maximum(log_dia, torch.where(exists, torch.log(level.expand_as(log_dia) + HALF_UNIT), torch.full_like(log_dia, -50.0)))   # at the level while existing
    in_span = per_draw(batch['in_span'] > 0)
    nan = torch.full_like(log_dia, float('nan'))
    size = lambda log_size: torch.where(in_span & exists, torch.exp(log_size), torch.where(in_span, torch.zeros_like(log_size), nan))
    out = dict(exists=torch.where(in_span, exists.float(), nan), dia=size(log_dia), ht=size(log_ht),
               start=torch.where(exists.any(-1), torch.argmax(exists.float(), -1), torch.full_like(end, MAX_SLOTS)), end=end,
               cause=torch.where(end < MAX_SLOTS, draws['cause'], torch.full_like(draws['cause'], -1)))
    if 'age' in draws: out['age'] = torch.where(in_span, draws['age'], nan)
    if 'age_known_bias' in batch: out['age_known_bias'] = batch['age_known_bias'] > 0          # D79: the tree's age prior is a known exception
    return out


def _batches(model, batch, size):
    """(the batch's pieces on the CPU, the same on the model's device)"""
    device = next(model.parameters()).device
    for first in range(0, batch['valid'].shape[0], size):
        piece = subset(batch, slice(first, first + size))
        yield piece, ({name: tensor.to(device) for name, tensor in piece.items()} if device.type != 'cpu' else piece)


def _to_cpu(tensors):
    return {name: value.cpu() if torch.is_tensor(value) else value for name, value in tensors.items()}


@torch.no_grad()
def impute(model, batch, K=100, batch_size=512, n_samples=200, interval_widths=None, age='draws'):
    """slot_summaries of every tree. age: 'draws' integrates every latent by importance draws (as the cross-validation scores); 'grid'
    integrates the age latent on the exact grid. D81: per-tree summaries shrink old trees toward the middle; never build age
    distributions or cohort birth dates from them, use sample_lineages (docs/NIMIWAE_AGE_LIMITS.md)."""
    assert age in ('draws', 'grid'), age
    parts = []
    for piece, on_device in _batches(model, batch, batch_size):
        posterior = grid_products(model, on_device, K)[0] if age == 'grid' else summaries(model, on_device, K)
        parts.append(slot_summaries(_to_cpu(posterior), piece, n_samples, interval_widths))
    return {name: torch.cat([p[name] for p in parts]) for name in parts[0]}


@torch.no_grad()
def sample_lineages(model, batch, n_draws=10, K=100, batch_size=512, age=None):
    """coherent_lineages of every tree, as numpy arrays. age: 'grid' (the default for age models) draws the age latent from its exact
    grid posterior jointly with the rest, so a lineage's existence and ages come from one draw; 'draws': importance draws for every latent.
    D81: these draws are what age products must use: they reproduce the old tail, where per-tree medians keep half of it."""
    age = age or ('grid' if model.age else 'draws')
    assert age in ('draws', 'grid'), age
    parts = []
    for piece, on_device in _batches(model, batch, batch_size):
        draws = grid_products(model, on_device, K, n_draws)[1] if age == 'grid' else lineage_draws(model, on_device, K, n_draws)
        parts.append(coherent_lineages(_to_cpu(draws), piece, n_draws))
    return {name: torch.cat([p[name] for p in parts]).numpy() for name in parts[0]}


@torch.no_grad()
def stand_totals(model, rows, n_draws=50, K=100, by=('statecd', 'unitcd', 'countycd', 'plot', 'subp', 'invyr'), group_columns=()):
    """Stems and basal area per visit from completed lineages: per draw every tree-visit gets its expansion, the TPA_UNADJ of the tree's
    record on the LARGEST nested plot it was ever tallied on (its smallest observed TPA_UNADJ) where it exists, else 0 (D54 am. 9: each
    tree-visit is counted in exactly one group); summed per `by` (+ group_columns), then mean and 10 / 90 % over the draws. Saplings (below
    the design's subplot level) and larger trees separately. Slots outside a tree's sampled span contribute nothing."""
    batch, _, rows = build_tensors(rows, model.vocabulary)
    lineages = sample_lineages(model, batch, n_draws=n_draws, K=K)
    tree, slot = rows.tree_index.to_numpy(), rows.slot_index.to_numpy()
    visible = (rows.slot_kind == 'real').to_numpy() & ~(rows.hidden.fillna(False).to_numpy(bool) if 'hidden' in rows else np.zeros(len(rows), bool))
    expansion = pd.Series(np.where(visible, rows.tpa.to_numpy(float), np.nan), index=tree).groupby(level=0).min().reindex(range(batch['valid'].shape[0])).to_numpy()[tree]
    exists, dia = np.nan_to_num(lineages['exists'][tree, :, slot], nan=0) > 0, np.nan_to_num(lineages['dia'][tree, :, slot], nan=0)   # [rows, draws]
    stems = np.where(exists, expansion[:, None], 0.0)
    if 'old_list' in batch: stems = stems * (1.0 - batch['old_list'].numpy()[tree, slot])[:, None]   # D90 item 3: one sapling list per visit
    basal_area = BASAL_AREA_PER_IN2 * dia ** 2 * stems
    sapling = dia < rows.thr_subp.to_numpy(float)[:, None]
    keys = rows[list(by) + list(group_columns)].reset_index(drop=True)
    out = keys.drop_duplicates().reset_index(drop=True)
    group = keys.merge(out.reset_index(), on=list(keys.columns), how='left')['index'].to_numpy()
    for name, values in (('tpa_sapling', stems * sapling), ('tpa_tree', stems * ~sapling), ('ba_sapling', basal_area * sapling), ('ba_tree', basal_area * ~sapling)):
        total = np.zeros((len(out), values.shape[1]))
        np.add.at(total, group, values)
        out[f'{name}_mean'], out[f'{name}_q10'], out[f'{name}_q90'] = total.mean(1), np.quantile(total, 0.1, 1), np.quantile(total, 0.9, 1)
    return out


def monotone_violations(values, batch, tolerance=1e-6):
    """trees whose path decreases between two slots up to the first record"""
    before = (torch.arange(MAX_SLOTS)[None] <= batch['first_record'][:, None]) & (batch['valid'] > 0)
    return int((((values[:, 1:] - values[:, :-1]) < -tolerance) & before[:, 1:] & before[:, :-1]).any(1).sum())


def predictions(model, rows, K=100, interval_widths=None, age='draws'):
    """the frame rows with impute's columns nim_pE, nim_pDie, nim_pCut, nim_lD, nim_lH, nim_q10, nim_q90, nim_BA, nim_lD_u; and the number
    of trees whose latent median decreases before the debut"""
    batch, _, rows = build_tensors(rows, model.vocabulary)
    imputed = impute(model, batch, K, interval_widths=interval_widths, age=age)
    tree, slot = rows.tree_index.to_numpy().copy(), rows.slot_index.to_numpy().copy()
    for name, column in SUMMARY_COLUMNS.items(): rows[f'nim_{column}'] = imputed[name][tree, slot].numpy()
    return rows, (monotone_violations(imputed['log_dia_latent'], batch),)
