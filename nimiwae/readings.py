"""Readings: what a trained growth form does, on a sample of held trees. They are diagnostics written next to a run's scores, never bars
(except HANDLE_BAR, D96).

    growth_readings      D92 / D95: the form's own quantities with latents drawn from the model's prior p(z | statics)
    disturbance_readings D96: the disturbance latent's posterior: where it is on, what it does, what inducing it does (the handle bar)
    ceiling_readings     D97: the ceilings and their tree effect
    tree_prior_readings  D98: what the population gives, the caps, the tree effects, the responses to events, inducing an event"""
import contextlib, math
import numpy as np, pandas as pd, torch, torch.nn.functional as F
from .constants import (TREE_KEY, MAX_SLOTS, CELL_STATE, COVARIATES, TREATMENT_CODES, DISTURBANCE_CODES, NEIGHBOUR_FATE_GROUPS, NEIGHBOUR_FATE_COLUMNS, EVENT_YEAR_COLUMNS,
                        INTERVAL_CHANNEL, DISTURBANCE_BACKGROUND, CEILING_LOW, CEILING_HIGH, CEILING_SPREAD, TREE_RATE_SPREAD, RESPONSE_SPREAD, HEIGHT_SPREAD)
from .growth import Disturbance, CEILING_FORMS, relax
from .tensors import build_tensors, subset, event_year_channels

LATENTS = 'p(z | statics)'      # what the growth readings draw their latents from; a readings file carries it, and files without it are redone (D92 am. 13)
ABRUPT_DAMAGE = [0, 2, 3, 4, 6]  # damage groups that can appear within an interval: insect, fire, animal, abiotic, human
HANDLE_BAR = 0.05               # D96: at most this posterior share of disturbed intervals among those with no recorded event (three times the background)
N_TREATMENTS, N_DISTURBANCES = len(TREATMENT_CODES), len(DISTURBANCE_CODES) - 1     # the first event features: treatment shares, then disturbance shares but 60
NEIGHBOURS_CUT_AT_LEVEL = N_TREATMENTS + N_DISTURBANCES + 9                         # the event feature "neighbours at the tally level cut"


def quantiles(x):
    return {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)} if len(x) else None


def weighted_quantile(x, weights, p):
    if not len(x): return None
    order = np.argsort(x)
    return float(x[order][min(np.searchsorted(np.cumsum(weights[order]) / weights.sum(), p), len(x) - 1)])


def _sample(model, held, n_trees, seed):
    """the tensors of a sample of held trees -> batch, rows"""
    torch.manual_seed(seed)
    trees = held[TREE_KEY].drop_duplicates()
    batch, _, rows = build_tensors(held.merge(trees.sample(min(n_trees, len(trees)), random_state=seed), on=TREE_KEY), model.vocabulary)
    return batch, rows


def _pieces(model, batch, size):
    device = next(model.parameters()).device
    for first in range(0, batch['valid'].shape[0], size):
        yield slice(first, first + size), {name: tensor.to(device) for name, tensor in subset(batch, slice(first, first + size)).items()}


@contextlib.contextmanager
def _decoder_state(model):
    """captures the decoder's per-visit state ('state') and its output layer ('head') at every decode"""
    captured = {}
    hook = model.decoder_head.register_forward_hook(lambda module, inputs, output: captured.update(state=inputs[0], head=output))
    try: yield captured
    finally: hook.remove()


def prior_latents(model, batch, K):
    """K draws of z from the model's own prior p(z | statics): NOT N(0, 1), whose draws are latents the model never uses (D92 am. 13)"""
    mean, log_var = model.prior(batch)
    return mean[None] + torch.exp(0.5 * log_var)[None] * torch.randn(K, *mean.shape, device=mean.device)


def _split_against_year(pairs):
    """the predicted split against the recorded year's position in the interval: pairs [n, 2]"""
    varies = pairs[:, 0].std() > 0 and pairs[:, 1].std() > 0
    return dict(n=int(len(pairs)), mean_abs_diff=float(np.abs(pairs[:, 0] - pairs[:, 1]).mean()), corr=float(np.corrcoef(pairs[:, 0], pairs[:, 1])[0, 1]) if varies else None)


def _last_interval(batch):
    """per tree: its last visible record, the slot after it, and whether both are an interval inside the frame"""
    last = batch['last_record']
    after = (last + 1).clamp(max=MAX_SLOTS - 1)
    return last, after, (last >= 1) & (last + 1 < MAX_SLOTS) & (batch['valid'].gather(1, after[:, None])[:, 0] > 0)


def _effect_summary(means, sds, names):
    return {name: dict(posterior_sd_mean=float(sds[:, j].mean()), sd_of_posterior_means=float(means[:, j].std()), mean=float(means[:, j].mean())) for j, name in enumerate(names)}


# ---- D92 / D95: the form's own quantities under the prior

@torch.no_grad()
def growth_readings(model, held, n_trees=20000, K=4, seed=0):
    form = model.growth_name
    if form in ('crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd') + CEILING_FORMS: return _regime_readings(model, held, n_trees, K, seed)
    if form not in ('cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx'): return {}
    batch, _ = _sample(model, held, n_trees, seed)
    growth, steps, regimes = model.growth, [], []
    with _decoder_state(model) as captured:
        for _, b in _pieces(model, batch, 512):
            dia = model.decode(prior_latents(model, b, K), b).dia
            state, head = captured['state'], captured['head']
            valid = b['valid'][None].expand(K, -1, -1) > 0
            duration = b['covariates'][..., INTERVAL_CHANNEL].clamp(min=0.0)[None].expand(K, -1, -1)       # decades
            real = valid & (duration > 0)
            if form == 'cft':        # one step against two half steps of the DIA increment; the rate and the relaxation
                speed, target = F.softplus(growth.speed(state)), torch.tanh(growth.target(state))
                rate = lambda cell: F.softplus(growth.readout(cell))[..., 0]
                cell = target[:, :, 0]
                for t in range(1, MAX_SLOTS):
                    d = duration[..., t] * valid[..., t]
                    step = lambda cell, d: relax(cell, target[:, :, t], speed[:, :, t], d[..., None], lambda c: rate(c)[..., None])
                    (whole, after), (first_half, middle) = step(cell, d), step(cell, d / 2)
                    second_half, after_two = step(middle, d / 2)
                    whole, first_half, second_half = whole[..., 0], first_half[..., 0], second_half[..., 0]
                    steps.append(torch.stack([((whole - first_half - second_half).abs() / whole.clamp(min=1e-6))[real[..., t]], (after - after_two).abs().amax(-1)[real[..., t]],
                                              (whole / d.clamp(min=1e-6))[real[..., t]], speed[:, :, t].mean(-1)[real[..., t]]], 1).cpu())
                    cell = after
            elif form in ('crx', 'cfcx', 'cftx'):     # the split; crx: the change it spends at coded and uncoded intervals
                later = real[..., 1:]
                split = torch.sigmoid(growth.split(state)[..., 0])[..., 1:]
                change = growth.change(state)[..., 0][..., 1:].abs() if form == 'crx' else torch.zeros_like(split)
                coded = (b['covariates'][..., INTERVAL_CHANNEL + 1:len(COVARIATES)].sum(-1) > 0)[None].expand(K, -1, -1)[..., 1:]   # any treatment or disturbance code at the visit
                if model.event_years: year_recorded, year_position = (b['covariates'][..., model.event_year_channel + j][None].expand(K, -1, -1)[..., 1:] for j in (0, 1))
                else: year_recorded, year_position = torch.zeros_like(split), torch.zeros_like(split)
                steps.append(torch.stack([split[later], change[later], coded[later].float(), year_recorded[later], year_position[later]], 1).cpu())
                if form == 'crx': regimes.append(torch.cat([torch.exp(growth.rate(state[:, :, 0]).clamp(-9.0, 0.7)), torch.exp(growth.excess(state[:, :, 0]).clamp(-5.0, 6.0))], -1).reshape(-1, 4).cpu())
            elif form == 'cr':       # the share of the gap to the ceiling that each step closes
                gap = F.softplus(head[..., 0]) + 1e-3
                steps.append(((dia[..., 1:] - dia[..., :-1]) / gap[..., 1:])[real[..., 1:]].cpu())
            else:                    # cfc: one step over the interval against two half steps from the same state and input
                cell = torch.zeros(K, b['valid'].shape[0], CELL_STATE, device=state.device)
                increment = lambda cell: F.softplus(growth.readout(cell))[..., 0]
                for t in range(MAX_SLOTS):
                    one = growth.cell(cell, state[:, :, t], duration[..., t])
                    two = growth.cell(growth.cell(cell, state[:, :, t], duration[..., t] / 2), state[:, :, t], duration[..., t] / 2)
                    steps.append(((increment(one) - increment(two)).abs() / increment(one).clamp(min=1e-6))[real[..., t]].cpu())
                    cell = torch.where(valid[..., t, None], one, cell)
    a = torch.cat(steps).numpy()
    if form == 'cft':
        return dict(growth='cft', steps=int(len(a)), one_vs_two_half_steps_rel_diff=quantiles(a[:, 0]), state_max_abs_diff=float(a[:, 1].max()),
                    dia_rate_in_per_decade=quantiles(a[:, 2]), relaxation_per_decade=quantiles(a[:, 3]))
    if form in ('crx', 'cfcx', 'cftx'):
        coded, uncoded, dated = a[a[:, 2] > 0], a[a[:, 2] == 0], a[a[:, 3] > 0]
        out = dict(growth=form, steps=int(len(a)), split=quantiles(a[:, 0]))
        if form == 'crx':
            regime = torch.cat(regimes).numpy()
            change = lambda x: dict(n=int(len(x)), **(quantiles(x[:, 1]) or {}), share_above_0p1=float((x[:, 1] > 0.1).mean()) if len(x) else None)
            out.update(abs_change_log_rate=dict(coded=change(coded), uncoded=change(uncoded)), rate_per_year=dict(dia=quantiles(regime[:, 0]), ht=quantiles(regime[:, 1])),
                       ceiling_excess=dict(dia_in=quantiles(regime[:, 2]), ht_ft=quantiles(regime[:, 3])))
        else: out.update(split_coded=dict(n=int(len(coded)), **(quantiles(coded[:, 0]) or {})), split_uncoded=dict(n=int(len(uncoded)), **(quantiles(uncoded[:, 0]) or {})))
        if model.event_years and len(dated) > 1: out['split_vs_recorded_year'] = _split_against_year(dated[:, [0, 4]])
        return out
    if form == 'cfc': return dict(growth='cfc', steps=int(len(a)), one_vs_two_half_steps_rel_diff=quantiles(a))
    shape = torch.exp(growth.shape.weight.clamp(-1.0, 1.5)).cpu().numpy()
    code = {i: k for k, i in model.vocabulary['spcd'].items()}
    return dict(growth='cr', steps=int(len(a)), gap_share_closed=quantiles(a), share_at_ceiling=float((a > 0.95).mean()),
                shape_p={str(code.get(int(i), int(i))): dict(n=int(c), dia=float(shape[int(i), 0]), ht=float(shape[int(i), 1]))
                         for i, c in pd.Series(batch['species'].numpy()).value_counts().head(15).items()})


def _regime_readings(model, held, n_trees, K, seed):
    """D95 (and the D96 / D97 forms): the share of intervals with a recorded event; the first regime's quantities; for the event forms, at
    flagged intervals: the split, how far the regime moves there (cre: |change of the log rate|; cfe: the mean |change of the target|)
    and, where the data date an event in the interval (never an input), the split against the recorded year's position"""
    batch, rows = _sample(model, held, n_trees, seed)
    form, growth, n = model.growth_name, model.growth, batch['valid'].shape[0]
    by_event = form in ('cre', 'cfe')
    flag = batch['event_flag'] if 'event_flag' in batch else torch.zeros_like(batch['valid'])
    interval = batch['valid'].clone()
    interval[:, 0] = 0
    out = dict(growth=form, intervals=int(interval.sum()), flagged_share=float((flag * interval).sum() / interval.sum()) if 'event_flag' in batch else None)
    year_position = None
    if by_event and set(EVENT_YEAR_COLUMNS) <= set(rows.columns):       # the recorded years, from the data: the disturbance's, else the treatment's
        years = (pd.to_datetime(rows.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=1) / 365.25
        disturbed, disturbed_at, _, treated, treated_at = event_year_channels(rows, years)
        year_position = np.full((n, MAX_SLOTS), np.nan, np.float32)
        year_position[rows.tree_index.to_numpy(), rows.slot_index.to_numpy()] = np.where(disturbed > 0, disturbed_at, np.where(treated > 0, treated_at, np.nan))
        year_position = torch.tensor(year_position)
    splits, moves, dated, regimes, clocks, cells = [], [], [], [], [], []
    with _decoder_state(model) as captured:
        for piece, b in _pieces(model, batch, 512):
            model.decode(prior_latents(model, b, K), b)
            state = captured['state']
            first = state[:, :, 0]
            if form in ('cfp', 'cfe', 'cfd', 'cfa', 'cfk'):   # the first regime: relaxation per decade, the DIA rate at the initial state and at the target
                rate = lambda cell: F.softplus(growth.cell.readout(cell))[..., 0]
                cells.append(torch.stack([F.softplus(growth.cell.speed(first)).mean(-1), rate(torch.tanh(growth.cell.start(first))), rate(torch.tanh(growth.cell.target(first)))], -1).reshape(-1, 3).cpu())
            if form in ('cra', 'crk', 'csa', 'csk'): clocks.append(torch.exp(growth.rate(first).clamp(-9.0, 0.7)).reshape(-1, 2).cpu())
            if form in ('crp', 'cre', 'crd'): regimes.append(torch.cat([torch.exp(growth.rate(first).clamp(-9.0, 0.7)), torch.exp(growth.excess(first).clamp(-5.0, 6.0))], -1).reshape(-1, 4).cpu())
            if not by_event: continue
            device, n_piece = state.device, b['valid'].shape[0]
            flagged = ((flag[piece] * interval[piece]) > 0).to(device)[None].expand(K, -1, -1)
            split = torch.sigmoid(growth.split(state)[..., 0])
            regime = growth.rate(state)[..., 0] if form == 'cre' else torch.tanh(growth.cell.target(state))   # what each visit's state would set
            in_force = torch.zeros(K, n_piece, dtype=torch.long, device=device)             # the slot whose regime is in force: the last flagged one, else the first
            move = torch.zeros(K, n_piece, MAX_SLOTS, device=device)
            for t in range(1, MAX_SLOTS):
                change = (regime[:, :, t] - regime[torch.arange(K, device=device)[:, None], torch.arange(n_piece, device=device)[None], in_force]).abs()
                move[:, :, t] = change if change.dim() == 2 else change.mean(-1)
                in_force = torch.where(flagged[:, :, t], torch.full_like(in_force, t), in_force)
            splits.append(split[flagged].cpu()); moves.append(move[flagged].cpu())
            if year_position is not None:
                position = year_position[piece].to(device)[None].expand(K, -1, -1)
                has_year = flagged & ~torch.isnan(position)
                dated.append(torch.stack([split[has_year], position[has_year]], 1).cpu())
    if regimes: r = torch.cat(regimes).numpy(); out.update(rate_per_year=dict(dia=quantiles(r[:, 0]), ht=quantiles(r[:, 1])), ceiling_excess=dict(dia_in=quantiles(r[:, 2]), ht_ft=quantiles(r[:, 3])))
    if clocks: c = torch.cat(clocks).numpy(); out.update(rate_per_year=dict(dia=quantiles(c[:, 0]), ht=quantiles(c[:, 1])))
    if cells:
        c = torch.cat(cells).numpy()
        out.update(relaxation_per_decade=quantiles(c[:, 0]), dia_rate_in_per_decade=dict(initial=quantiles(c[:, 1]), target=quantiles(c[:, 2])),
                   abs_log_target_over_initial_rate=quantiles(np.abs(np.log(np.maximum(c[:, 2], 1e-9) / np.maximum(c[:, 1], 1e-9)))))
    if by_event:
        s, m = torch.cat(splits).numpy(), torch.cat(moves).numpy()
        out.update(split_at_events=quantiles(s), regime_move_at_events=quantiles(m), share_moves_above_0p1=float((m > 0.1).mean()) if len(m) else None)
        if dated and len(torch.cat(dated)) > 1: out['split_vs_recorded_year'] = _split_against_year(torch.cat(dated).numpy())
    return out


# ---- D96: the disturbance latent

@torch.no_grad()
def disturbance_readings(model, held, n_trees=20000, K=100, seed=0, batch_size=256):
    """On held trees with their production evidence; every share is a posterior share (K draws from q, self-normalised weights).
    quiet_on_share is the handle bar's quantity: the share of disturbed draws over intervals with no recorded event. by_context: the same,
    the mean severity and the prior's P(disturbed), where the subplot records a treatment code, a disturbance code, or neighbours lost by
    cause. damage: on intervals with a damage record at both ends, where an abrupt agent is newly recorded against where none is; once as
    is and once with the tree's damage records hidden from the encoder (does growth alone find it). prior_weights: the per-tree weights on
    each event feature. moves: the split and how far the regime moved, at disturbed draws. induce: severity 1 against 0 in the last
    recorded interval, on the posterior draws: P(die), P(cut), P(abrupt damage) there and the DIA growth of the next interval."""
    disturbance, growth, form = model.disturbance, model.growth, model.growth_name
    assert disturbance is not None
    batch, _ = _sample(model, held, n_trees, seed)
    n, parts = batch['valid'].shape[0], {name: [] for name in ('interval', 'on', 'severity', 'prior_on', 'on_hidden', 'events', 'new_damage', 'both_ends', 'weights', 'split', 'move', 'induce')}
    chapman_richards = form in ('crd', 'crk', 'csk')
    with _decoder_state(model) as captured:
        for _, b in _pieces(model, batch, batch_size):
            interval, token = Disturbance.intervals(b), model.prior_statics(b)
            out = model.joint(b, K)
            weight, severity, state = torch.softmax(out['log_weight'], 0), out['severity'], captured['state']
            hidden = dict(b, damage=torch.zeros_like(b['damage']), has_damage=torch.zeros_like(b['has_damage']), record_summaries=b['record_summaries'].clone())
            hidden['record_summaries'][:, 1:7] = 0.0                                  # the damage records' per-tree summaries too
            out_hidden = model.joint(hidden, K)
            abrupt = b['damage'][..., ABRUPT_DAMAGE].amax(-1) * b['has_damage']
            both = b['has_damage'][:, 1:] * b['has_damage'][:, :-1]
            from_second = lambda x: torch.cat([torch.zeros_like(abrupt[:, :1]), x], 1)
            # the split and the regime's move at disturbed draws (the DIA log rate, or the mean |target| of a cell)
            split = torch.sigmoid(growth.split(state)[..., 0])
            regime_of = growth.rate(state)[..., :1] if chapman_richards else torch.tanh(growth.cell.target(state))
            used = (lambda x: x.clamp(-9.0, 0.7)) if chapman_richards else (lambda x: x)   # the rate the Chapman-Richards step uses
            regime, move = regime_of[:, :, 0], torch.zeros_like(severity)
            for t in range(1, MAX_SLOTS):
                new = regime + severity[:, :, t, None] * (regime_of[:, :, t] - regime)
                move[:, :, t], regime = (used(new) - used(regime)).abs().mean(-1), new
            disturbed = (severity > 0) & (interval[None] > 0)
            weight_of = weight[..., None].expand_as(severity)[disturbed]
            parts['split'].append(torch.stack([split[disturbed], weight_of], 1).cpu())
            parts['move'].append(torch.stack([move[disturbed], severity[disturbed], weight_of], 1).cpu())
            # induce: severity 1 against 0 in the interval ending at the tree's last visible record, on the same draws (tree effects included)
            last, after, usable = _last_interval(b)
            tree = torch.arange(b['valid'].shape[0], device=state.device)
            induced = torch.zeros_like(severity)
            induced[:, tree, last] = 1.0
            at = lambda x, slot: (weight * x[:, tree, slot]).sum(0)                    # the posterior mean at a slot
            columns = []
            for g in (torch.zeros_like(severity), induced):
                d = model.decode(out['z'], b, severity=g, effects=out.get('effects'))
                columns += [at(d.log_end[..., 1].exp(), last), at(d.log_end[..., 2].exp(), last), at(1 - torch.prod(1 - torch.sigmoid(d.damage[..., ABRUPT_DAMAGE]), -1), last),
                            (weight * (d.dia[:, tree, after] - d.dia[:, tree, last])).sum(0)]
            parts['induce'].append(torch.stack(columns + [(b['event_features'][tree, last].sum(-1) == 0).float(), usable.float()], 1).cpu())
            for name, value in (('interval', interval), ('on', (weight[..., None] * (severity > 0)).sum(0)), ('severity', (weight[..., None] * severity).sum(0)),
                                ('prior_on', 0.5 * torch.erfc(-disturbance.prior_mean(token, b) / math.sqrt(2.0))),
                                ('on_hidden', (torch.softmax(out_hidden['log_weight'], 0)[..., None] * (out_hidden['severity'] > 0)).sum(0)), ('events', b['event_features']),
                                ('new_damage', from_second(((abrupt[:, 1:] > 0) & (abrupt[:, :-1] == 0)).float() * both)), ('both_ends', from_second(both)),
                                ('weights', F.softplus(disturbance.weights(token)))):
                parts[name].append(value.cpu())
    c = {name: torch.cat(values).numpy() for name, values in parts.items()}
    interval, events = c['interval'] > 0, c['events']

    def share(where):
        where = interval & where
        return dict(n=int(where.sum()), on_share=float(c['on'][where].mean()), mean_g=float(c['severity'][where].mean()), prior_on=float(c['prior_on'][where].mean())) if where.any() else dict(n=0)
    quiet = events.sum(-1) == 0
    context = dict(none=quiet, treatment_code=events[..., :N_TREATMENTS].sum(-1) > 0, disturbance_code=events[..., N_TREATMENTS:N_TREATMENTS + N_DISTURBANCES].sum(-1) > 0)
    first_fate, n_fates = N_TREATMENTS + N_DISTURBANCES, len(NEIGHBOUR_FATE_GROUPS)
    for j, group in enumerate(NEIGHBOUR_FATE_GROUPS): context[f'neighbours_lost_{group}'] = (events[..., first_fate + j] + events[..., first_fate + n_fates + j]) > 0
    result = dict(growth=form, trees=int(n), draws=K, background=float(0.5 * math.erfc(-DISTURBANCE_BACKGROUND / math.sqrt(2.0))), handle_bar=HANDLE_BAR,
                  quiet_on_share=share(quiet).get('on_share'), handle_ok=bool(share(quiet).get('on_share', 1.0) <= HANDLE_BAR), all_intervals=share(np.ones_like(quiet)),
                  by_context={name: share(where) for name, where in context.items()})
    both = interval & (c['both_ends'] > 0)
    new, not_new = both & (c['new_damage'] > 0), both & ~(c['new_damage'] > 0)
    mean = lambda values, where: float(values[where].mean()) if where.any() else None
    result['damage'] = dict(intervals_with_records_at_both_ends=int(both.sum()), newly_abrupt=int(new.sum()),
                            on_share=dict(newly_abrupt=mean(c['on'], new), not_new=mean(c['on'], not_new)),
                            on_share_damage_hidden=dict(newly_abrupt=mean(c['on_hidden'], new), not_new=mean(c['on_hidden'], not_new)))
    names = ([f'trt{code}' for code in TREATMENT_CODES] + [f'dst{code}' for code in DISTURBANCE_CODES if code != 60]
             + [f'nb_{group}_{level}' for level in ('below', 'at') for group in NEIGHBOUR_FATE_GROUPS])
    result['prior_weights'] = {name: dict(mean=float(c['weights'][:, j].mean()), q10=float(np.quantile(c['weights'][:, j], 0.1)), q90=float(np.quantile(c['weights'][:, j], 0.9)))
                               for j, name in enumerate(names)}
    split, move = c['split'], c['move']
    by_weight = lambda values, weights: {f'q{p}': weighted_quantile(values, weights, p / 100) for p in (10, 50, 90)}
    result['moves'] = dict(draws_on=int(len(split)), split=by_weight(split[:, 0], split[:, 1]), regime_move=by_weight(move[:, 0], move[:, 2]), severity=by_weight(move[:, 1], move[:, 2]),
                           share_full=float((move[:, 2] * (move[:, 1] >= 1)).sum() / move[:, 2].sum()) if len(move) else None)
    induce = c['induce']

    def induced_rows(where):
        where = (induce[:, 9] > 0) & where
        if not where.any(): return dict(n=0)
        x = induce[where]
        pair = lambda j: [float(x[:, j].mean()), float(x[:, 4 + j].mean())]
        return dict(n=int(where.sum()), p_die=pair(0), p_cut=pair(1), p_abrupt_damage=pair(2), next_dia_growth_in=pair(3),
                    next_growth_ratio_median=float(np.median(x[:, 7] / np.maximum(x[:, 3], 1e-6))))
    result['induce'] = dict(note='each pair: g = 0, then g = 1 in the last recorded interval', all=induced_rows(np.ones(len(induce), bool)),
                            no_recorded_event=induced_rows(induce[:, 8] > 0), recorded_event=induced_rows(induce[:, 8] == 0))
    return result


# ---- D97: one ceiling per tree

@torch.no_grad()
def ceiling_readings(model, held, n_trees=20000, K=100, seed=0, batch_size=256, top=12):
    """prior: the ceiling the non-tree inputs give (quantiles over trees of exp(mean), and of the spread in log). tree_effect: its
    posterior sd (prior: 1) and the sd across trees of its posterior mean (0: the ceiling is the prior's), per dimension.
    posterior_ceiling: quantiles over trees. at_ceiling_share: valid slots whose diameter is within 0.1 % of the ceiling or above.
    anchor (am. 5): the ceiling's mean over the species' reference size, against its bounds. by_species: for the most frequent species,
    the prior and posterior median ceilings against the 99th percentile of that species' recorded sizes among the sampled trees."""
    growth = model.growth
    assert growth.n_effects == 2
    batch, rows = _sample(model, held, n_trees, seed)
    n, parts = batch['valid'].shape[0], {name: [] for name in ('mean', 'spread', 'effect', 'effect_sd', 'log_ceiling', 'at_ceiling', 'slots', 'reference')}
    for _, b in _pieces(model, batch, batch_size):
        out = model.joint(b, K)
        weight, effects, token = torch.softmax(out['log_weight'], 0)[..., None], out['effects'], model.prior_statics(b)
        mean, spread = growth.prior(token, b)
        posterior_mean, ceilings = (weight * effects).sum(0), growth.ceilings(token, b, effects)
        at_ceiling = (weight * ((out['dia'] >= ceilings[..., :1] * (1 - 1e-3)).float() * b['valid'][None])).sum(0).sum(1)
        for name, value in (('mean', mean), ('spread', spread), ('effect', posterior_mean), ('effect_sd', (weight * (effects - posterior_mean[None]) ** 2).sum(0).sqrt()),
                            ('log_ceiling', (weight * torch.log(ceilings)).sum(0)), ('at_ceiling', at_ceiling), ('slots', b['valid'].sum(1)), ('reference', b['log_reference_size'])):
            parts[name].append(value.cpu())
    c = {name: torch.cat(values).numpy() for name, values in parts.items()}
    dims = ('dia_in', 'ht_ft')
    per_dim = lambda f: {d: f(j) for j, d in enumerate(dims)}
    adjustment = np.exp(c['mean'] - c['reference'])
    result = dict(growth=model.growth_name, trees=int(n), draws=K,
                  prior=dict(ceiling=per_dim(lambda j: quantiles(np.exp(c['mean'][:, j]))), spread_log=per_dim(lambda j: quantiles(c['spread'][:, j]))),
                  tree_effect=_effect_summary(c['effect'], c['effect_sd'], dims), posterior_ceiling=per_dim(lambda j: quantiles(np.exp(c['log_ceiling'][:, j]))),
                  at_ceiling_share=float(c['at_ceiling'].sum() / c['slots'].sum()),
                  anchor=dict(bounds=dict(adjustment=[CEILING_LOW, CEILING_HIGH], spread=CEILING_SPREAD), reference=per_dim(lambda j: quantiles(np.exp(c['reference'][:, j]))),
                              adjustment=per_dim(lambda j: dict(**quantiles(adjustment[:, j]), at_lower_bound=float((adjustment[:, j] <= CEILING_LOW * 1.02).mean()),
                                                                at_upper_bound=float((adjustment[:, j] >= CEILING_HIGH / 1.02).mean()))),
                              spread_at_bound=per_dim(lambda j: float((c['spread'][:, j] >= CEILING_SPREAD - 0.01).mean()))))
    species = rows.drop_duplicates('tree_index').sort_values('tree_index').spcd.to_numpy()
    recorded = rows[rows.slot_kind == 'real'].groupby('spcd').agg(dia=('dia', lambda x: x.quantile(0.99)), ht=('ht', lambda x: x.quantile(0.99)))
    result['by_species'] = []
    for code, count in pd.Series(species).value_counts().head(top).items():
        of = species == code
        pair = lambda f: [f(j) for j in (0, 1)]
        result['by_species'].append(dict(spcd=int(code), trees=int(count), reference=pair(lambda j: float(np.exp(c['reference'][of, j][0]))),
                                         prior_ceiling=pair(lambda j: float(np.median(np.exp(c['mean'][of, j])))), posterior_ceiling=pair(lambda j: float(np.median(np.exp(c['log_ceiling'][of, j])))),
                                         spread_log=pair(lambda j: float(np.median(c['spread'][of, j]))), recorded_p99=[float(recorded.dia.get(code, np.nan)), float(recorded.ht.get(code, np.nan))]))
    return result


# ---- D98: a prior over trees

EVENTS_TRIED = {'cutting on the whole subplot (treatment 10)': (0, 1.0), 'fire on the whole subplot (disturbance 30)': (N_TREATMENTS + 2, 1.0),
                'weather on the whole subplot (disturbance 50)': (N_TREATMENTS + 4, 1.0), 'half of the neighbours at the tally level cut': (NEIGHBOURS_CUT_AT_LEVEL, 0.5)}


@torch.no_grad()
def tree_rate_readings(model, held, n_trees=20000, K=100, seed=0, batch_size=256):
    """D103 (trm): what the form learned. scales: over trees, the level's spread (log rate), the reading's noise (in) and departure (a
    share of the inches grown), and the reading's degrees of freedom. tree_effects: the posterior sd (prior 1) and the sd across trees of
    the posterior mean of the level and of the height offset (free_gain, tra: the gain on z's departure before the first reading; 0 is
    off); level_by_intervals: the same for the level by the tree's number of measured
    intervals (how much the readings pin a tree down). share: over the intervals that follow a measured one, the share of the departure
    before that is kept."""
    growth = model.growth
    assert growth.n_effects == 2
    batch, _ = _sample(model, held, n_trees, seed)
    parts = {name: [] for name in ('scales', 'effect', 'effect_sd', 'intervals', 'share')}
    for _, b in _pieces(model, batch, batch_size):
        token = model.prior_statics(b)
        p = growth.population(token, b)
        out = model.joint(b, K)
        weight, effects = torch.softmax(out['log_weight'], 0)[..., None], out['effects']
        mean = (weight * effects).sum(0)
        details, n = {}, b['valid'].shape[0]
        if not growth.history:                # the share, on a pass of the path that needs no draw (trh has no share)
            seen = dict(b, subplot_level=model.decoder_subplot(b)) if growth.reads_subplot and model.subplot_level else b
            growth.paths(torch.zeros(1, n, 1, 1, device=token.device), torch.zeros(1, n, MAX_SLOTS, 2, device=token.device), seen, token, None, torch.zeros(1, n, 2, device=token.device), details)
        share, measured_before = (torch.stack(details['share'], 2)[0], torch.stack(details['measured_before'], 1)) if details else (torch.zeros(n, 0), torch.zeros(n, 0, dtype=torch.bool))
        visible = b['has_dia'] * b['valid'] > 0
        parts['scales'].append(torch.stack([p['spread'], p['noise'], p['departure']], 1).cpu()); parts['share'].append(share[measured_before].cpu())
        parts['effect'].append(mean.cpu()); parts['effect_sd'].append(torch.sqrt((weight * (effects - mean) ** 2).sum(0)).cpu())
        parts['intervals'].append((visible[:, 1:] & visible[:, :-1]).sum(1).cpu())
    scales, effect, effect_sd, intervals, share = (torch.cat(parts[name]).numpy() for name in ('scales', 'effect', 'effect_sd', 'intervals', 'share'))
    by_intervals = {label: dict(n=int(mask.sum()), posterior_sd_mean=float(effect_sd[mask, 0].mean()), sd_of_posterior_means=float(effect[mask, 0].std()))
                    for label, mask in (('0', intervals == 0), ('1', intervals == 1), ('2', intervals == 2), ('3+', intervals >= 3)) if mask.sum() > 1}
    return dict(n_trees=int(len(scales)), scales=dict(spread=quantiles(scales[:, 0]), noise_inches=quantiles(scales[:, 1]), departure=quantiles(scales[:, 2]),
                                                     degrees_of_freedom=float(2 + F.softplus(growth.freedom)), **(dict(free_gain=float(growth.free)) if growth.free_departure else {})),
                tree_effects=_effect_summary(effect, effect_sd, ('level', 'height')), level_by_intervals=by_intervals, share=dict(n=int(len(share)), **(quantiles(share) or {})))


@torch.no_grad()
def tree_prior_readings(model, held, n_trees=20000, K=100, seed=0, batch_size=256):
    """population: what the conditions give (the rate and slowdown, or the cell's rates at its start and target and its relaxation; the
    fade; the height curve). caps: the share of trees whose tree-effect spread, response-strength spread or height-offset spread is within
    1 % of its cap. tree_effects: the posterior sd (prior 1) and the sd across trees of the posterior mean of each. response: for four
    recorded events set alone at the second slot, by the crown class before that visit: the step and the factor (hir), or the change of
    the population rate at the target (hic). induce: the DIA growth of the interval after the last recorded visit with half of the
    neighbours at the tally level cut there against no event there, on the posterior draws."""
    growth = model.growth
    assert growth.n_effects == 3
    batch, _ = _sample(model, held, n_trees, seed)
    n, cell = batch['valid'].shape[0], growth.is_cell
    rate = (lambda state: F.softplus(growth.readout(state))[..., 0]) if cell else None
    parts = {name: [] for name in ('population', 'effect', 'effect_sd', 'crown_class', 'response', 'induce')}
    for _, b in _pieces(model, batch, batch_size):
        token = model.prior_statics(b)
        p = growth.population(token, b)
        out = model.joint(b, K)
        weight, effects = torch.softmax(out['log_weight'], 0)[..., None], out['effects']
        posterior_mean = (weight * effects).sum(0)
        columns = [p['effect_spread'], p['fade'], p['response_spread'], p['height_spread'], p['height_intercept'], p['height_slope']]
        columns += [rate(p['start']), rate(p['target']), p['speed'].mean(-1)] if cell else [p['rate'], p['slowdown']]
        responses = []
        for feature, value in EVENTS_TRIED.values():          # the event alone, at the second slot
            events = torch.zeros_like(b['event_features'])
            events[:, 1, feature] = value
            q = growth.population(token, dict(b, event_features=events))
            shifted = (lambda: rate((q['target'] + q['shift'][:, 1]).clamp(-1, 1))) if cell else None
            responses += [shifted() - rate(q['target']), shifted() / rate(q['target']).clamp(min=1e-6)] if cell else [q['step'][:, 1], q['factor_less_1'][:, 1] + 1]
        last, after, usable = _last_interval(b)
        tree = torch.arange(b['valid'].shape[0], device=token.device)
        no_event = b['event_features'].clone()
        no_event[tree, last] = 0.0
        neighbours_cut = no_event.clone()
        neighbours_cut[tree, last, NEIGHBOURS_CUT_AT_LEVEL] = 0.5

        def growth_after(events):
            dia = model.decode(out['z'], dict(b, event_features=events), effects=effects).dia
            return (weight[..., 0] * (dia[:, tree, after] - dia[:, tree, last])).sum(0)
        for name, value in (('population', torch.stack(columns, 1)), ('effect', posterior_mean), ('effect_sd', (weight * (effects - posterior_mean[None]) ** 2).sum(0).sqrt()),
                            ('crown_class', p['crown_class_before'][:, 1]), ('response', torch.stack(responses, 1)),
                            ('induce', torch.stack([growth_after(no_event), growth_after(neighbours_cut), usable.float(), p['crown_class_before'][tree, last].float()], 1))):
            parts[name].append(value.cpu())
    c = {name: torch.cat(values).numpy() for name, values in parts.items()}
    population, at_cap = c['population'], lambda j, cap: float((c['population'][:, j] >= 0.99 * cap).mean())
    result = dict(growth=model.growth_name, trees=int(n), draws=K,
                  caps=dict(tree_effect_spread=at_cap(0, TREE_RATE_SPREAD), response_spread=at_cap(2, RESPONSE_SPREAD), height_offset_spread=at_cap(3, HEIGHT_SPREAD)),
                  population=dict(tree_effect_spread_share=quantiles(population[:, 0]), fade_per_year=quantiles(population[:, 1]), response_spread=quantiles(population[:, 2]),
                                  height_offset_spread=quantiles(population[:, 3]), height_ft_at_7in=quantiles(np.exp(population[:, 4] + population[:, 5] * np.log(7.0))),
                                  height_slope=quantiles(population[:, 5])))
    if cell: result['population'].update(rate_at_start=quantiles(population[:, 6]), rate_at_target=quantiles(population[:, 7]),
                                         target_over_start=quantiles(population[:, 7] / np.maximum(population[:, 6], 1e-6)), relaxation_per_year=quantiles(population[:, 8]))
    else: result['population'].update(rate_in_per_year=quantiles(population[:, 6]), slowdown_per_year=quantiles(population[:, 7]), change_over_5p7_years=quantiles(np.exp(-5.7 * population[:, 7]) - 1))
    result['tree_effects'] = _effect_summary(c['effect'], c['effect_sd'], ('rate', 'response_strength', 'height_offset'))
    by_class = lambda classes, row: {f'crown class {k}': row(classes == k) for k in (2, 3, 4, 5) if (classes == k).sum() >= 20}
    result['response'] = {name: by_class(c['crown_class'], lambda of, e=e: dict(n=int(of.sum()), step_in_per_year=float(c['response'][of, 2 * e].mean()), factor=float(c['response'][of, 2 * e + 1].mean())))
                          for e, name in enumerate(EVENTS_TRIED)}
    induce = c['induce']
    usable = induce[:, 2] > 0
    result['induce'] = {f'crown class {k}': dict(n=int(of.sum()), next_growth_no_event=float(induce[of, 0].mean()), next_growth_neighbours_cut=float(induce[of, 1].mean()))
                        for k in (2, 3, 4, 5) for of in [usable & (induce[:, 3] == k)] if of.sum() >= 20}
    return result
