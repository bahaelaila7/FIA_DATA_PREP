"""The growth forms: how the decoder's per-visit state becomes a diameter and a height path.

Every form is a module with one method,

    paths(state, head, batch, token, severity, effects) -> (dia, ht), each [K, trees, slots]

state [K, trees, slots, width] is the decoder's state per visit, head its output layer (channels 0 and 1 are the form's own), token the
prior's per-tree statics, severity [K, trees, slots] the disturbance latent of each interval (forms with one), effects [K, trees, .] the
tree effects (forms with them). A path never decreases. make_growth(name, ...) builds a form by its command-line name:

    flex                    free increments per visit
    cr / crx                Chapman-Richards toward a ceiling above the current size (D92); crx: one regime per tree, a change per interval
    cfc / cfcx              a closed-form cell between the state and the increments (D92); x: a split per interval
    cft / cftx              a cell true to time: the size integrates a positive rate (D92 am. 8); x: a split per interval
    crp cre crd / cfp cfe cfd   one regime kept for life (p), renewed at a recorded event (e) or moved by a disturbance (d) (D95, D96)
    cra crk / csa csk / cfa cfk  one ceiling per tree (D97): Chapman-Richards, a species curve, a cell; k: with the disturbance latent
    hir / hic               a prior over trees (D98): a population rate (hir) or cell (hic), capped tree effects, responses to events
    trm / tra / trb         a tree's rate through the measurements (D103): every interval starts at the last visible reading;
                            tra (am. 1): before the first reading the path runs backward from it, and the population reads the subplot
                            level; trb (am. 2): tra without the free departure before the first reading; trh (am. 3): the tree's
                            measured history and height as plain inputs of the rate (no share), and before the first reading a step
                            corrected by a network that reads the hidden slot (taught by D93's predictive term: needs --pred 1)

A form with own_reading = True returns a third path, the scale (in) of a diameter reading around the path, and scores readings itself
(reading_log_density) in place of the model's Gaussian error on log DIA."""
import math
import torch, torch.nn as nn, torch.nn.functional as F
import nimiwae_flow as flow
from .constants import (MAX_SLOTS, LATENT_DIM, CELL_STATE, SPLINE_BINS, TREE_PRIOR_STATE, DAMAGE_GROUPS, N_EVENT_FEATURES, INTERVAL_CHANNEL, YEAR_CHANNEL,
                        CANOPY_CHANNEL, HAS_CANOPY_CHANNEL, DISTURBANCE_BACKGROUND, CEILING_LOW, CEILING_HIGH, CEILING_SPREAD, TREE_RATE_SPREAD,
                        SLOWDOWN_MAX, FADE_MAX, RESPONSE_SPREAD, HEIGHT_SPREAD, RESPONSE_STEP_MAX, RESPONSE_LOG_FACTOR_MAX, RELAXATION_MAX,
                        HEIGHT_INTERCEPT_RANGE, HEIGHT_SLOPE_MAX, RATE_FLOOR, LEVEL_SPREAD, READING_NOISE, READING_DEPARTURE, MEASURED_DEPARTURE_MAX, MIN_DIAMETER, BACK_STEPS, READING_TOLERANCE, N_HISTORY)


# ---- pieces the forms share

def decades(batch):
    """[trees, slots] decades since the previous slot; 0 on padding, so a path holds there"""
    return batch['covariates'][..., INTERVAL_CHANNEL].clamp(min=0.0) * batch['valid']


def years(batch):
    return (batch['covariates'][..., INTERVAL_CHANNEL] * 10.0).clamp(min=0.0) * batch['valid']


def chapman_richards_step(size, ceiling, rate, shape, duration):
    """With u = (size / ceiling)^(1 / shape): u' = 1 - (1 - u) exp(-rate x duration), size' = ceiling u'^shape. Never decreases, never passes
    the ceiling, and two steps in a row equal one step over their summed duration; duration 0 returns the size."""
    u = (size / ceiling).clamp(1e-6, 1 - 1e-6) ** (1.0 / shape)
    # 1 - (1 - u) e^(-k t) written as u + (1 - u)(1 - e^(-k t)): no cancellation at small u or k t; the max keeps the path non-decreasing exactly
    return torch.maximum(ceiling * (u + (1 - u) * (-torch.expm1(-rate * duration))) ** shape, size)


def species_curve_step(size, ceiling, rate, curve, duration):
    """D97: as chapman_richards_step along a species curve S (a monotone rational-quadratic spline of [0, 1] onto itself; curve = its raw
    widths, heights and interior slopes): the clock v = S^-1(size / ceiling) advances as u above, size' = ceiling S(v')."""
    widths, heights, slopes = curve
    u = (size / ceiling).clamp(1e-6, 1 - 1e-6)
    v = (flow.rq_spline(2 * u - 1, widths, heights, slopes, inverse=True, B=1.0)[0] + 1) / 2
    v = (v + (1 - v) * (-torch.expm1(-rate * duration))).clamp(1e-6, 1 - 1e-6)
    return torch.maximum(ceiling * (flow.rq_spline(2 * v - 1, widths, heights, slopes, B=1.0)[0] + 1) / 2, size)


def simpson(rate, duration):
    """the integral of rate(x) over [0, duration]"""
    return duration * (rate(torch.zeros_like(duration)) + 4 * rate(duration / 2) + rate(duration)) / 6


def relax(cell, target, speed, duration, rate):
    """a cell state relaxing toward its target over a duration -> (the growth it gives, the state after)"""
    middle = target + (cell - target) * torch.exp(-speed * duration / 2)
    after = target + (cell - target) * torch.exp(-speed * duration)
    return duration * (rate(cell) + 4 * rate(middle) + rate(after)) / 6, after


def _linear(inputs, outputs, weight_scale=None, bias=None):
    layer = nn.Linear(inputs, outputs)
    with torch.no_grad():
        if weight_scale == 0: layer.weight.zero_()
        elif weight_scale is not None: layer.weight.mul_(weight_scale)
        if bias is not None: layer.bias.copy_(torch.as_tensor(bias, dtype=layer.bias.dtype).expand_as(layer.bias))
    return layer


def _embedding(rows, columns, value):
    table = nn.Embedding(rows, columns)
    with torch.no_grad(): table.weight.fill_(value)
    return table


def _split_layer(width):
    """where in an interval a change falls (logit); starts in the middle"""
    return _linear(width, 1, weight_scale=0.1, bias=0.0)


def _canopy(batch):
    """the stand's mean canopy cover over the lineage's visits that record it, and whether any does: [trees, 2]"""
    cover = torch.nan_to_num(batch['covariates'][..., CANOPY_CHANNEL])
    recorded = batch['covariates'][..., HAS_CANOPY_CHANNEL] * batch['valid']
    visits = recorded.sum(1)
    return torch.stack([(cover * recorded).sum(1) / visits.clamp(min=1.0), (visits > 0).float()], -1)


def _stack_sizes(sizes):
    sizes = torch.stack(sizes, 2)
    return sizes[..., 0], sizes[..., 1]


class Growth(nn.Module):
    n_effects = 0             # tree effects that are latents (D97: 2, D98: 3, D103: 2)
    own_reading = False       # D103: the form scores diameter readings itself
    reads_subplot = False     # D103 am. 1: paths reads batch['subplot_level'], the decoder's reading of the other trees' records at each slot

    def __init__(self):
        super().__init__()
        self.disturbance = None    # the Disturbance module of forms with the tree-level disturbance latent (D96)


class Disturbance(nn.Module):
    """D96: the severity of each interval, g = clip(a, 0, 1) with a ~ N(background + weights . recorded events, 1). A disturbed tree is
    more likely to die or be cut in the interval and to show damage or a broken top at its end."""

    def __init__(self, width):
        super().__init__()
        self.weights = _linear(width, N_EVENT_FEATURES, weight_scale=0.0, bias=0.0)             # per tree, from the prior's statics; softplus: an event can only raise it
        self.effects = nn.Parameter(torch.zeros(2 + len(DAMAGE_GROUPS) + 1))                    # softplus: added to the logits of die, cut | each damage group | broken top
        self.posterior = nn.Sequential(nn.Linear(width + LATENT_DIM + N_EVENT_FEATURES, width), nn.GELU(), nn.Linear(width, 2))
        with torch.no_grad():                                                                   # the posterior starts at the background prior
            self.posterior[-1].weight.zero_()
            self.posterior[-1].bias.copy_(torch.tensor([DISTURBANCE_BACKGROUND, 0.0]))

    def prior_mean(self, token, batch):
        return DISTURBANCE_BACKGROUND + (F.softplus(self.weights(token))[:, None] * batch['event_features']).sum(-1)

    @staticmethod
    def intervals(batch):
        """[trees, slots] the intervals that carry the latent: every valid slot but the first"""
        mask = batch['valid'].clone()
        mask[:, 0] = 0.0
        return mask


# ---- D92

class Increments(Growth):
    def paths(self, state, head, batch, token, severity, effects):
        step = F.softplus(head[..., :2]) * batch['valid'][..., None]
        return torch.cumsum(step[..., 0], -1), torch.cumsum(step[..., 1], -1)


class ChapmanRichards(Growth):
    """a step per visit toward a ceiling above the current size; head channels 0-1: the initial size, then the ceiling's excess"""

    def __init__(self, width, n_species):
        super().__init__()
        self.rate = _linear(width, 2, weight_scale=0.1, bias=-3.0)       # per year (DIA, HT): starts near 0.05
        self.shape = _embedding(n_species + 1, 2, 0.5)                    # log shape per species: starts at 1.65

    def paths(self, state, head, batch, token, severity, effects):
        duration, rate = years(batch), F.softplus(self.rate(state))
        shape = torch.exp(self.shape(batch['species']).clamp(-1.0, 1.5))
        paths = []
        for j in (0, 1):                      # DIA, then HT
            room = F.softplus(head[..., j])
            sizes = [room[:, :, 0]]
            for t in range(1, MAX_SLOTS):
                sizes.append(chapman_richards_step(sizes[-1], sizes[-1] + room[:, :, t] + 1e-3, rate[:, :, t, j], shape[None, :, j], duration[None, :, t]))
            paths.append(torch.stack(sizes, -1))
        return paths


class ChapmanRichardsChange(Growth):
    """D92 am. 3 (crx): one regime for the tree's life and one change point per interval: the regime so far up to the split, then the
    changed regime"""

    def __init__(self, width, n_species):
        super().__init__()
        self.rate = _linear(width, 2, weight_scale=0.1, bias=-3.0)                     # log rate per year, from the first slot's state
        self.excess = _linear(width, 2, weight_scale=0.1, bias=[1.6, 3.0])             # log of the ceiling's excess over the initial size: 5 in / 20 ft
        self.shape = _embedding(n_species + 1, 2, 0.5)
        self.split = _split_layer(width)
        self.change = _linear(width, 4, weight_scale=0.0, bias=0.0)                    # per interval: change of (log rate, log excess); starts with none

    def paths(self, state, head, batch, token, severity, effects):
        duration = years(batch)[None, :, :, None]
        log_rate, log_excess = self.rate(state[:, :, 0]), self.excess(state[:, :, 0])
        shape = torch.exp(self.shape(batch['species']).clamp(-1.0, 1.5))[None]
        split = torch.sigmoid(self.split(state))
        change = self.change(state) * batch['valid'][None, :, :, None]
        start = size = F.softplus(head[:, :, 0, :2])
        sizes = [start]
        step = lambda size, duration: chapman_richards_step(size, torch.maximum(start + torch.exp(log_excess.clamp(-5.0, 6.0)), size + 1e-3),
                                                            torch.exp(log_rate.clamp(-9.0, 0.7)), shape, duration)
        for t in range(1, MAX_SLOTS):
            at_change = step(size, split[:, :, t] * duration[:, :, t])
            log_rate, log_excess = log_rate + change[:, :, t, :2], log_excess + change[:, :, t, 2:]
            size = step(at_change, (1 - split[:, :, t]) * duration[:, :, t])
            sizes.append(size)
        return _stack_sizes(sizes)


class ClosedFormCell(Growth):
    """D92 (cfc / cfcx): x_t = sigma(-f dt) g + (1 - sigma(-f dt)) h from the state so far and the visit's decoder state; the increments are
    read from x_t. split (cfcx, am. 5): the cell runs to the split on the previous visit's state, then on this visit's."""

    def __init__(self, width, split):
        super().__init__()
        self.blend = nn.Linear(CELL_STATE + width, CELL_STATE)
        self.speed, self.fast, self.slow = (nn.Linear(CELL_STATE, CELL_STATE) for _ in range(3))
        self.readout = _linear(CELL_STATE, 2, bias=[-0.5, 1.5])                         # the increments start where flex starts
        self.split = _split_layer(width) if split else None

    def cell(self, cell, state, duration):
        blended = torch.tanh(self.blend(torch.cat([cell, state], -1)))
        gate = torch.sigmoid(-self.speed(blended) * duration[..., None])
        return gate * torch.tanh(self.fast(blended)) + (1 - gate) * torch.tanh(self.slow(blended))

    def paths(self, state, head, batch, token, severity, effects):
        duration = batch['covariates'][..., INTERVAL_CHANNEL].clamp(min=0.0)[None]       # decades, padding not masked: the state is held there below
        cell = torch.zeros(*state.shape[:2], CELL_STATE, device=state.device)
        split = torch.sigmoid(self.split(state)[..., 0]) if self.split is not None else None
        steps = []
        for t in range(MAX_SLOTS):
            if split is None or t == 0:
                new = self.cell(cell, state[:, :, t], duration[:, :, t])
                step = F.softplus(self.readout(new if split is not None else torch.where(batch['valid'][None, :, t, None] > 0, new, cell)))
            else:
                at_split = self.cell(cell, state[:, :, t - 1], split[:, :, t] * duration[:, :, t])
                new = self.cell(at_split, state[:, :, t], (1 - split[:, :, t]) * duration[:, :, t])
                step = split[:, :, t, None] * F.softplus(self.readout(at_split)) + (1 - split[:, :, t, None]) * F.softplus(self.readout(new))
            cell = torch.where(batch['valid'][None, :, t, None] > 0, new, cell)
            steps.append(step)
        steps = torch.stack(steps, 2) * batch['valid'][..., None]
        return torch.cumsum(steps[..., 0], -1), torch.cumsum(steps[..., 1], -1)


class TimeCell(Growth):
    """D92 am. 8 (cft / cftx): x(s) = h + (x_prev - h) exp(-f s) with target h and speed f from the visit's decoder state alone, so a step
    composes exactly in time; the size integrates softplus(W x(s)). split (cftx, am. 10): the previous visit's regime up to the split."""

    def __init__(self, width, split):
        super().__init__()
        self.speed, self.target = nn.Linear(width, CELL_STATE), nn.Linear(width, CELL_STATE)
        self.readout = _linear(CELL_STATE, 2, bias=[0.46, 3.37])                         # per decade: about 0.95 in and 3.4 ft
        self.split = _split_layer(width) if split else None

    def paths(self, state, head, batch, token, severity, effects):
        duration = decades(batch)[None, :, :, None]
        speed, target = F.softplus(self.speed(state)), torch.tanh(self.target(state))
        rate = lambda cell: F.softplus(self.readout(cell))
        split = torch.sigmoid(self.split(state)) if self.split is not None else None
        cell, sizes = target[:, :, 0], [F.softplus(head[:, :, 0, :2])]                    # the first slot: a free initial size, the state at its target
        for t in range(1, MAX_SLOTS):
            if split is None: grown, cell = relax(cell, target[:, :, t], speed[:, :, t], duration[:, :, t], rate)
            else:
                before, cell = relax(cell, target[:, :, t - 1], speed[:, :, t - 1], split[:, :, t] * duration[:, :, t], rate)
                after, cell = relax(cell, target[:, :, t], speed[:, :, t], (1 - split[:, :, t]) * duration[:, :, t], rate)
                grown = before + after
            sizes.append(sizes[-1] + grown)
        return _stack_sizes(sizes)


# ---- D95 - D97: regimes

class _CellRegime(nn.Module):
    """the parameters of a cell with regimes: starting state, speed and target per visit, the growth rate read from the state"""

    def __init__(self, width):
        super().__init__()
        self.start, self.speed, self.target = (nn.Linear(width, CELL_STATE) for _ in range(3))
        self.readout = _linear(CELL_STATE, 2, bias=[0.46, 3.37])

    def forward(self, state):
        """-> starting state, speed and target of every visit, the rate function"""
        return torch.tanh(self.start(state[:, :, 0])), F.softplus(self.speed(state)), torch.tanh(self.target(state)), lambda cell: F.softplus(self.readout(cell))


def _split_durations(duration, changed, split, t, K):
    """the parts of interval t before and after its change point; an interval without a change is all 'before'"""
    whole = duration[:, :, t]
    if changed is None: return whole, whole - whole
    before = torch.where(changed[:, :, t], split[:, :, t] * whole, whole.expand(K, -1, -1))
    return before, whole - before


class Regime(Growth):
    """D95 / D96: a regime is kept for life (when='never'), replaced by the visit's own at an interval with a recorded event
    (when='event'), or moved toward the visit's own by the severity of a disturbance (when='disturbed')."""

    def __init__(self, width, n_species, family, when):
        super().__init__()
        self.family, self.when = family, when
        if family == 'cr':
            self.rate = _linear(width, 2, weight_scale=0.1, bias=-3.0)                 # a regime: log rate per year and log excess of the ceiling
            self.excess = _linear(width, 2, weight_scale=0.1, bias=[1.6, 3.0])
            self.shape = _embedding(n_species + 1, 2, 0.5)
        else: self.cell = _CellRegime(width)
        if when != 'never': self.split = _split_layer(width)
        if when == 'disturbed': self.disturbance = Disturbance(width)

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        assert self.when != 'event' or 'event_flag' in batch, 'the growth forms cre / cfe need the event flag: build with the frame rule evt'
        duration = decades(batch)[None, :, :, None] * (10.0 if self.family == 'cr' else 1.0)      # years (Chapman-Richards) or decades (cell)
        changed, share = None, None                     # which intervals change the regime; how far a disturbed regime moves
        if self.when == 'event': changed = batch['event_flag'][None, :, :, None] > 0
        if self.when == 'disturbed': changed, share = severity[..., None] > 0, severity[..., None]
        split = torch.sigmoid(self.split(state)) if changed is not None else None
        size = F.softplus(head[:, :, 0, :2])
        sizes = [size]
        if self.family == 'cr':
            all_rates, all_excess = self.rate(state), self.excess(state)
            log_rate, log_excess, origin = all_rates[:, :, 0], all_excess[:, :, 0], size          # origin: the size where the regime began
            shape = torch.exp(self.shape(batch['species']).clamp(-1.0, 1.5))[None]
            ceiling = lambda size: torch.maximum(origin + torch.exp(log_excess.clamp(-5.0, 6.0)), size + 1e-3)
            step = lambda size, duration: chapman_richards_step(size, ceiling(size), torch.exp(log_rate.clamp(-9.0, 0.7)), shape, duration)
        else: cell, all_speed, all_target, rate = self.cell(state); speed, target = all_speed[:, :, 0], all_target[:, :, 0]
        for t in range(1, MAX_SLOTS):
            before, after = _split_durations(duration, changed, split, t, K)
            here = changed[:, :, t] if changed is not None else torch.zeros(1, n, 1, dtype=torch.bool, device=state.device)
            if self.family == 'cr':
                at_change = step(size, before)
                if share is not None:        # toward this visit's regime by the share: the log rate, and the log excess of the ceiling over the size at the change
                    excess_now = torch.log(ceiling(at_change) - at_change)
                    log_rate = torch.where(here, log_rate + share[:, :, t] * (all_rates[:, :, t] - log_rate), log_rate)
                    log_excess = torch.where(here, excess_now + share[:, :, t] * (all_excess[:, :, t].clamp(-5.0, 6.0) - excess_now), log_excess)
                else: log_rate, log_excess = torch.where(here, all_rates[:, :, t], log_rate), torch.where(here, all_excess[:, :, t], log_excess)
                origin = torch.where(here, at_change, origin)
                size = step(at_change, after)
            else:
                grown_before, cell = relax(cell, target, speed, before, rate)
                if share is not None:        # the speed and the target move by the share; the state carries on
                    speed = torch.where(here, speed + share[:, :, t] * (all_speed[:, :, t] - speed), speed)
                    target = torch.where(here, target + share[:, :, t] * (all_target[:, :, t] - target), target)
                else: speed, target = torch.where(here, all_speed[:, :, t], speed), torch.where(here, all_target[:, :, t], target)
                grown_after, cell = relax(cell, target, speed, after, rate)
                size = size + grown_before + grown_after
            sizes.append(size)
        return _stack_sizes(sizes)


class Ceiling(Growth):
    """D97: one ceiling per tree for life, log A = mean + spread x effect per dimension, the mean within [CEILING_LOW, CEILING_HIGH] of the
    species' reference size and both from what is not the tree's own (the prior's statics, the stand's canopy). Every interval is a step
    toward it; a disturbance (forms with the latent) moves the rate side only."""
    n_effects = 2

    def __init__(self, width, n_species, family, disturbed):
        super().__init__()
        self.family = family
        if family != 'cf': self.rate = _linear(width, 2, weight_scale=0.1, bias=-4.6)   # the clock's log rate per year: 0.01, about 0.16 in / yr for a 5 in tree under a 30 in ceiling
        if family == 'cr': self.shape = _embedding(n_species + 1, 2, 0.5)
        if family == 'cs':                                                              # the species curve: a common spline plus a species offset, both the identity at the start
            self.curve = nn.Parameter(torch.zeros(2, 3 * SPLINE_BINS - 1))
            self.curve_offset = _embedding(n_species + 1, 2 * (3 * SPLINE_BINS - 1), 0.0)
        if family == 'cf': self.cell = _CellRegime(width)
        self.mean = _linear(width + 2, 2, weight_scale=0.1, bias=math.log(-math.log(CEILING_LOW) / math.log(CEILING_HIGH)))   # starts at the reference size
        self.spread = _linear(width + 2, 2, weight_scale=0.0, bias=0.0)                # starts at half its cap
        self.effect_posterior = _linear(width, 4, weight_scale=0.0, bias=0.0)          # q(effects | the encoder's tree state): starts at the prior
        if disturbed:
            self.split = _split_layer(width)
            self.disturbance = Disturbance(width)

    def prior(self, token, batch):
        """mean and spread [trees, 2] of the log ceiling (DIA, HT)"""
        conditions = torch.cat([token, _canopy(batch)], -1)
        low, high = math.log(CEILING_LOW), math.log(CEILING_HIGH)
        return batch['log_reference_size'] + low + (high - low) * torch.sigmoid(self.mean(conditions)), CEILING_SPREAD * torch.sigmoid(self.spread(conditions))

    def ceilings(self, token, batch, effects):
        mean, spread = self.prior(token, batch)
        return torch.exp(mean[None] + spread[None] * effects)

    def species_curve(self, batch, K):
        raw = (self.curve[None] + self.curve_offset(batch['species']).view(-1, 2, 3 * SPLINE_BINS - 1))[None].expand(K, -1, -1, -1)
        return raw[..., :SPLINE_BINS], raw[..., SPLINE_BINS:2 * SPLINE_BINS], flow.D_ID + raw[..., 2 * SPLINE_BINS:]

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        ceiling = self.ceilings(token, batch, effects)
        above = lambda size: torch.maximum(ceiling, size + 1e-3)              # a tree at or above its ceiling steps toward its size + 0.001
        duration = decades(batch)[None, :, :, None] * (1.0 if self.family == 'cf' else 10.0)
        changed = severity[..., None] > 0 if self.disturbance is not None else None
        split = torch.sigmoid(self.split(state)) if changed is not None else None
        size = F.softplus(head[:, :, 0, :2])
        sizes = [size]
        if self.family == 'cf':
            cell, all_speed, all_target, rate = self.cell(state); speed, target = all_speed[:, :, 0], all_target[:, :, 0]
            saturate = lambda size, grown: size + (above(size) - size) * (-torch.expm1(-grown / above(size)))   # the growth scaled by the room left
        else:
            all_rates = self.rate(state); log_rate = all_rates[:, :, 0]
            if self.family == 'cr':
                shape = torch.exp(self.shape(batch['species']).clamp(-1.0, 1.5))[None]
                step = lambda size, duration: chapman_richards_step(size, above(size), torch.exp(log_rate.clamp(-9.0, 0.7)), shape, duration)
            else:
                curve = self.species_curve(batch, K)
                step = lambda size, duration: species_curve_step(size, above(size), torch.exp(log_rate.clamp(-9.0, 0.7)), curve, duration)
        for t in range(1, MAX_SLOTS):
            before, after = _split_durations(duration, changed, split, t, K)
            if self.family == 'cf':
                grown, cell = relax(cell, target, speed, before, rate)
                at_change = saturate(size, grown)
                if changed is not None:
                    here, share = changed[:, :, t], severity[:, :, t, None]
                    speed = torch.where(here, speed + share * (all_speed[:, :, t] - speed), speed)
                    target = torch.where(here, target + share * (all_target[:, :, t] - target), target)
                grown, cell = relax(cell, target, speed, after, rate)
                size = saturate(at_change, grown)
            else:
                at_change = step(size, before)
                if changed is not None: log_rate = torch.where(changed[:, :, t], log_rate + severity[:, :, t, None] * (all_rates[:, :, t] - log_rate), log_rate)
                size = step(at_change, after)
            sizes.append(size)
        return _stack_sizes(sizes)


# ---- D98

class TreePrior(Growth):
    """D98: growth comes from the conditions (the prior's statics, the stand's canopy, the crown class at the first visible record), the
    recorded events and three capped tree effects (rate, response strength, height offset). cell=False (hir): rate = slowdown x (population
    rate x (1 + tree effect), stepped and scaled by the faded responses to the events recorded so far). cell=True (hic): a population cell
    whose target the events shift. Height follows the diameter along the species' curve. Nothing but the crown class reads the tree's records."""
    n_effects = 3

    def __init__(self, width, n_species, cell):
        super().__init__()
        self.conditions = nn.Sequential(nn.Linear(width + 2 + 6, width), nn.GELU())
        self.scales = _linear(width, 5, weight_scale=0.1, bias=[0.0, -0.69, 0.0, 0.22, 0.0])   # raw: tree-effect spread, fade, response spread, height intercept, height spread
        self.height_slope = _embedding(n_species + 1, 1, -0.405)                              # raw; with the intercept: 49 ft for a 7 in tree
        self.response = _linear(width + 6, (TREE_PRIOR_STATE if cell else 2) * N_EVENT_FEATURES, weight_scale=0.0, bias=0.0)   # per event feature, from the conditions and the crown class before the event
        self.effect_posterior = _linear(width, 6, weight_scale=0.0, bias=0.0)                 # q(effects | the encoder's tree state): mean, log variance
        if cell:
            self.cell = _linear(width, 3 * TREE_PRIOR_STATE, weight_scale=0.1, bias=0.0)      # starting state, target, relaxation (raw)
            self.readout = _linear(TREE_PRIOR_STATE, 1, weight_scale=0.1, bias=-1.82)         # the population rate read from the state: 0.15 in / yr
        else: self.rate = _linear(width, 2, weight_scale=0.1, bias=[math.log(0.15), -0.49])   # log population rate (in / yr), slowdown (raw): 3.8 % a year (measured)
        self.is_cell = cell

    def population(self, token, batch):
        """what the population gives a tree, as a dict: crown_class [trees] at the first visible record; crown_class_before [trees, slots]
        the most recent visible one before each visit; the caps-bounded scales effect_spread, fade, response_spread, height_intercept,
        height_slope, height_spread; hir: rate, slowdown and the responses step, factor_less_1 [trees, slots]; hic: start, target, speed
        and the response shift [trees, slots, state]. Responses are 0 where nothing is recorded."""
        n = batch['valid'].shape[0]
        crown_class, visible = batch['crown_class'].long().clamp(0, 5), batch['has_crown_class'] * batch['valid']
        first = crown_class.gather(1, torch.argmax(visible, 1)[:, None])[:, 0] * (visible.sum(1) > 0).long()
        seen, latest, before = torch.zeros(n, dtype=torch.bool, device=crown_class.device), first.clone(), []
        for t in range(MAX_SLOTS):
            before.append(torch.where(seen, latest, first))
            here = visible[:, t] > 0
            latest, seen = torch.where(here, crown_class[:, t], latest), seen | here
        before = torch.stack(before, 1)
        conditions = self.conditions(torch.cat([token, _canopy(batch), F.one_hot(first, 6).float()], -1))
        raw = self.scales(conditions)
        low, high = HEIGHT_INTERCEPT_RANGE
        out = dict(crown_class=first, crown_class_before=before, effect_spread=TREE_RATE_SPREAD * torch.sigmoid(raw[:, 0]), fade=FADE_MAX * torch.sigmoid(raw[:, 1]),
                   response_spread=RESPONSE_SPREAD * torch.sigmoid(raw[:, 2]), height_intercept=low + (high - low) * torch.sigmoid(raw[:, 3]),
                   height_spread=HEIGHT_SPREAD * torch.sigmoid(raw[:, 4]), height_slope=HEIGHT_SLOPE_MAX * torch.sigmoid(self.height_slope(batch['species'])[:, 0]))
        response = self.response(torch.cat([conditions[:, None].expand(-1, MAX_SLOTS, -1), F.one_hot(before, 6).float()], -1))
        events = batch['event_features']
        if self.is_cell:
            cell = self.cell(conditions).view(n, 3, TREE_PRIOR_STATE)
            out.update(start=torch.tanh(cell[:, 0]), target=torch.tanh(cell[:, 1]), speed=RELAXATION_MAX * torch.sigmoid(cell[:, 2]),
                       shift=torch.tanh((response.view(n, MAX_SLOTS, TREE_PRIOR_STATE, N_EVENT_FEATURES) * events[:, :, None]).sum(-1)))
        else:
            rate = self.rate(conditions)
            out.update(rate=torch.exp(rate[:, 0].clamp(-9.0, 1.0)), slowdown=SLOWDOWN_MAX * torch.sigmoid(rate[:, 1]),
                       step=RESPONSE_STEP_MAX * torch.tanh((response[..., :N_EVENT_FEATURES] * events).sum(-1)),
                       factor_less_1=torch.exp(RESPONSE_LOG_FACTOR_MAX * torch.tanh((response[..., N_EVENT_FEATURES:] * events).sum(-1))) - 1)
        return out

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        p = self.population(token, batch)
        rate_effect, strength_effect, height_effect = effects[..., 0], effects[..., 1], effects[..., 2]
        year = batch['covariates'][..., YEAR_CHANNEL] * 20.0
        since_first, duration = year - year[:, :1], decades(batch) * 10.0
        strength, fade = torch.exp(p['response_spread'][None] * strength_effect), p['fade'][None]
        dia = F.softplus(head[:, :, 0, 0])
        dias = [dia]
        if not self.is_cell:
            own_rate, slowdown = (p['rate'][None] * (1 + p['effect_spread'][None] * rate_effect)).clamp(min=0.0), p['slowdown'][None]
            steps, factors = torch.zeros_like(dia), torch.zeros_like(dia)                 # the faded sums of the steps and of the factors - 1
            for t in range(1, MAX_SLOTS):       # the events recorded up to the interval's first visit act in it; the one this visit records acts from here on
                d, start = duration[None, :, t], since_first[None, :, t - 1]
                rate = lambda x: torch.exp(-slowdown * (start + x)) * F.relu(own_rate * F.relu(1 + factors * torch.exp(-fade * x)) + steps * torch.exp(-fade * x))
                dia = dia + simpson(rate, d)
                dias.append(dia)
                steps = steps * torch.exp(-fade * d) + strength * p['step'][None, :, t]
                factors = factors * torch.exp(-fade * d) + strength * p['factor_less_1'][None, :, t]
        else:
            population_rate = lambda cell: F.softplus(self.readout(cell))[..., 0]
            cell, shifts = p['start'][None].expand(K, -1, -1), torch.zeros(K, n, TREE_PRIOR_STATE, device=state.device)
            own = (p['effect_spread'] * population_rate(p['start']))[None] * rate_effect       # the tree effect, capped against the population rate at the first slot
            target, speed = p['target'][None], p['speed'][None]
            for t in range(1, MAX_SLOTS):
                d = duration[None, :, t]
                aim = (target + shifts * torch.exp(-fade * d / 2)[..., None]).clamp(-1.0, 1.0)   # the target with the faded shifts, at the interval's middle
                at = lambda x, cell=cell, aim=aim: aim + (cell - aim) * torch.exp(-speed * x[..., None])
                dia = dia + simpson(lambda x: F.relu(population_rate(at(x)) + own), d)
                dias.append(dia)
                cell, shifts = at(d), shifts * torch.exp(-fade * d)[..., None] + strength[..., None] * p['shift'][None, :, t]
        dia = torch.stack(dias, 2)
        return dia, torch.exp(p['height_intercept'][None, :, None] + p['height_slope'][None, :, None] * torch.log(dia.clamp(min=1e-3)) + (p['height_spread'][None] * height_effect)[..., None])


# ---- D103

def _logit(p):
    return math.log(p / (1 - p))


class TreeRate(Growth):
    """D103 (trm): the interval that ends at a slot starts from the visible diameter of the slot before where there is one, else from the
    path, and grows by years x rate:
        log rate = population + level + share x (the departure before - level)
    population: a network of the conditions (the prior's statics, the stand's canopy), the tree's state at the interval's start (the
    diameter it starts from, the most recent visible crown class and crown ratio before the slot) and the visit (its covariates and
    recorded events); level = spread x the tree's effect (one latent for life, spread from the conditions); the departure before: the log
    of (the measured rate of the previous interval, floored, over its population rate) where both of its readings are visible, and share
    in (0, 1) a network of the conditions, the start and that departure. Nothing reads the decoder's per-visit state but the first size.
    A reading is Student-t around the path in inches, scale^2 = noise^2 + (departure x the inches grown)^2. Height as D98.
    anchored (tra, am. 1): before a tree's first visible reading the path runs backward from that reading: the diameter at a slot is the
    one that the forward step grows into the diameter at the next (the step inverted by fixed-point steps), with the tree's level and a
    departure of the interval's own that z carries (no reading measures it; bounded, 0 at the start of training). The first reading
    answers to the decoder's first size, with FIA's tolerance in its scale (z is free to set that size, so nothing else keeps the
    scale from closing on it), and the population also reads the subplot level. A tree without a visible diameter keeps the path
    forward from the first size. free_departure False (trb, am. 2): without that departure; measured in tra, where no reading checks
    it and it costs nothing, it made trees shrink too fast before their first record.
    history (trh, am. 3): the rate network also reads the tree's measured history (of the two most recent measured intervals before the
    slot: the log inches a year, the yearly change of the log diameter, a flag; the length of the most recent; how many came before) and
    the height most recently visible before the slot; there is no share. Before the first reading the inverted step is corrected:
    diameter before = diameter after x sigmoid(logit(the inverted step's share) + correction), the correction a network of the
    conditions, what is known at the interval's end, the subplot level at the earlier slot, the diameter after, the level and the
    decoder's state at the earlier slot; its last layer starts at 0 (trb). It is taught by the predictive term on practice copies."""
    n_effects = 2
    own_reading = True

    def __init__(self, width, n_species, n_covariates, anchored=False, free_departure=True, history=False):
        super().__init__()
        assert anchored or not history, 'the history form is an anchored one'
        self.anchored = self.reads_subplot = anchored
        self.free_departure, self.history = anchored and free_departure, history
        known = 6 + 2 + n_covariates + N_EVENT_FEATURES + (width if anchored else 0) + (N_HISTORY if history else 0)       # what is known at a slot
        low, high = HEIGHT_INTERCEPT_RANGE
        self.conditions = nn.Sequential(nn.Linear(width + 2, width), nn.GELU())
        # raw: the level's spread (0.45), the reading's noise (0.14 in) and departure (0.2), the height's intercept and spread (as D98)
        self.scales = _linear(width, 5, weight_scale=0.1, bias=[_logit(0.45 / LEVEL_SPREAD), _logit((0.14 - READING_NOISE[0]) / READING_NOISE[1]), _logit(0.2 / READING_DEPARTURE), 0.22, 0.0])
        self.height_slope = _embedding(n_species + 1, 1, -0.405)
        self.population_rate = nn.Sequential(nn.Linear(width + 1 + known, width), nn.GELU(), nn.Linear(width, width), nn.GELU(),
                                             _linear(width, 1, weight_scale=0.1, bias=math.log(0.15)))        # log in / yr
        if history: self.back_step = nn.Sequential(nn.Linear(width + known + width + 2 + width, width), nn.GELU(), _linear(width, 1, weight_scale=0.0, bias=0.0))
        else: self.share = nn.Sequential(nn.Linear(width + 3, width), nn.GELU(), _linear(width, 1, weight_scale=0.0, bias=_logit(0.16)))
        self.effect_posterior = _linear(width, 4, weight_scale=0.0, bias=0.0)               # q(effects | the encoder's tree state): mean, log variance
        self.freedom = nn.Parameter(torch.tensor(0.5413))                                   # softplus: the reading's degrees of freedom above 2 (starts at 3)
        if self.free_departure: self.free = nn.Parameter(torch.tensor(0.0))                 # the gain on z's departure of an interval before the first reading

    def population(self, token, batch):
        """what the population gives a tree: conditions [trees, width]; spread, noise, departure, height_intercept, height_spread,
        height_slope [trees]; and per slot the most recent visible crown class, crown ratio and whether there is one, before the slot"""
        n = batch['valid'].shape[0]
        crown_class, ratio = batch['crown_class'].long().clamp(0, 5), batch['crown_ratio']
        has_class, has_ratio = batch['has_crown_class'] * batch['valid'] > 0, batch['has_crown_ratio'] * batch['valid'] > 0
        latest_class, latest_ratio, seen_ratio = torch.zeros(n, dtype=torch.long, device=ratio.device), torch.zeros(n, device=ratio.device), torch.zeros(n, device=ratio.device)
        class_before, ratio_before, has_ratio_before = [], [], []
        for t in range(MAX_SLOTS):
            class_before.append(latest_class); ratio_before.append(latest_ratio); has_ratio_before.append(seen_ratio)
            latest_class = torch.where(has_class[:, t], crown_class[:, t], latest_class)
            latest_ratio, seen_ratio = torch.where(has_ratio[:, t], ratio[:, t], latest_ratio), torch.where(has_ratio[:, t], torch.ones_like(seen_ratio), seen_ratio)
        conditions = self.conditions(torch.cat([token, _canopy(batch)], -1))
        raw = self.scales(conditions)
        low, high = HEIGHT_INTERCEPT_RANGE
        out = dict(conditions=conditions, spread=LEVEL_SPREAD * torch.sigmoid(raw[:, 0]), noise=READING_NOISE[0] + READING_NOISE[1] * torch.sigmoid(raw[:, 1]),
                    departure=READING_DEPARTURE * torch.sigmoid(raw[:, 2]), height_intercept=low + (high - low) * torch.sigmoid(raw[:, 3]), height_spread=HEIGHT_SPREAD * torch.sigmoid(raw[:, 4]),
                    height_slope=HEIGHT_SLOPE_MAX * torch.sigmoid(self.height_slope(batch['species'])[:, 0]),
                    crown_class_before=torch.stack(class_before, 1), crown_ratio_before=torch.stack(ratio_before, 1), has_crown_ratio_before=torch.stack(has_ratio_before, 1))
        if self.history: out['history'] = self.measured_history(batch)
        return out

    @staticmethod
    def measured_history(batch):
        """[trees, slots, N_HISTORY]: what the tree's visible records before a slot say of its growth and height. Of the two most recent
        measured intervals (two neighbouring slots with a visible diameter each, more than half a year apart): the log inches a year over
        0.15 (floored), ten times the yearly change of the log diameter, a flag; the length of the most recent in decades; a third of the
        number of measured intervals so far; the log height most recently visible, a flag. Nothing of the slot itself."""
        n = batch['valid'].shape[0]
        visible, tall, duration, log_dia = batch['has_dia'] * batch['valid'] > 0, batch['has_ht'] * batch['valid'] > 0, years(batch), batch['log_dia']
        zeros = lambda *shape: torch.zeros(n, *shape, device=log_dia.device)
        recent, older, length, count, height, has_height, out = zeros(3), zeros(3), zeros(), zeros(), zeros(), zeros(), []
        for t in range(MAX_SLOTS):
            out.append(torch.cat([recent, older, torch.stack([length, count / 3, height, has_height], 1)], 1))
            height, has_height = torch.where(tall[:, t], batch['log_ht'][:, t], height), torch.where(tall[:, t], torch.ones_like(has_height), has_height)
            if t == 0: continue
            measured, span = visible[:, t - 1] & visible[:, t] & (duration[:, t] > 0.5), duration[:, t].clamp(min=0.5)
            inches = (torch.exp(log_dia[:, t]) - torch.exp(log_dia[:, t - 1])) / span
            now = torch.stack([torch.log(inches.clamp(min=RATE_FLOOR)) - math.log(0.15), 10 * (log_dia[:, t] - log_dia[:, t - 1]) / span, torch.ones_like(span)], 1)
            older, recent = torch.where(measured[:, None], recent, older), torch.where(measured[:, None], now, recent)
            length, count = torch.where(measured, span / 10, length), count + measured.float()
        return torch.stack(out, 1)

    def population_log_rate(self, conditions, log_start, at_slot):
        """[K, trees] the population's log rate of the interval that ends at a slot, from the diameter it starts at and what is known at the slot"""
        return self.population_rate(torch.cat([conditions, log_start[..., None], at_slot], -1))[..., 0].clamp(-9.0, 1.0)

    def paths(self, state, head, batch, token, severity, effects, details=None):
        """details: a dict that receives, per slot from the second, the share and whether a measured interval comes before (the readings)"""
        K, n = state.shape[:2]
        p = self.population(token, batch)
        level = p['spread'][None] * effects[..., 0]
        duration, visible, reading = years(batch), batch['has_dia'] * batch['valid'] > 0, torch.exp(batch['log_dia'])
        wide = lambda x: x[None].expand(K, *x.shape)
        conditions, noise, departure = wide(p['conditions']), wide(p['noise']), p['departure'][None]
        size = dia = F.softplus(head[:, :, 0, 0])
        dias, scales = [dia], [noise]
        before, has_before, measured_before = torch.zeros(K, n, device=dia.device), torch.zeros(n, dtype=torch.bool, device=dia.device), torch.zeros(K, n, device=dia.device)
        subplot = [batch['subplot_level'] if 'subplot_level' in batch else torch.zeros(n, MAX_SLOTS, conditions.shape[-1], device=dia.device)] if self.anchored else []
        past = [p['history']] if self.history else []
        at_slot = lambda t: wide(torch.cat([F.one_hot(p['crown_class_before'][:, t], 6).float(), p['crown_ratio_before'][:, t, None], p['has_crown_ratio_before'][:, t, None],
                                            batch['covariates'][:, t], batch['event_features'][:, t]] + [x[:, t] for x in subplot + past], -1))
        for t in range(1, MAX_SLOTS):
            start = torch.where(visible[None, :, t - 1], reading[None, :, t - 1], dia)
            log_start = torch.log(start.clamp(min=0.1))
            base = self.population_log_rate(conditions, log_start, at_slot(t))
            if self.history:                  # am. 3: the tree's past is among the network's inputs; there is no share
                grown = duration[None, :, t] * torch.exp((base + level).clamp(max=3.0))
                dia = start + grown
                dias.append(dia); scales.append(torch.sqrt(noise ** 2 + (departure * grown) ** 2))
                continue
            share = torch.sigmoid(self.share(torch.cat([conditions, log_start[..., None], before[..., None], measured_before[..., None]], -1))[..., 0]) * has_before[None]
            if details is not None: details.setdefault('share', []).append(share); details.setdefault('measured_before', []).append(has_before)
            grown = duration[None, :, t] * torch.exp((base + level + share * (before - level)).clamp(max=3.0))
            dia = start + grown
            dias.append(dia); scales.append(torch.sqrt(noise ** 2 + (departure * grown) ** 2))
            # what this interval measured, for the next: only where both of its readings are visible
            has_before = visible[:, t - 1] & visible[:, t] & (duration[:, t] > 0.5)
            measured = torch.log(((reading[None, :, t] - start) / duration[None, :, t].clamp(min=0.5)).clamp(min=RATE_FLOOR))
            before = torch.where(has_before[None], (measured - base).clamp(-MEASURED_DEPARTURE_MAX, MEASURED_DEPARTURE_MAX), torch.zeros_like(base))
            measured_before = torch.where(has_before[None], measured - math.log(0.15), torch.zeros_like(base))
        if self.anchored:                     # am. 1: before the first visible reading, backward from it
            has_reading, first = visible.any(1), torch.argmax(visible.float(), 1)
            back = torch.zeros_like(dias[0])
            for t in range(MAX_SLOTS - 1, 0, -1):
                back = torch.where((first == t)[None], reading[None, :, t], back)           # the diameter at slot t of a tree whose first reading is at t or later
                own, known, earlier = level + (READING_DEPARTURE * torch.tanh(self.free * head[:, :, t, 1]) if self.free_departure else 0.0), at_slot(t), back
                for _ in range(BACK_STEPS):       # the forward step inverted: the diameter at slot t - 1 that grows into `back`
                    grown = duration[None, :, t] * torch.exp((self.population_log_rate(conditions, torch.log(earlier.clamp(min=0.1)), known) + own).clamp(max=3.0))
                    earlier = (back - grown).clamp(min=MIN_DIAMETER)
                if self.history:              # am. 3: the inverted step corrected by what the earlier slot shows; a diameter does not grow going back
                    inverted = (earlier / back.clamp(min=MIN_DIAMETER)).clamp(1e-3, 1 - 1e-3)
                    correction = self.back_step(torch.cat([conditions, known, wide(subplot[0][:, t - 1]), torch.log(back.clamp(min=0.1))[..., None], level[..., None], state[:, :, t - 1]], -1))[..., 0]
                    earlier = (back * torch.sigmoid(torch.logit(inverted) + correction)).clamp(min=MIN_DIAMETER)
                    grown = back - earlier
                back = earlier
                before_first = (has_reading & (first >= t))[None]
                dias[t - 1], scales[t - 1] = torch.where(before_first, back, dias[t - 1]), torch.where(before_first, torch.sqrt(noise ** 2 + (departure * grown) ** 2), scales[t - 1])
            tolerance = (READING_TOLERANCE[0] * reading) ** 2 + READING_TOLERANCE[1] ** 2    # a size z is free to set cannot be read more exactly than FIA reads
            for t in range(MAX_SLOTS):            # the first reading answers to the decoder's first size
                at_first = (has_reading & (first == t))[None]
                dias[t], scales[t] = torch.where(at_first, size, dias[t]), torch.where(at_first, torch.sqrt(noise ** 2 + tolerance[None, :, t]), scales[t])
        dia = torch.stack(dias, 2)
        ht = torch.exp(p['height_intercept'][None, :, None] + p['height_slope'][None, :, None] * torch.log(dia.clamp(min=1e-3)) + (p['height_spread'][None] * effects[..., 1])[..., None])
        return dia, ht, torch.stack(scales, 2)

    def reading_log_density(self, log_reading, dia, scale):
        """the log density of a reading's log diameter: Student-t in inches around the path (the reading in inches times its density)"""
        freedom = 2 + F.softplus(self.freedom)
        return (torch.lgamma((freedom + 1) / 2) - torch.lgamma(freedom / 2) - 0.5 * torch.log(freedom * math.pi) - torch.log(scale)
                - (freedom + 1) / 2 * torch.log1p(((torch.exp(log_reading) - dia) / scale) ** 2 / freedom) + log_reading)


# ---- the forms by name

FORMS = {
    'flex': lambda width, n_species: Increments(),
    'cr': ChapmanRichards, 'crx': ChapmanRichardsChange,
    'cfc': lambda width, n_species: ClosedFormCell(width, split=False), 'cfcx': lambda width, n_species: ClosedFormCell(width, split=True),
    'cft': lambda width, n_species: TimeCell(width, split=False), 'cftx': lambda width, n_species: TimeCell(width, split=True),
    **{family + suffix: (lambda width, n_species, family=family, when=when: Regime(width, n_species, family, when))
       for family in ('cr', 'cf') for suffix, when in (('p', 'never'), ('e', 'event'), ('d', 'disturbed'))},
    **{family + suffix: (lambda width, n_species, family=family, disturbed=disturbed: Ceiling(width, n_species, family, disturbed))
       for family in ('cr', 'cs', 'cf') for suffix, disturbed in (('a', False), ('k', True))},
    'hir': lambda width, n_species: TreePrior(width, n_species, cell=False), 'hic': lambda width, n_species: TreePrior(width, n_species, cell=True),
    'trm': lambda width, n_species, n_covariates: TreeRate(width, n_species, n_covariates),    # these two also take the number of covariates
    'tra': lambda width, n_species, n_covariates: TreeRate(width, n_species, n_covariates, anchored=True),
    'trb': lambda width, n_species, n_covariates: TreeRate(width, n_species, n_covariates, anchored=True, free_departure=False),
    'trh': lambda width, n_species, n_covariates: TreeRate(width, n_species, n_covariates, anchored=True, free_departure=False, history=True),
}
DISTURBED_FORMS = ('crd', 'cfd', 'crk', 'cfk', 'csk')              # the forms with the disturbance latent: need the rule trig
CEILING_FORMS = ('cra', 'crk', 'cfa', 'cfk', 'csa', 'csk')         # need the rule ceil
TREE_PRIOR_FORMS = ('hir', 'hic')                                                              # need the rule hier
TREE_RATE_FORMS = ('trm', 'tra', 'trb', 'trh')                                                                    # D103: need the rule hier (the recorded events, the crown class)
PRACTICE_FORMS = ('trh',)                                                                       # D103 am. 3: taught by the predictive term on practice copies: need --pred 1
EVENT_FLAG_FORMS = ('cre', 'cfe')                                                              # need the rule evt


def make_growth(name, width, n_species, n_covariates):
    assert name in FORMS, f'unknown growth form {name}: one of {", ".join(FORMS)}'
    return FORMS[name](width, n_species, n_covariates) if name in TREE_RATE_FORMS else FORMS[name](width, n_species)
