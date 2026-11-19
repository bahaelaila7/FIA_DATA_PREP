"""The growth forms in JAX: the twins of nimiwae/growth.py, class for class and attribute for attribute. See that module for what each
form is; a comment here only where JAX needs another idiom. Parameters are initialised by copying a PyTorch model (weights.from_torch)."""
import math
import jax, jax.numpy as jnp
from flax import nnx
from .flow import rq_spline, D_ID
from .layers import Chain, linear
from ..constants import (MAX_SLOTS, LATENT_DIM, CELL_STATE, SPLINE_BINS, TREE_PRIOR_STATE, DAMAGE_GROUPS, N_EVENT_FEATURES, INTERVAL_CHANNEL, YEAR_CHANNEL,
                         CANOPY_CHANNEL, HAS_CANOPY_CHANNEL, DISTURBANCE_BACKGROUND, CEILING_LOW, CEILING_HIGH, CEILING_SPREAD, TREE_RATE_SPREAD,
                         SLOWDOWN_MAX, FADE_MAX, RESPONSE_SPREAD, HEIGHT_SPREAD, RESPONSE_STEP_MAX, RESPONSE_LOG_FACTOR_MAX, RELAXATION_MAX,
                         HEIGHT_INTERCEPT_RANGE, HEIGHT_SLOPE_MAX, RATE_FLOOR, LEVEL_SPREAD, READING_NOISE, READING_DEPARTURE, MEASURED_DEPARTURE_MAX, MIN_DIAMETER, BACK_STEPS, READING_TOLERANCE, N_HISTORY)
from ..growth import TREE_RATE_FORMS

softplus, sigmoid = jax.nn.softplus, jax.nn.sigmoid


def decades(batch):
    return jnp.maximum(batch['covariates'][..., INTERVAL_CHANNEL], 0.0) * batch['valid']


def years(batch):
    return jnp.maximum(batch['covariates'][..., INTERVAL_CHANNEL] * 10.0, 0.0) * batch['valid']


def chapman_richards_step(size, ceiling, rate, shape, duration):
    u = jnp.clip(size / ceiling, 1e-6, 1 - 1e-6) ** (1.0 / shape)
    return jnp.maximum(ceiling * (u + (1 - u) * (-jnp.expm1(-rate * duration))) ** shape, size)


def species_curve_step(size, ceiling, rate, curve, duration):
    widths, heights, slopes = curve
    u = jnp.clip(size / ceiling, 1e-6, 1 - 1e-6)
    v = (rq_spline(2 * u - 1, widths, heights, slopes, True, 1.0)[0] + 1) / 2
    v = jnp.clip(v + (1 - v) * (-jnp.expm1(-rate * duration)), 1e-6, 1 - 1e-6)
    return jnp.maximum(ceiling * (rq_spline(2 * v - 1, widths, heights, slopes, False, 1.0)[0] + 1) / 2, size)


def simpson(rate, duration):
    return duration * (rate(jnp.zeros_like(duration)) + 4 * rate(duration / 2) + rate(duration)) / 6


def relax(cell, target, speed, duration, rate):
    middle = target + (cell - target) * jnp.exp(-speed * duration / 2)
    after = target + (cell - target) * jnp.exp(-speed * duration)
    return duration * (rate(cell) + 4 * rate(middle) + rate(after)) / 6, after


def _canopy(batch):
    cover = jnp.nan_to_num(batch['covariates'][..., CANOPY_CHANNEL])
    recorded = batch['covariates'][..., HAS_CANOPY_CHANNEL] * batch['valid']
    visits = recorded.sum(1)
    return jnp.stack([(cover * recorded).sum(1) / jnp.maximum(visits, 1.0), (visits > 0).astype(jnp.float32)], -1)


def _stack_sizes(sizes):
    sizes = jnp.stack(sizes, 2)
    return sizes[..., 0], sizes[..., 1]


def _species_shape(embedding, batch):
    return jnp.exp(jnp.clip(embedding(batch['species']), -1.0, 1.5))


def _split_durations(duration, changed, split, t):
    whole = duration[:, :, t]
    if changed is None: return whole, whole - whole
    before = jnp.where(changed[:, :, t], split[:, :, t] * whole, whole)
    return before, whole - before


class Disturbance(nnx.Module):
    def __init__(self, width, *, rngs):
        self.weights = linear(width, N_EVENT_FEATURES, rngs)
        self.effects = nnx.Param(jnp.zeros((2 + len(DAMAGE_GROUPS) + 1,)))
        self.posterior = Chain((width + LATENT_DIM + N_EVENT_FEATURES, width, 2), rngs=rngs)

    def prior_mean(self, token, batch):
        return DISTURBANCE_BACKGROUND + (softplus(self.weights(token))[:, None] * batch['event_features']).sum(-1)

    @staticmethod
    def intervals(batch):
        return batch['valid'].at[:, 0].set(0.0)


class Growth(nnx.Module):
    own_reading = False
    reads_subplot = False
    n_effects = 0
    disturbance = None


class Increments(Growth):
    def __init__(self, width, n_species, *, rngs): pass

    def paths(self, state, head, batch, token, severity, effects):
        step = softplus(head[..., :2]) * batch['valid'][..., None]
        return jnp.cumsum(step[..., 0], -1), jnp.cumsum(step[..., 1], -1)


class ChapmanRichards(Growth):
    def __init__(self, width, n_species, *, rngs):
        self.rate, self.shape = linear(width, 2, rngs), nnx.Embed(n_species + 1, 2, rngs=rngs)

    def paths(self, state, head, batch, token, severity, effects):
        duration, rate, shape = years(batch), softplus(self.rate(state)), _species_shape(self.shape, batch)
        paths = []
        for j in (0, 1):
            room = softplus(head[..., j])
            sizes = [room[:, :, 0]]
            for t in range(1, MAX_SLOTS):
                sizes.append(chapman_richards_step(sizes[-1], sizes[-1] + room[:, :, t] + 1e-3, rate[:, :, t, j], shape[None, :, j], duration[None, :, t]))
            paths.append(jnp.stack(sizes, -1))
        return paths


class ChapmanRichardsChange(Growth):
    def __init__(self, width, n_species, *, rngs):
        self.rate, self.excess, self.shape = linear(width, 2, rngs), linear(width, 2, rngs), nnx.Embed(n_species + 1, 2, rngs=rngs)
        self.split, self.change = linear(width, 1, rngs), linear(width, 4, rngs)

    def paths(self, state, head, batch, token, severity, effects):
        duration = years(batch)[None, :, :, None]
        log_rate, log_excess = self.rate(state[:, :, 0]), self.excess(state[:, :, 0])
        shape, split = _species_shape(self.shape, batch)[None], sigmoid(self.split(state))
        change = self.change(state) * batch['valid'][None, :, :, None]
        start = size = softplus(head[:, :, 0, :2])
        sizes = [start]
        step = lambda size, duration, log_rate, log_excess: chapman_richards_step(
            size, jnp.maximum(start + jnp.exp(jnp.clip(log_excess, -5.0, 6.0)), size + 1e-3), jnp.exp(jnp.clip(log_rate, -9.0, 0.7)), shape, duration)
        for t in range(1, MAX_SLOTS):
            at_change = step(size, split[:, :, t] * duration[:, :, t], log_rate, log_excess)
            log_rate, log_excess = log_rate + change[:, :, t, :2], log_excess + change[:, :, t, 2:]
            size = step(at_change, (1 - split[:, :, t]) * duration[:, :, t], log_rate, log_excess)
            sizes.append(size)
        return _stack_sizes(sizes)


class ClosedFormCell(Growth):
    def __init__(self, width, n_species, split, *, rngs):
        self.blend = linear(CELL_STATE + width, CELL_STATE, rngs)
        self.speed, self.fast, self.slow = (linear(CELL_STATE, CELL_STATE, rngs) for _ in range(3))
        self.readout = linear(CELL_STATE, 2, rngs)
        self.split = linear(width, 1, rngs) if split else None

    def cell(self, cell, state, duration):
        blended = jnp.tanh(self.blend(jnp.concatenate([cell, state], -1)))
        gate = sigmoid(-self.speed(blended) * duration[..., None])
        return gate * jnp.tanh(self.fast(blended)) + (1 - gate) * jnp.tanh(self.slow(blended))

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        duration = jnp.broadcast_to(jnp.maximum(batch['covariates'][..., INTERVAL_CHANNEL], 0.0)[None], (K, n, MAX_SLOTS))
        cell = jnp.zeros((K, n, CELL_STATE))
        split = sigmoid(self.split(state)[..., 0]) if self.split is not None else None
        steps = []
        for t in range(MAX_SLOTS):
            valid = batch['valid'][None, :, t, None] > 0
            if split is None or t == 0:
                new = self.cell(cell, state[:, :, t], duration[:, :, t])
                step = softplus(self.readout(new if split is not None else jnp.where(valid, new, cell)))
            else:
                at_split = self.cell(cell, state[:, :, t - 1], split[:, :, t] * duration[:, :, t])
                new = self.cell(at_split, state[:, :, t], (1 - split[:, :, t]) * duration[:, :, t])
                step = split[:, :, t, None] * softplus(self.readout(at_split)) + (1 - split[:, :, t, None]) * softplus(self.readout(new))
            cell = jnp.where(valid, new, cell)
            steps.append(step)
        steps = jnp.stack(steps, 2) * batch['valid'][..., None]
        return jnp.cumsum(steps[..., 0], -1), jnp.cumsum(steps[..., 1], -1)


class TimeCell(Growth):
    def __init__(self, width, n_species, split, *, rngs):
        self.speed, self.target, self.readout = linear(width, CELL_STATE, rngs), linear(width, CELL_STATE, rngs), linear(CELL_STATE, 2, rngs)
        self.split = linear(width, 1, rngs) if split else None

    def paths(self, state, head, batch, token, severity, effects):
        duration = decades(batch)[None, :, :, None]
        speed, target = softplus(self.speed(state)), jnp.tanh(self.target(state))
        rate = lambda cell: softplus(self.readout(cell))
        split = sigmoid(self.split(state)) if self.split is not None else None
        cell, sizes = target[:, :, 0], [softplus(head[:, :, 0, :2])]
        for t in range(1, MAX_SLOTS):
            if split is None: grown, cell = relax(cell, target[:, :, t], speed[:, :, t], duration[:, :, t], rate)
            else:
                before, cell = relax(cell, target[:, :, t - 1], speed[:, :, t - 1], split[:, :, t] * duration[:, :, t], rate)
                after, cell = relax(cell, target[:, :, t], speed[:, :, t], (1 - split[:, :, t]) * duration[:, :, t], rate)
                grown = before + after
            sizes.append(sizes[-1] + grown)
        return _stack_sizes(sizes)


class _CellRegime(nnx.Module):
    def __init__(self, width, *, rngs):
        self.start, self.speed, self.target = (linear(width, CELL_STATE, rngs) for _ in range(3))
        self.readout = linear(CELL_STATE, 2, rngs)

    def __call__(self, state):
        return jnp.tanh(self.start(state[:, :, 0])), softplus(self.speed(state)), jnp.tanh(self.target(state)), lambda cell: softplus(self.readout(cell))


class Regime(Growth):
    def __init__(self, width, n_species, family, when, *, rngs):
        self.family, self.when = family, when
        if family == 'cr': self.rate, self.excess, self.shape = linear(width, 2, rngs), linear(width, 2, rngs), nnx.Embed(n_species + 1, 2, rngs=rngs)
        else: self.cell = _CellRegime(width, rngs=rngs)
        if when != 'never': self.split = linear(width, 1, rngs)
        if when == 'disturbed': self.disturbance = Disturbance(width, rngs=rngs)

    def paths(self, state, head, batch, token, severity, effects):
        n = state.shape[1]
        duration = decades(batch)[None, :, :, None] * (10.0 if self.family == 'cr' else 1.0)
        changed, share = None, None
        if self.when == 'event': changed = batch['event_flag'][None, :, :, None] > 0
        if self.when == 'disturbed': changed, share = severity[..., None] > 0, severity[..., None]
        split = sigmoid(self.split(state)) if changed is not None else None
        size = softplus(head[:, :, 0, :2])
        sizes = [size]
        if self.family == 'cr':
            all_rates, all_excess = self.rate(state), self.excess(state)
            log_rate, log_excess, origin = all_rates[:, :, 0], all_excess[:, :, 0], size
            shape = _species_shape(self.shape, batch)[None]
            ceiling = lambda size, origin, log_excess: jnp.maximum(origin + jnp.exp(jnp.clip(log_excess, -5.0, 6.0)), size + 1e-3)
            step = lambda size, duration, origin, log_rate, log_excess: chapman_richards_step(
                size, ceiling(size, origin, log_excess), jnp.exp(jnp.clip(log_rate, -9.0, 0.7)), shape, duration)
        else:
            cell, all_speed, all_target, rate = self.cell(state)
            speed, target = all_speed[:, :, 0], all_target[:, :, 0]
        for t in range(1, MAX_SLOTS):
            before, after = _split_durations(duration, changed, split, t)
            here = changed[:, :, t] if changed is not None else jnp.zeros((1, n, 1), bool)
            if self.family == 'cr':
                at_change = step(size, before, origin, log_rate, log_excess)
                if share is not None:
                    excess_now = jnp.log(ceiling(at_change, origin, log_excess) - at_change)
                    log_rate = jnp.where(here, log_rate + share[:, :, t] * (all_rates[:, :, t] - log_rate), log_rate)
                    log_excess = jnp.where(here, excess_now + share[:, :, t] * (jnp.clip(all_excess[:, :, t], -5.0, 6.0) - excess_now), log_excess)
                else: log_rate, log_excess = jnp.where(here, all_rates[:, :, t], log_rate), jnp.where(here, all_excess[:, :, t], log_excess)
                origin = jnp.where(here, at_change, origin)
                size = step(at_change, after, origin, log_rate, log_excess)
            else:
                grown_before, cell = relax(cell, target, speed, before, rate)
                if share is not None:
                    speed = jnp.where(here, speed + share[:, :, t] * (all_speed[:, :, t] - speed), speed)
                    target = jnp.where(here, target + share[:, :, t] * (all_target[:, :, t] - target), target)
                else: speed, target = jnp.where(here, all_speed[:, :, t], speed), jnp.where(here, all_target[:, :, t], target)
                grown_after, cell = relax(cell, target, speed, after, rate)
                size = size + grown_before + grown_after
            sizes.append(size)
        return _stack_sizes(sizes)


class Ceiling(Growth):
    n_effects = 2

    def __init__(self, width, n_species, family, disturbed, *, rngs):
        self.family = family
        if family != 'cf': self.rate = linear(width, 2, rngs)
        if family == 'cr': self.shape = nnx.Embed(n_species + 1, 2, rngs=rngs)
        if family == 'cs':
            self.curve = nnx.Param(jnp.zeros((2, 3 * SPLINE_BINS - 1)))
            self.curve_offset = nnx.Embed(n_species + 1, 2 * (3 * SPLINE_BINS - 1), rngs=rngs)
        if family == 'cf': self.cell = _CellRegime(width, rngs=rngs)
        self.mean, self.spread, self.effect_posterior = linear(width + 2, 2, rngs), linear(width + 2, 2, rngs), linear(width, 4, rngs)
        if disturbed: self.split, self.disturbance = linear(width, 1, rngs), Disturbance(width, rngs=rngs)

    def ceilings(self, token, batch, effects):
        conditions = jnp.concatenate([token, _canopy(batch)], -1)
        low, high = math.log(CEILING_LOW), math.log(CEILING_HIGH)
        mean = batch['log_reference_size'] + low + (high - low) * sigmoid(self.mean(conditions))
        return jnp.exp(mean[None] + (CEILING_SPREAD * sigmoid(self.spread(conditions)))[None] * effects)

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        ceiling = self.ceilings(token, batch, effects)
        above = lambda size: jnp.maximum(ceiling, size + 1e-3)
        duration = decades(batch)[None, :, :, None] * (1.0 if self.family == 'cf' else 10.0)
        changed = severity[..., None] > 0 if self.disturbance is not None else None
        split = sigmoid(self.split(state)) if changed is not None else None
        size = softplus(head[:, :, 0, :2])
        sizes = [size]
        if self.family == 'cf':
            cell, all_speed, all_target, rate = self.cell(state)
            speed, target = all_speed[:, :, 0], all_target[:, :, 0]
            saturate = lambda size, grown: size + (above(size) - size) * (-jnp.expm1(-grown / above(size)))
        else:
            all_rates = self.rate(state)
            log_rate = all_rates[:, :, 0]
            if self.family == 'cr':
                shape = _species_shape(self.shape, batch)[None]
                step = lambda size, duration, log_rate: chapman_richards_step(size, above(size), jnp.exp(jnp.clip(log_rate, -9.0, 0.7)), shape, duration)
            else:
                raw = jnp.broadcast_to((self.curve[...][None] + self.curve_offset(batch['species']).reshape(n, 2, 3 * SPLINE_BINS - 1))[None], (K, n, 2, 3 * SPLINE_BINS - 1))
                curve = (raw[..., :SPLINE_BINS], raw[..., SPLINE_BINS:2 * SPLINE_BINS], D_ID + raw[..., 2 * SPLINE_BINS:])
                step = lambda size, duration, log_rate: species_curve_step(size, above(size), jnp.exp(jnp.clip(log_rate, -9.0, 0.7)), curve, duration)
        for t in range(1, MAX_SLOTS):
            before, after = _split_durations(duration, changed, split, t)
            if self.family == 'cf':
                grown, cell = relax(cell, target, speed, before, rate)
                at_change = saturate(size, grown)
                if changed is not None:
                    here, share = changed[:, :, t], severity[:, :, t, None]
                    speed = jnp.where(here, speed + share * (all_speed[:, :, t] - speed), speed)
                    target = jnp.where(here, target + share * (all_target[:, :, t] - target), target)
                grown, cell = relax(cell, target, speed, after, rate)
                size = saturate(at_change, grown)
            else:
                at_change = step(size, before, log_rate)
                if changed is not None: log_rate = jnp.where(changed[:, :, t], log_rate + severity[:, :, t, None] * (all_rates[:, :, t] - log_rate), log_rate)
                size = step(at_change, after, log_rate)
            sizes.append(size)
        return _stack_sizes(sizes)


class TreePrior(Growth):
    n_effects = 3

    def __init__(self, width, n_species, cell, *, rngs):
        self.conditions = Chain((width + 2 + 6, width), closing=True, rngs=rngs)
        self.scales, self.height_slope = linear(width, 5, rngs), nnx.Embed(n_species + 1, 1, rngs=rngs)
        self.response = linear(width + 6, (TREE_PRIOR_STATE if cell else 2) * N_EVENT_FEATURES, rngs)
        self.effect_posterior = linear(width, 6, rngs)
        if cell: self.cell, self.readout = linear(width, 3 * TREE_PRIOR_STATE, rngs), linear(TREE_PRIOR_STATE, 1, rngs)
        else: self.rate = linear(width, 2, rngs)
        self.is_cell = cell

    def population(self, token, batch):
        n = batch['valid'].shape[0]
        crown_class, visible = jnp.clip(batch['crown_class'].astype(jnp.int32), 0, 5), batch['has_crown_class'] * batch['valid']
        first = jnp.take_along_axis(crown_class, jnp.argmax(visible, 1)[:, None], 1)[:, 0] * (visible.sum(1) > 0).astype(jnp.int32)
        seen, latest, before = jnp.zeros(n, bool), first, []
        for t in range(MAX_SLOTS):
            before.append(jnp.where(seen, latest, first))
            here = visible[:, t] > 0
            latest, seen = jnp.where(here, crown_class[:, t], latest), seen | here
        before = jnp.stack(before, 1)
        conditions = self.conditions(jnp.concatenate([token, _canopy(batch), jax.nn.one_hot(first, 6)], -1))
        raw = self.scales(conditions)
        low, high = HEIGHT_INTERCEPT_RANGE
        out = dict(effect_spread=TREE_RATE_SPREAD * sigmoid(raw[:, 0]), fade=FADE_MAX * sigmoid(raw[:, 1]), response_spread=RESPONSE_SPREAD * sigmoid(raw[:, 2]),
                   height_intercept=low + (high - low) * sigmoid(raw[:, 3]), height_spread=HEIGHT_SPREAD * sigmoid(raw[:, 4]),
                   height_slope=HEIGHT_SLOPE_MAX * sigmoid(self.height_slope(batch['species'])[:, 0]))
        response = self.response(jnp.concatenate([jnp.broadcast_to(conditions[:, None], (n, MAX_SLOTS, conditions.shape[-1])), jax.nn.one_hot(before, 6)], -1))
        events = batch['event_features']
        if self.is_cell:
            cell = self.cell(conditions).reshape(n, 3, TREE_PRIOR_STATE)
            out.update(start=jnp.tanh(cell[:, 0]), target=jnp.tanh(cell[:, 1]), speed=RELAXATION_MAX * sigmoid(cell[:, 2]),
                       shift=jnp.tanh((response.reshape(n, MAX_SLOTS, TREE_PRIOR_STATE, N_EVENT_FEATURES) * events[:, :, None]).sum(-1)))
        else:
            rate = self.rate(conditions)
            out.update(rate=jnp.exp(jnp.clip(rate[:, 0], -9.0, 1.0)), slowdown=SLOWDOWN_MAX * sigmoid(rate[:, 1]),
                       step=RESPONSE_STEP_MAX * jnp.tanh((response[..., :N_EVENT_FEATURES] * events).sum(-1)),
                       factor_less_1=jnp.exp(RESPONSE_LOG_FACTOR_MAX * jnp.tanh((response[..., N_EVENT_FEATURES:] * events).sum(-1))) - 1)
        return out

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        p, relu = self.population(token, batch), jax.nn.relu
        rate_effect, strength_effect, height_effect = effects[..., 0], effects[..., 1], effects[..., 2]
        year = batch['covariates'][..., YEAR_CHANNEL] * 20.0
        since_first, duration = year - year[:, :1], decades(batch) * 10.0
        strength, fade = jnp.exp(p['response_spread'][None] * strength_effect), p['fade'][None]
        dia = softplus(head[:, :, 0, 0])
        dias = [dia]
        if not self.is_cell:
            own_rate, slowdown = jnp.maximum(p['rate'][None] * (1 + p['effect_spread'][None] * rate_effect), 0.0), p['slowdown'][None]
            steps, factors = jnp.zeros_like(dia), jnp.zeros_like(dia)
            for t in range(1, MAX_SLOTS):
                d, start = duration[None, :, t], since_first[None, :, t - 1]
                rate = lambda x, steps=steps, factors=factors, start=start: (
                    jnp.exp(-slowdown * (start + x)) * relu(own_rate * relu(1 + factors * jnp.exp(-fade * x)) + steps * jnp.exp(-fade * x)))
                dia = dia + simpson(rate, d)
                dias.append(dia)
                steps = steps * jnp.exp(-fade * d) + strength * p['step'][None, :, t]
                factors = factors * jnp.exp(-fade * d) + strength * p['factor_less_1'][None, :, t]
        else:
            population_rate = lambda cell: softplus(self.readout(cell))[..., 0]
            cell, shifts = jnp.broadcast_to(p['start'][None], (K, n, TREE_PRIOR_STATE)), jnp.zeros((K, n, TREE_PRIOR_STATE))
            own = (p['effect_spread'] * population_rate(p['start']))[None] * rate_effect
            target, speed = p['target'][None], p['speed'][None]
            for t in range(1, MAX_SLOTS):
                d = duration[None, :, t]
                aim = jnp.clip(target + shifts * jnp.exp(-fade * d / 2)[..., None], -1.0, 1.0)
                at = lambda x, cell=cell, aim=aim: aim + (cell - aim) * jnp.exp(-speed * x[..., None])
                dia = dia + simpson(lambda x: relu(population_rate(at(x)) + own), d)
                dias.append(dia)
                cell, shifts = at(d), shifts * jnp.exp(-fade * d)[..., None] + strength[..., None] * p['shift'][None, :, t]
        dia = jnp.stack(dias, 2)
        return dia, jnp.exp(p['height_intercept'][None, :, None] + p['height_slope'][None, :, None] * jnp.log(jnp.maximum(dia, 1e-3)) + (p['height_spread'][None] * height_effect)[..., None])


class TreeRate(Growth):
    n_effects = 2
    own_reading = True

    def __init__(self, width, n_species, n_covariates, anchored=False, free_departure=True, history=False, *, rngs):
        self.anchored = self.reads_subplot = anchored
        self.free_departure, self.history = anchored and free_departure, history
        known = 6 + 2 + n_covariates + N_EVENT_FEATURES + (width if anchored else 0) + (N_HISTORY if history else 0)
        self.conditions = Chain((width + 2, width), closing=True, rngs=rngs)
        self.scales, self.height_slope = linear(width, 5, rngs), nnx.Embed(n_species + 1, 1, rngs=rngs)
        self.population_rate = Chain((width + 1 + known, width, width, 1), rngs=rngs)
        if history: self.back_step = Chain((width + known + width + 2 + width, width, 1), rngs=rngs)
        else: self.share = Chain((width + 3, width, 1), rngs=rngs)
        self.effect_posterior = linear(width, 4, rngs)
        self.freedom = nnx.Param(jnp.float32(0.5413))
        if self.free_departure: self.free = nnx.Param(jnp.float32(0.0))

    def population(self, token, batch):
        n = batch['valid'].shape[0]
        crown_class, ratio = jnp.clip(batch['crown_class'].astype(jnp.int32), 0, 5), batch['crown_ratio']
        has_class, has_ratio = batch['has_crown_class'] * batch['valid'] > 0, batch['has_crown_ratio'] * batch['valid'] > 0
        latest_class, latest_ratio, seen_ratio = jnp.zeros(n, jnp.int32), jnp.zeros(n), jnp.zeros(n)
        class_before, ratio_before, has_ratio_before = [], [], []
        for t in range(MAX_SLOTS):
            class_before.append(latest_class); ratio_before.append(latest_ratio); has_ratio_before.append(seen_ratio)
            latest_class = jnp.where(has_class[:, t], crown_class[:, t], latest_class)
            latest_ratio, seen_ratio = jnp.where(has_ratio[:, t], ratio[:, t], latest_ratio), jnp.where(has_ratio[:, t], 1.0, seen_ratio)
        conditions = self.conditions(jnp.concatenate([token, _canopy(batch)], -1))
        raw = self.scales(conditions)
        low, high = HEIGHT_INTERCEPT_RANGE
        out = dict(conditions=conditions, spread=LEVEL_SPREAD * sigmoid(raw[:, 0]), noise=READING_NOISE[0] + READING_NOISE[1] * sigmoid(raw[:, 1]),
                    departure=READING_DEPARTURE * sigmoid(raw[:, 2]), height_intercept=low + (high - low) * sigmoid(raw[:, 3]), height_spread=HEIGHT_SPREAD * sigmoid(raw[:, 4]),
                    height_slope=HEIGHT_SLOPE_MAX * sigmoid(self.height_slope(batch['species'])[:, 0]),
                    crown_class_before=jnp.stack(class_before, 1), crown_ratio_before=jnp.stack(ratio_before, 1), has_crown_ratio_before=jnp.stack(has_ratio_before, 1))
        if self.history: out['history'] = self.measured_history(batch)
        return out

    @staticmethod
    def measured_history(batch):
        n = batch['valid'].shape[0]
        visible, tall, duration, log_dia = batch['has_dia'] * batch['valid'] > 0, batch['has_ht'] * batch['valid'] > 0, years(batch), batch['log_dia']
        recent, older, length, count, height, has_height, out = jnp.zeros((n, 3)), jnp.zeros((n, 3)), jnp.zeros(n), jnp.zeros(n), jnp.zeros(n), jnp.zeros(n), []
        for t in range(MAX_SLOTS):
            out.append(jnp.concatenate([recent, older, jnp.stack([length, count / 3, height, has_height], 1)], 1))
            height, has_height = jnp.where(tall[:, t], batch['log_ht'][:, t], height), jnp.where(tall[:, t], 1.0, has_height)
            if t == 0: continue
            measured, span = visible[:, t - 1] & visible[:, t] & (duration[:, t] > 0.5), jnp.maximum(duration[:, t], 0.5)
            inches = (jnp.exp(log_dia[:, t]) - jnp.exp(log_dia[:, t - 1])) / span
            now = jnp.stack([jnp.log(jnp.maximum(inches, RATE_FLOOR)) - math.log(0.15), 10 * (log_dia[:, t] - log_dia[:, t - 1]) / span, jnp.ones_like(span)], 1)
            older, recent = jnp.where(measured[:, None], recent, older), jnp.where(measured[:, None], now, recent)
            length, count = jnp.where(measured, span / 10, length), count + measured
        return jnp.stack(out, 1)

    def population_log_rate(self, conditions, log_start, at_slot):
        return jnp.clip(self.population_rate(jnp.concatenate([conditions, log_start[..., None], at_slot], -1))[..., 0], -9.0, 1.0)

    def paths(self, state, head, batch, token, severity, effects):
        K, n = state.shape[:2]
        p = self.population(token, batch)
        level = p['spread'][None] * effects[..., 0]
        duration, visible, reading = years(batch), batch['has_dia'] * batch['valid'] > 0, jnp.exp(batch['log_dia'])
        wide = lambda x: jnp.broadcast_to(x[None], (K,) + x.shape)
        conditions, noise, departure = wide(p['conditions']), wide(p['noise']), p['departure'][None]
        size = dia = softplus(head[:, :, 0, 0])
        dias, scales = [dia], [noise]
        before, has_before, measured_before = jnp.zeros((K, n)), jnp.zeros(n, bool), jnp.zeros((K, n))
        subplot = [batch['subplot_level'] if 'subplot_level' in batch else jnp.zeros((n, MAX_SLOTS, conditions.shape[-1]))] if self.anchored else []
        past = [p['history']] if self.history else []
        at_slot = lambda t: wide(jnp.concatenate([jax.nn.one_hot(p['crown_class_before'][:, t], 6), p['crown_ratio_before'][:, t, None], p['has_crown_ratio_before'][:, t, None],
                                                  batch['covariates'][:, t], batch['event_features'][:, t]] + [x[:, t] for x in subplot + past], -1))
        for t in range(1, MAX_SLOTS):
            start = jnp.where(visible[None, :, t - 1], reading[None, :, t - 1], dia)
            log_start = jnp.log(jnp.maximum(start, 0.1))
            base = self.population_log_rate(conditions, log_start, at_slot(t))
            if self.history:
                grown = duration[None, :, t] * jnp.exp(jnp.minimum(base + level, 3.0))
                dia = start + grown
                dias.append(dia); scales.append(jnp.sqrt(noise ** 2 + (departure * grown) ** 2))
                continue
            share = sigmoid(self.share(jnp.concatenate([conditions, log_start[..., None], before[..., None], measured_before[..., None]], -1))[..., 0]) * has_before[None]
            grown = duration[None, :, t] * jnp.exp(jnp.minimum(base + level + share * (before - level), 3.0))
            dia = start + grown
            dias.append(dia); scales.append(jnp.sqrt(noise ** 2 + (departure * grown) ** 2))
            has_before = visible[:, t - 1] & visible[:, t] & (duration[:, t] > 0.5)
            measured = jnp.log(jnp.maximum((reading[None, :, t] - start) / jnp.maximum(duration[None, :, t], 0.5), RATE_FLOOR))
            before = jnp.where(has_before[None], jnp.clip(measured - base, -MEASURED_DEPARTURE_MAX, MEASURED_DEPARTURE_MAX), 0.0)
            measured_before = jnp.where(has_before[None], measured - math.log(0.15), 0.0)
        if self.anchored:
            has_reading, first = visible.any(1), jnp.argmax(visible, 1)
            back = jnp.zeros_like(dias[0])
            for t in range(MAX_SLOTS - 1, 0, -1):
                back = jnp.where((first == t)[None], reading[None, :, t], back)
                own, known, earlier = level + (READING_DEPARTURE * jnp.tanh(self.free[...] * head[:, :, t, 1]) if self.free_departure else 0.0), at_slot(t), back
                for _ in range(BACK_STEPS):
                    grown = duration[None, :, t] * jnp.exp(jnp.minimum(self.population_log_rate(conditions, jnp.log(jnp.maximum(earlier, 0.1)), known) + own, 3.0))
                    earlier = jnp.maximum(back - grown, MIN_DIAMETER)
                if self.history:
                    inverted = jnp.clip(earlier / jnp.maximum(back, MIN_DIAMETER), 1e-3, 1 - 1e-3)
                    correction = self.back_step(jnp.concatenate([conditions, known, wide(subplot[0][:, t - 1]), jnp.log(jnp.maximum(back, 0.1))[..., None], level[..., None], state[:, :, t - 1]], -1))[..., 0]
                    earlier = jnp.maximum(back * sigmoid(jnp.log(inverted) - jnp.log1p(-inverted) + correction), MIN_DIAMETER)
                    grown = back - earlier
                back = earlier
                before_first = (has_reading & (first >= t))[None]
                dias[t - 1], scales[t - 1] = jnp.where(before_first, back, dias[t - 1]), jnp.where(before_first, jnp.sqrt(noise ** 2 + (departure * grown) ** 2), scales[t - 1])
            tolerance = (READING_TOLERANCE[0] * reading) ** 2 + READING_TOLERANCE[1] ** 2
            for t in range(MAX_SLOTS):
                at_first = (has_reading & (first == t))[None]
                dias[t], scales[t] = jnp.where(at_first, size, dias[t]), jnp.where(at_first, jnp.sqrt(noise ** 2 + tolerance[None, :, t]), scales[t])
        dia = jnp.stack(dias, 2)
        ht = jnp.exp(p['height_intercept'][None, :, None] + p['height_slope'][None, :, None] * jnp.log(jnp.maximum(dia, 1e-3)) + (p['height_spread'][None] * effects[..., 1])[..., None])
        return dia, ht, jnp.stack(scales, 2)

    def reading_log_density(self, log_reading, dia, scale):
        freedom, gammaln = 2 + softplus(self.freedom[...]), jax.scipy.special.gammaln
        return (gammaln((freedom + 1) / 2) - gammaln(freedom / 2) - 0.5 * jnp.log(freedom * math.pi) - jnp.log(scale)
                - (freedom + 1) / 2 * jnp.log1p(((jnp.exp(log_reading) - dia) / scale) ** 2 / freedom) + log_reading)


FORMS = {
    'flex': Increments, 'cr': ChapmanRichards, 'crx': ChapmanRichardsChange,
    'cfc': lambda w, s, rngs: ClosedFormCell(w, s, False, rngs=rngs), 'cfcx': lambda w, s, rngs: ClosedFormCell(w, s, True, rngs=rngs),
    'cft': lambda w, s, rngs: TimeCell(w, s, False, rngs=rngs), 'cftx': lambda w, s, rngs: TimeCell(w, s, True, rngs=rngs),
    **{family + suffix: (lambda w, s, rngs, family=family, when=when: Regime(w, s, family, when, rngs=rngs))
       for family in ('cr', 'cf') for suffix, when in (('p', 'never'), ('e', 'event'), ('d', 'disturbed'))},
    **{family + suffix: (lambda w, s, rngs, family=family, disturbed=disturbed: Ceiling(w, s, family, disturbed, rngs=rngs))
       for family in ('cr', 'cs', 'cf') for suffix, disturbed in (('a', False), ('k', True))},
    'hir': lambda w, s, rngs: TreePrior(w, s, False, rngs=rngs), 'hic': lambda w, s, rngs: TreePrior(w, s, True, rngs=rngs),
    'trm': lambda w, s, c, rngs: TreeRate(w, s, c, False, rngs=rngs), 'tra': lambda w, s, c, rngs: TreeRate(w, s, c, True, rngs=rngs),
    'trb': lambda w, s, c, rngs: TreeRate(w, s, c, True, False, rngs=rngs), 'trh': lambda w, s, c, rngs: TreeRate(w, s, c, True, False, True, rngs=rngs),
}


def make_growth(name, width, n_species, n_covariates, rngs):
    return FORMS[name](width, n_species, n_covariates, rngs=rngs) if name in TREE_RATE_FORMS else FORMS[name](width, n_species, rngs=rngs)
