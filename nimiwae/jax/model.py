"""The tree model in JAX: the twin of nimiwae/model.py (see it for the model itself), for the configuration that trains: the known
tally rule and the default network. joint(batch, noise, tables) gives the log weights and their DReG twin in one pass.

The noise is passed in, [K, trees, noise_dim] standard normal: the latent's, then (forms with the disturbance latent) one per slot,
then (forms with tree effects) one per effect."""
import math
import jax, jax.numpy as jnp
from flax import nnx
from .flow import CondFlow
from .growth import make_growth, Disturbance
from .layers import Chain, Transformer, gelu, linear
from ..constants import (MAX_SLOTS, LATENT_DIM, COVARIATES, DAMAGE_GROUPS, N_RECORD_SUMMARIES, EVIDENCE, ABSENCE, SOIL_COLUMNS, RECORD_FEATURES,
                         NEIGHBOUR_FATE_COLUMNS, N_EVENT_YEAR_CHANNELS, N_DISC_NORMALS, EXISTENCE_STEEPNESS, BIRTH_STEEPNESS, IMPOSSIBLE, LABEL_ERROR_MAX, ANCHOR_SD,
                         HEIGHT_T_DF, AGE_PRIOR_DEFAULT, YEAR_CHANNEL)
from ..model import LOG_SQRT_2PI, N_ENCODER_CHANNELS, N_ENCODER_DAMAGE, N_DECODER_OUTPUTS

PROPOSAL = ('encoder_statics', 'reconcile_embedding', 'crown_class_embedding', 'encoder_input', 'encoder', 'encoder_head', 'encoder_subplot', 'flow')
f32 = lambda a: a.astype(jnp.float32)
log_sigmoid = jax.nn.log_sigmoid


def is_proposal(path):
    """whether the parameter at this path of the model belongs to the proposal q (DReG gradient) or to the generative side (the bound's)"""
    keys = tuple(getattr(p, 'key', getattr(p, 'name', None)) for p in path)
    return keys[0] in PROPOSAL or keys[:2] == ('growth', 'effect_posterior') or keys[:3] == ('growth', 'disturbance', 'posterior')


def gaussian_log_density(x, mean, log_var):
    return (-0.5 * (x - mean) ** 2 / jnp.exp(log_var) - 0.5 * log_var - LOG_SQRT_2PI).sum(-1)


def normal_log_density(x, mean, log_sd):
    return -0.5 * ((x - mean) / jnp.exp(log_sd)) ** 2 - log_sd - LOG_SQRT_2PI


def frozen(module):
    """a copy of a module whose parameters carry no gradient (the DReG densities hold a proposal's weights fixed)"""
    graph, state = nnx.split(module)
    return nnx.merge(graph, jax.tree.map(jax.lax.stop_gradient, state))


class Statics(nnx.Module):
    def __init__(self, sizes, width, record_summaries, age_prior, disc_normals=False, *, rngs):
        n_group, n_ecoregion, n_major, n_forest_type, n_species = sizes
        dims = [(n_group + 1, 8), (n_ecoregion + 1, 4), (n_major + 1, 2), (n_forest_type + 1, 4), (8, 3), (50, 3), (n_species + 1, 8)]
        self.embeddings = nnx.List([nnx.Embed(n, d, rngs=rngs) for n, d in dims])
        self.record_summaries, self.age_prior, self.disc_normals = record_summaries, age_prior, disc_normals
        self.output = linear(sum(d for _, d in dims) + 9 + len(SOIL_COLUMNS) + (N_RECORD_SUMMARIES if record_summaries else 0) + (2 if age_prior else 0)
                             + (N_DISC_NORMALS if disc_normals else 0), width, rngs)

    def __call__(self, batch):
        codes = ('species_group', 'ecoregion', 'major_group', 'forest_type', 'site_class', 'physiography', 'species')
        parts = [embedding(batch[name]) for embedding, name in zip(self.embeddings, codes)] + [batch['site_numbers'], batch['soil']]
        if self.age_prior: parts.append(jnp.stack([batch['age_prior_mean'] + batch['age_prior_shift'] - AGE_PRIOR_DEFAULT[0], batch['age_prior_sd'] * batch['age_prior_sd_factor']], -1))
        if self.record_summaries: parts.append(batch['record_summaries'])
        if self.disc_normals: parts.append(batch['disc_normals'])                # D104
        return self.output(jnp.concatenate(parts, -1))


class SubplotLevel(nnx.Module):
    """tables: the record table's features [1 + records, .]; with the plot level: (features, plot_index, species)"""

    def __init__(self, n_covariates, width, plot_level, *, rngs):
        self.plot_level = plot_level
        self.record_embedding = Chain((len(RECORD_FEATURES), width, width), rngs=rngs)
        self.input = linear(width + 2 + n_covariates + ((width + 2) if plot_level else 0), width, rngs)
        self.transformer, self.output = Transformer(width, 1, rngs=rngs), linear(width, width, rngs)
        if plot_level: self.plot_record_embedding = Chain((len(RECORD_FEATURES) + 1, width, width), rngs=rngs)

    @staticmethod
    def pooled(embedded, used):
        count = used.sum(2)
        return (embedded * used).sum(2) / jnp.maximum(count, 1.0), f32(count > 0)

    def __call__(self, batch, tables):
        features, plot_index, species = tables if self.plot_level else (tables, None, None)
        index = batch['neighbour_records']
        mean, any_record = self.pooled(self.record_embedding(features[index]), f32(index > 0)[..., None])
        parts = [mean, batch['neighbour_count'][..., None], any_record, batch['covariates']]
        if self.plot_level:
            index = plot_index[batch['plot_visit']]
            used = f32(index > 0)[..., None]
            same_species = f32(species[index] == batch['species_code'][:, None, None])[..., None] * used
            mean, any_record = self.pooled(self.plot_record_embedding(jnp.concatenate([features[index], same_species], -1)), used)
            parts += [mean, batch['plot_record_count'][..., None], any_record]
        return self.output(self.transformer(self.input(jnp.concatenate(parts, -1)), batch['valid'] > 0.5))


def soft_limit(x, low, high):
    """x squeezed into (low, high) smoothly (D101; model.soft_limit): equal to x at 0 with slope 1 there, a gradient everywhere"""
    share = -low / (high - low)
    return low + (high - low) * jax.nn.sigmoid(x / ((high - low) * share * (1 - share)) + math.log(share / (1 - share)))


class TreeModel(nnx.Module):
    def __init__(self, sizes, n_covariates, age, q, flow_config, height, growth, subplot_level, plot_level, width=64, prior_frame=False, soft_limits=False, disc_normals=False,
                 fixed_prior=False, known_origin=False, *, rngs):
        self.age, self.q_family, self.height, self.width = age, q, height, width
        self.prior_frame, self.soft_limits = prior_frame, soft_limits                                # D101
        self.fixed_prior, self.known_origin = fixed_prior, known_origin                              # D109: p(z) = N(0, 1); DReG's fixed density at the draw's known origin
        assert not (fixed_prior and prior_frame), 'the frame of a fixed prior is the identity: --prior01 1 is not used with --d101 1'
        self.encoder_statics = Statics(sizes, width, True, age, disc_normals, rngs=rngs)
        self.reconcile_embedding, self.crown_class_embedding = nnx.Embed(10, 4, rngs=rngs), nnx.Embed(6, 3, rngs=rngs)
        self.encoder_input = linear(n_covariates + N_ENCODER_CHANNELS + 4 + 3 + N_ENCODER_DAMAGE, width, rngs)
        self.encoder, self.encoder_head = Transformer(width, rngs=rngs), linear(width, 2 * LATENT_DIM, rngs)
        self.prior_statics = Statics(sizes, width, False, False, disc_normals, rngs=rngs)
        self.prior_head = Chain((width, width, 2 * LATENT_DIM), rngs=rngs)
        self.decoder_covariates, self.decoder_latent = linear(n_covariates, width, rngs), linear(LATENT_DIM, width, rngs)
        self.decoder, self.decoder_head = Transformer(width, rngs=rngs), linear(width, N_DECODER_OUTPUTS, rngs)
        self.growth = make_growth(growth, width, sizes[-1], n_covariates, rngs)
        self.encoder_subplot = SubplotLevel(n_covariates, width, plot_level, rngs=rngs) if subplot_level else None
        self.decoder_subplot = SubplotLevel(n_covariates, width, plot_level, rngs=rngs) if subplot_level else None
        self.log_sd_dia, self.log_sd_crown_ratio, self.label_error = (nnx.Param(jnp.float32(x)) for x in (-4.0, -2.0, -2.0))
        if height == 't': self.log_sd_ht_method = nnx.Param(jnp.full((2,), -2.0))
        else: self.log_sd_ht = nnx.Param(jnp.float32(-2.0))
        self.n_gaussian = 1 if age else 0
        self.flow = CondFlow(LATENT_DIM - self.n_gaussian, width, **flow_config, rngs=rngs) if q == 'flow' else None
        self.n_effects = self.growth.n_effects
        self.noise_dim = LATENT_DIM + (MAX_SLOTS if self.growth.disturbance is not None else 0) + self.n_effects

    # ---- the proposal and the prior

    def encode(self, batch, tables):
        """-> mean, log variance [trees, LATENT_DIM], the tree state, the per-slot states"""
        n = batch['valid'].shape[0]
        slots = jnp.arange(MAX_SLOTS)[None]
        has_lower = f32(batch['absence'] == ABSENCE['interval'])
        observed = jnp.stack([batch['log_dia'] * batch['has_dia'], batch['has_dia'], batch['log_ht'] * batch['has_ht'], batch['has_ht'], batch['crown_ratio'],
                              batch['has_crown_ratio'], batch['has_crown_class'], batch['recorded'], batch['sampled_share'], batch['log_tally_limit'], has_lower,
                              jnp.maximum(batch['log_lower_limit'], -1) * has_lower, f32(slots == batch['first_record'][:, None]), f32(slots == batch['last_record'][:, None]),
                              batch['valid']], -1)
        x = jnp.concatenate([batch['covariates'], observed, jax.nn.one_hot(batch['evidence'], len(EVIDENCE)), jax.nn.one_hot(batch['absence'], len(ABSENCE)),
                             jnp.broadcast_to(self.reconcile_embedding(batch['reconcile_code'])[:, None], (n, MAX_SLOTS, 4)),
                             self.crown_class_embedding(jnp.clip(batch['crown_class'].astype(jnp.int32), 0, 5)) * batch['has_crown_class'][..., None],
                             batch['damage'], batch['has_damage'][..., None], (batch['broken_top'] * batch['has_broken_top'])[..., None], batch['has_broken_top'][..., None],
                             jax.nn.one_hot(batch['cull_class'], 3) * batch['has_cull_class'][..., None], batch['has_cull_class'][..., None]], -1)
        h = self.encoder_input(x)
        if self.encoder_subplot is not None: h = h + self.encoder_subplot(batch, tables)
        keep = jnp.concatenate([jnp.ones((n, 1), bool), batch['valid'] > 0.5], 1)        # the tree token is never padded
        states = self.encoder(jnp.concatenate([self.encoder_statics(batch)[:, None], h], 1), keep)
        mean, log_var = jnp.split(self.encoder_head(states[:, 0]), 2, -1)
        return mean, self.limit(log_var, -8, 4), states[:, 0], states[:, 1:]

    def limit(self, x, low, high):
        return soft_limit(x, low, high) if self.soft_limits else jnp.clip(x, low, high)

    def prior(self, token):
        if self.fixed_prior:                 # D109: N(0, 1) in every dimension; prior_head is not read
            zero = jnp.zeros(token.shape[:-1] + (LATENT_DIM,))
            return zero, zero
        mean, log_var = jnp.split(self.prior_head(token), 2, -1)
        log_var = self.limit(log_var, -6, 3)
        if not self.age: return mean, log_var
        keep = jnp.ones(LATENT_DIM).at[0].set(0.0)
        return mean * keep, log_var * keep

    def sample_latent(self, mean, log_var, tree_state, noise, frame=None):
        """frame (D101): the prior's mean and sd; the Gaussian and the flow then draw a standardised latent u and z = mean + sd x u.
        The frame keeps its gradient (am. 2): log p(z) - log q(z) is then free of the prior's parameters, which are trained through what
        z does in the model. Held fixed, the prior chased itself and training blew up."""
        e = mean + jnp.exp(0.5 * log_var) * noise
        u, log_q = e, gaussian_log_density(e, mean, log_var)
        if self.flow is not None:
            rest, log_det = self.flow(e[..., self.n_gaussian:], tree_state)
            u, log_q = jnp.concatenate([e[..., :self.n_gaussian], rest], -1), log_q - log_det
        if frame is None: return u, log_q, e
        centre, scale = frame
        return centre + scale * u, log_q - jnp.log(scale).sum(-1), e

    def log_q_fixed(self, z, mean, log_var, tree_state, frame=None, origin=None):
        """log q(z | x) with every parameter of q held fixed; z keeps its path. origin (D109): the Gaussian draw e that z was made from;
        the flow is then not inverted (its inverse recomputes e from the rounded z: D108): e's value is taken as drawn, and its path
        through z comes from the forward splines (flow.CondFlow.at_origin). The same gradient in exact arithmetic."""
        stop, change = jax.lax.stop_gradient, 0.0
        mean, log_var, tree_state = stop(mean), stop(log_var), stop(tree_state)
        if frame is not None:
            centre, scale = frame
            z, change = (z - centre) / scale, -jnp.log(scale).sum(-1)
        if self.flow is None: return gaussian_log_density(z, mean, log_var) + change
        if origin is None: rest, log_det = frozen(self.flow)(z[..., self.n_gaussian:], tree_state, inverse=True)
        else: rest, log_det = frozen(self.flow).at_origin(z[..., self.n_gaussian:], tree_state, origin[..., self.n_gaussian:])
        return gaussian_log_density(jnp.concatenate([z[..., :self.n_gaussian], rest], -1), mean, log_var) + log_det + change

    def decoder_latent_part(self, z):
        return z.at[..., 0].set(0.0) if self.age else z

    def disturbance_posterior(self, slot_states, z, batch, net=None):
        K, n = z.shape[:2]
        x = jnp.concatenate([jnp.broadcast_to(slot_states[None], (K,) + slot_states.shape), jnp.broadcast_to(self.decoder_latent_part(z)[:, :, None], (K, n, MAX_SLOTS, LATENT_DIM)),
                             jnp.broadcast_to(batch['event_features'][None], (K,) + batch['event_features'].shape)], -1)
        out = (net or self.growth.disturbance.posterior)(x)
        return out[..., 0], self.limit(out[..., 1], -8, 2)

    def effect_posterior(self, tree_state, net=None):
        out = (net or self.growth.effect_posterior)(tree_state)
        return out[..., :self.n_effects], self.limit(out[..., self.n_effects:], -8, 2)

    # ---- the decoder

    def decode(self, z, batch, tables, token, severity=None, effects=None):
        K, n = z.shape[:2]
        if self.n_effects and effects is None: effects = jnp.zeros((K, n, self.n_effects))
        disturbance = self.growth.disturbance
        if disturbance is not None: severity = (jnp.zeros((K, n, MAX_SLOTS)) if severity is None else severity) * Disturbance.intervals(batch)[None]
        h = self.decoder_covariates(batch['covariates'])[None] + self.decoder_latent(self.decoder_latent_part(z))[:, :, None] + token[None, :, None]
        subplot = self.decoder_subplot(batch, tables) if self.decoder_subplot is not None else None
        if subplot is not None: h = h + subplot[None]
        keep = jnp.broadcast_to(batch['valid'][None] > 0.5, (K, n, MAX_SLOTS)).reshape(K * n, MAX_SLOTS)
        state = self.decoder(h.reshape(K * n, MAX_SLOTS, self.width), keep).reshape(K, n, MAX_SLOTS, self.width)
        head = self.decoder_head(state)
        seen = {**batch, 'subplot_level': subplot} if self.growth.reads_subplot and subplot is not None else batch      # D103 am. 1
        paths = self.growth.paths(state, head, seen, token, severity, effects)
        dia, ht, dia_scale = paths if self.growth.own_reading else (*paths, None)
        n_damage = len(DAMAGE_GROUPS)
        end, damage, broken_top = head[..., 2:5], head[..., 11:11 + n_damage], head[..., 11 + n_damage]
        if disturbance is not None:
            effect = jax.nn.softplus(disturbance.effects[...])
            end = end + jnp.stack([jnp.zeros_like(severity), effect[0] * severity, effect[1] * severity], -1)
            damage, broken_top = damage + effect[2:2 + n_damage] * severity[..., None], broken_top + effect[2 + n_damage] * severity
        return dia, ht, jax.nn.log_softmax(end, -1), jax.nn.sigmoid(head[..., 5]), head[..., 6:11], damage, broken_top, head[..., 12 + n_damage:15 + n_damage], dia_scale

    def ages(self, z, batch):
        mean, sd = batch['age_prior_mean'] + batch['age_prior_shift'], batch['age_prior_sd'] * batch['age_prior_sd_factor']
        z0 = z[..., 0]
        at_age_slot = jnp.exp(jnp.minimum(mean[None] + sd[None] * jnp.where(z0 < 0, batch['age_lower_tail'][None] * z0, z0), 7.0))    # D85: the lower tail
        year = batch['covariates'][..., YEAR_CHANNEL] * 20.0
        return at_age_slot[..., None] + (year - jnp.take_along_axis(year, batch['age_slot'][:, None], 1))[None]

    def _height_log_density(self, log_ht, batch):
        if self.height != 't': return normal_log_density(batch['log_ht'][None], log_ht, self.log_sd_ht[...])
        log_scale = self.log_sd_ht_method[...][batch['height_method']][None]
        residual, df = (batch['log_ht'][None] - log_ht) / jnp.exp(log_scale), HEIGHT_T_DF
        return math.lgamma((df + 1) / 2) - math.lgamma(df / 2) - 0.5 * math.log(df * math.pi) - log_scale - (df + 1) / 2 * jnp.log1p(residual ** 2 / df)

    def _log_unrecorded(self, at_limit, sampled_share, log_born, batch):
        """as the PyTorch model's, with the repeated-miss factor always applied (it is 1 where no slot is eligible)"""
        eligible = batch['miss_eligible'][None]
        present = jnp.minimum(jnp.clip(sampled_share, 0.0, 1.0) * jnp.exp(log_born) * jax.nn.sigmoid(at_limit) * eligible, 1 - 1e-6)
        eps, rho = batch['miss_rate'][None], batch['repeat_miss_rate'][None]
        missed_before, keep = jnp.zeros_like(present[..., 0]), []
        for t in range(MAX_SLOTS):
            rate, here = eps + (rho - eps) * missed_before, eligible[..., t] > 0
            keep.append(jnp.where(here, 1 - rate, 1.0))
            missed = present[..., t] * rate / jnp.maximum(1 - present[..., t] * (1 - rate), 1e-12)
            missed_before = jnp.where(here, 1 - (1 - missed_before) * (1 - missed), missed_before)
        sampled_share = sampled_share * jnp.stack(keep, -1)
        if not self.age:
            share = jnp.clip(sampled_share, 1e-6, 1 - 1e-6)
            return jnp.where(sampled_share >= 1, log_sigmoid(-at_limit), jnp.logaddexp(jnp.log(share) + log_sigmoid(-at_limit), jnp.log1p(-share)))
        log_present = jnp.log(jnp.clip(sampled_share, 1e-6, 1.0)) + log_born
        return jnp.logaddexp(jnp.log(jnp.maximum(-jnp.expm1(log_present), 1e-12)), log_present + log_sigmoid(-at_limit))

    def joint(self, batch, noise, tables=None, aux=False):
        """-> log_weight, log_weight_dreg [K, trees], z; aux (D93): also the draws' log DIA and log P(exists) per slot"""
        assert noise.shape[-1] == self.noise_dim, f'the noise has {noise.shape[-1]} columns, the model needs {self.noise_dim}'
        K, slots = noise.shape[0], jnp.arange(MAX_SLOTS)
        q_mean, q_log_var, tree_state, slot_states = self.encode(batch, tables)
        token = self.prior_statics(batch)
        p_mean, p_log_var = self.prior(token)
        frame = (p_mean, jnp.exp(0.5 * p_log_var)) if self.prior_frame else None      # D101 am. 2: z = mean + sd x u with its gradient: the prior's parameters are trained through what z does in the model
        z, log_q_z, origin = self.sample_latent(q_mean, q_log_var, tree_state, noise[..., :LATENT_DIM], frame)

        disturbance, severity, log_p_disturbance, log_q_disturbance, log_q_disturbance_fixed = self.growth.disturbance, None, 0.0, 0.0, 0.0
        if disturbance is not None:
            intervals = Disturbance.intervals(batch)[None]
            scored = lambda a, mean, log_var: ((-0.5 * (a - mean) ** 2 / jnp.exp(log_var) - 0.5 * log_var - LOG_SQRT_2PI) * intervals).sum(-1)
            mean_a, log_var_a = self.disturbance_posterior(slot_states, z, batch)
            a = mean_a + jnp.exp(0.5 * log_var_a) * noise[..., LATENT_DIM:LATENT_DIM + MAX_SLOTS]
            log_p_disturbance = ((-0.5 * (a - disturbance.prior_mean(token, batch)[None]) ** 2 - LOG_SQRT_2PI) * intervals).sum(-1)
            log_q_disturbance = scored(a, mean_a, log_var_a)
            log_q_disturbance_fixed = scored(a, *self.disturbance_posterior(jax.lax.stop_gradient(slot_states), z, batch, net=frozen(disturbance.posterior)))
            severity = jnp.clip(a, 0.0, 1.0) * intervals
        effects, log_p_effects, log_q_effects, log_q_effects_fixed = None, 0.0, 0.0, 0.0
        if self.n_effects:
            mean_r, log_var_r = self.effect_posterior(tree_state)
            effects = mean_r[None] + jnp.exp(0.5 * log_var_r)[None] * noise[..., -self.n_effects:]
            log_p_effects = (-0.5 * effects ** 2 - LOG_SQRT_2PI).sum(-1)
            log_q_effects = gaussian_log_density(effects, mean_r[None], log_var_r[None])
            fixed_mean, fixed_log_var = self.effect_posterior(jax.lax.stop_gradient(tree_state), net=frozen(self.growth.effect_posterior))
            log_q_effects_fixed = gaussian_log_density(effects, fixed_mean[None], fixed_log_var[None])

        dia, ht, log_end, crown_ratio, crown_class, damage, broken_top, cull_class, dia_scale = self.decode(z, batch, tables, token, severity, effects)
        valid, recorded, evidence, absence = batch['valid'][None], batch['recorded'][None], batch['evidence'][None], batch['absence'][None]
        log_dia, log_ht = jnp.log(jnp.maximum(dia, 1e-3)), jnp.log(jnp.maximum(ht, 1.0))

        at_existence = EXISTENCE_STEEPNESS * (log_dia - batch['log_existence_limit'][None])
        log_exists, log_absent = log_sigmoid(at_existence), log_sigmoid(-at_existence)
        born, log_born = jnp.ones_like(log_exists, bool), jnp.zeros_like(log_exists)
        if self.age:
            since_breast_height = self.ages(z, batch) - batch['years_to_breast_height'][None, :, None]
            born, log_born = since_breast_height > 0, log_sigmoid(BIRTH_STEEPNESS * since_breast_height)
            log_exists = log_exists + log_born
            log_absent = jnp.log(-jnp.expm1(jnp.minimum(log_exists, -1e-6)))

        if dia_scale is None:
            dia_sd = 0.5 * jnp.log(0.02 ** 2 + (0.06 / jnp.exp(batch['log_dia'])) ** 2 + jnp.exp(2 * self.log_sd_dia[...]))
            measured_dia = normal_log_density(batch['log_dia'][None], log_dia, dia_sd[None])
        else: measured_dia = self.growth.reading_log_density(batch['log_dia'][None], dia, dia_scale)     # D103: the form's own error
        measured = measured_dia * batch['has_dia'][None] + self._height_log_density(log_ht, batch) * batch['has_ht'][None]
        error = LABEL_ERROR_MAX * jax.nn.sigmoid(self.label_error[...])
        log_error, log_correct = jnp.log(error), jnp.log(1 - error)
        label = lambda name: evidence == EVIDENCE[name]
        labelled_alive = jnp.where(label('true_hard'), log_exists, jnp.where(label('false_hard'), log_absent,
                         jnp.where(label('true_soft'), jnp.logaddexp(log_exists + log_correct, log_absent + log_error),
                         jnp.where(label('false_soft'), jnp.logaddexp(log_absent + log_correct, log_exists + log_error), 0.0))))
        labelled_gone = jnp.where(label('true_hard'), IMPOSSIBLE, jnp.where(label('true_soft'), log_error, jnp.where(label('false_soft'), log_correct, 0.0))) + recorded * IMPOSSIBLE
        labelled_gone = jnp.broadcast_to(labelled_gone, log_exists.shape)
        at_limit = EXISTENCE_STEEPNESS * (log_dia - batch['log_tally_limit'][None])
        above_existence = ((batch['log_tally_limit'] > batch['log_existence_limit'] + 1e-6) | (slots[None] > batch['last_record'][:, None]))[None]
        unrecorded = (1 - recorded) * batch['sampled'][None]
        sampled_share = jnp.broadcast_to((batch['sampled_share'] * batch['miss_keep'])[None], at_limit.shape)
        mode = lambda name: absence == ABSENCE[name]
        tally = (recorded * log_sigmoid(at_limit) + unrecorded * jnp.where(mode('cutoff') & above_existence, self._log_unrecorded(at_limit, sampled_share, log_born, batch), 0.0)
                 + unrecorded * jnp.where(mode('missed'), log_sigmoid(at_limit), 0.0) + unrecorded * jnp.where(mode('interval'), log_sigmoid(-at_limit), 0.0))
        alive, gone = (measured + labelled_alive + tally) * valid, labelled_gone * valid

        pad = jnp.zeros_like(alive[..., :1])
        before, after = jnp.concatenate([pad, jnp.cumsum(alive, -1)], -1), jnp.concatenate([pad, jnp.cumsum(gone, -1)], -1)
        log_evidence_by_end = before + (after[..., -1:] - after)
        last_record, n_slots = batch['last_record'][None, :, None], batch['valid'].sum(1).astype(jnp.int32)[None, :, None]
        exists_now = jax.lax.stop_gradient((at_existence > 0) & (valid > 0) & born)
        at_risk_from = jnp.minimum(jnp.where(exists_now.any(-1), jnp.argmax(exists_now, -1), batch['first_record'][None]), batch['first_record'][None])[..., None]
        log_survive, log_die, log_cut = log_end[..., 0], log_end[..., 1], log_end[..., 2]
        survived = jnp.cumsum(log_survive * ((slots[None, None] > at_risk_from) * batch['valid'][None]), -1)
        survived_before = jnp.concatenate([pad, survived[..., :-1]], -1)
        can_end = (slots[None, None] > last_record) & (slots[None, None] < n_slots)
        moved = (batch['moved'] == 1)[None, :, None]
        ends_dead = jnp.where(can_end, survived_before + jnp.where(moved, 0.0, log_die), IMPOSSIBLE)
        ends_cut = jnp.where(can_end & ~moved, survived_before + log_cut, IMPOSSIBLE)
        alive_through = jnp.take_along_axis(survived, jnp.broadcast_to(jnp.maximum(n_slots - 1, 0), (K,) + n_slots.shape[1:]), -1)
        log_end_prior = jnp.stack([jnp.concatenate([ends_dead, alive_through], -1), jnp.concatenate([ends_cut, jnp.full_like(alive_through, IMPOSSIBLE)], -1)], -1)
        known_cause = (batch['has_end'] == 1) & (batch['moved'] == 0)
        other_cause = jnp.where(known_cause[:, None] & (jnp.arange(2)[None] == (1 - batch['end_cause'])[:, None]), IMPOSSIBLE, 0.0)[None, :, None, :]
        log_end_prior = log_end_prior + other_cause * (jnp.arange(MAX_SLOTS + 1)[None, None] < MAX_SLOTS)[..., None]
        log_p_x = jax.nn.logsumexp((log_end_prior + log_evidence_by_end[..., None]).reshape(K, log_end_prior.shape[1], -1), -1)

        binary = lambda logits, target: target * log_sigmoid(logits) + (1 - target) * log_sigmoid(-logits)
        pick = lambda logits, index: jnp.take_along_axis(jax.nn.log_softmax(logits, -1), jnp.broadcast_to(index[None, ..., None], logits.shape[:-1] + (1,)), -1)[..., 0]
        log_p_records = ((normal_log_density(batch['crown_ratio'][None], crown_ratio, self.log_sd_crown_ratio[...]) * batch['has_crown_ratio'][None]).sum(-1)
                         + (pick(crown_class, jnp.clip(batch['crown_class'].astype(jnp.int32), 1, 5) - 1) * batch['has_crown_class'][None]).sum(-1)
                         + (binary(damage, batch['damage'][None]).sum(-1) * batch['has_damage'][None]).sum(-1)
                         + (binary(broken_top, batch['broken_top'][None]) * batch['has_broken_top'][None]).sum(-1)
                         + (pick(cull_class, batch['cull_class']) * batch['has_cull_class'][None]).sum(-1))
        log_p_anchors = 0.0
        if self.age:
            residual = (batch['log_anchor_age'][None] - jnp.log(jnp.maximum(self.ages(z, batch) - batch['years_to_breast_height'][None, :, None], 0.1))) / ANCHOR_SD
            log_p_anchors = ((-0.5 * residual ** 2 - math.log(ANCHOR_SD) - LOG_SQRT_2PI) * batch['has_anchor'][None]).sum(-1)
        model_side = log_p_x + log_p_records + gaussian_log_density(z, p_mean, p_log_var)
        log_weight = model_side - log_q_z + log_p_anchors + log_p_disturbance - log_q_disturbance + log_p_effects - log_q_effects
        log_weight_dreg = (model_side - self.log_q_fixed(z, q_mean, q_log_var, tree_state, frame, origin if self.known_origin else None) + log_p_anchors + log_p_disturbance - log_q_disturbance_fixed
                           + log_p_effects - log_q_effects_fixed)
        return (log_weight, log_weight_dreg, z, log_dia, log_exists) if aux else (log_weight, log_weight_dreg, z)
