"""The tree model: an importance-weighted autoencoder over one tree lineage (DECISIONS D55 - D98).

Latents    z ~ p(z | statics); z[0] is the age latent (one birth date per tree, D70), which the decoder never reads. The end of the tree
           (the first slot at which it is gone, or alive through the span) and its cause (death, cut) are summed out exactly.
Size       the decoder gives a latent diameter and height path that never decreases (growth.py); a tree exists at a slot when its
           diameter is at the smallest tally level and it has reached breast height.
Evidence   measurements at visible records; existence labels (hard / soft); FIA's tally rule as a fixed model of what goes unrecorded
           (no learned missingness); crown, damage, broken top and cull class at visible records.
Encoder    q(z | the tree's records and their masks): a transformer over the visits; Gaussian, or a conditional flow on all but z[0] (D73).
Bound      IWAE; encoder gradients by DReG.

    model = make_model(vocabulary, growth='cft')
    out = model.joint(batch, K)       # log weights [K, trees] and what the products need"""
import math
from typing import NamedTuple
import torch, torch.nn as nn, torch.nn.functional as F
from torch.func import functional_call
import nimiwae_flow as flow
from . import records
from .calibration import age_scale, repeated_miss_keep
from .growth import make_growth, Disturbance
from .rules import frame_rules
from .constants import (MAX_SLOTS, LATENT_DIM, COVARIATES, DAMAGE_GROUPS, N_RECORD_SUMMARIES, EVIDENCE, ABSENCE, SOIL_COLUMNS, RECORD_FEATURES,
                        NEIGHBOUR_FATE_COLUMNS, N_EVENT_YEAR_CHANNELS, N_DISC_CHANNELS, N_DISC_NORMALS, N_STAND_CHANNELS, EXISTENCE_STEEPNESS, BIRTH_STEEPNESS, IMPOSSIBLE, LABEL_ERROR_MAX, ANCHOR_SD,
                        HEIGHT_T_DF, AGE_PRIOR_DEFAULT, YEAR_CHANNEL, ARCHITECTURE_DEFAULT, FLOW_DEFAULT)

LOG_SQRT_2PI = 0.5 * math.log(2 * math.pi)
N_ENCODER_CHANNELS = 15 + len(EVIDENCE) + len(ABSENCE)                      # the per-visit observation channels the encoder reads
N_ENCODER_DAMAGE = len(DAMAGE_GROUPS) + 1 + 2 + 3 + 1                       # damage groups, their mask, broken top (+ mask), cull class, its mask
N_DECODER_OUTPUTS = 2 + 3 + 1 + 5 + len(DAMAGE_GROUPS) + 1 + 3              # growth (2) | survive, die, cut | crown ratio | crown class | damage | broken | cull


def normal_log_density(x, mean, log_sd):
    return -0.5 * ((x - mean) / torch.exp(log_sd)) ** 2 - log_sd - LOG_SQRT_2PI


def gaussian_log_density(x, mean, log_var):
    """summed over the last dimension"""
    return (-0.5 * (x - mean) ** 2 / torch.exp(log_var) - 0.5 * log_var - LOG_SQRT_2PI).sum(-1)


def soft_limit(x, low, high):
    """x squeezed into (low, high) smoothly (D101): equal to x at 0 with slope 1 there, and with a gradient everywhere. A hard clamp
    passes none at its limits, so a value that reached one stayed there (D98 am. 3)."""
    share = -low / (high - low)
    return low + (high - low) * torch.sigmoid(x / ((high - low) * share * (1 - share)) + math.log(share / (1 - share)))


def hard_limit(x, low, high):
    return x.clamp(low, high)


def dia_log_sd(log_dia):
    """FIA's measurement tolerance of a diameter, on the log scale"""
    return 0.5 * torch.log(0.02 ** 2 + (0.06 / torch.exp(log_dia)) ** 2)


def transformer(width, layers=2):
    layer = nn.TransformerEncoderLayer(width, 4, 2 * width, dropout=0.0, batch_first=True, norm_first=True)
    return nn.TransformerEncoder(layer, layers, enable_nested_tensor=False)


def padding(batch, with_token=False):
    """the transformer's mask of padded slots (with_token: a leading per-tree token that is never padded)"""
    padded = 1 - batch['valid']
    return (torch.cat([torch.zeros_like(padded[:, :1]), padded], 1) if with_token else padded).bool()


class Statics(nn.Module):
    """A tree's statics as one token: species, ecoregion, site, climate normals, soil. record_summaries: the tree's own record summaries
    (they leak its survival, D55 am. 4): the encoder only. age_prior: the age prior the model uses, so the encoder knows how close a tree
    sits to its birth limits. disc_normals (D104): the normals of the climate at the plot."""

    def __init__(self, sizes, width, record_summaries, age_prior, disc_normals=False):
        super().__init__()
        n_group, n_ecoregion, n_major, n_forest_type, n_species = sizes
        self.record_summaries, self.age_prior, self.disc_normals = record_summaries, age_prior, disc_normals
        self.embeddings = nn.ModuleList([nn.Embedding(n_group + 1, 8), nn.Embedding(n_ecoregion + 1, 4), nn.Embedding(n_major + 1, 2), nn.Embedding(n_forest_type + 1, 4),
                                         nn.Embedding(8, 3), nn.Embedding(50, 3), nn.Embedding(n_species + 1, 8)])        # unseen codes: 0
        self.output = nn.Linear(8 + 4 + 2 + 4 + 3 + 3 + 8 + 9 + len(SOIL_COLUMNS) + (N_RECORD_SUMMARIES if record_summaries else 0) + (2 if age_prior else 0)
                                + (N_DISC_NORMALS if disc_normals else 0), width)

    def forward(self, batch):
        codes = ('species_group', 'ecoregion', 'major_group', 'forest_type', 'site_class', 'physiography', 'species')
        parts = [embedding(batch[name]) for embedding, name in zip(self.embeddings, codes)] + [batch['site_numbers'], batch['soil']]
        if self.age_prior: parts.append(torch.stack([batch['age_prior_mean'] + batch['age_prior_shift'] - AGE_PRIOR_DEFAULT[0],
                                                     batch['age_prior_sd'] * batch['age_prior_sd_factor']], -1))
        if self.record_summaries: parts.append(batch['record_summaries'])
        if self.disc_normals: parts.append(batch['disc_normals'])
        return self.output(torch.cat(parts, -1))


class SubplotLevel(nn.Module):
    """D91: a state per visit from the pooled records of the other trees on the tree's subplot (plot_level, D93: and on the plot's other
    subplots). Deterministic; observed records only; starts as the model without it."""

    def __init__(self, n_covariates, width, plot_level):
        super().__init__()
        self.plot_level = plot_level
        self.record_embedding = nn.Sequential(nn.Linear(len(RECORD_FEATURES), width), nn.GELU(), nn.Linear(width, width))
        self.input = nn.Linear(width + 2 + n_covariates + ((width + 2) if plot_level else 0), width)
        self.transformer = transformer(width, 1)
        self.output = nn.Linear(width, width)
        if plot_level: self.plot_record_embedding = nn.Sequential(nn.Linear(len(RECORD_FEATURES) + 1, width), nn.GELU(), nn.Linear(width, width))   # + "same species as this tree"
        with torch.no_grad(): self.output.weight.zero_(); self.output.bias.zero_()

    @staticmethod
    def pooled(embedded, used):
        """the mean embedding of the records used, their presence"""
        return (embedded * used).sum(2) / used.sum(2).clamp(min=1.0), (used.sum(2) > 0).float()

    def forward(self, batch):
        table = records.CURRENT
        assert int(batch['record_table_id'][0]) == table.table_id, 'these tensors were built against another record table (set_record_table was called since)'
        index = batch['neighbour_records'].long()
        features = table.on('features', index.device)
        mean, any_record = self.pooled(self.record_embedding(features[index]), (index > 0).float()[..., None])
        parts = [mean, batch['neighbour_count'][..., None], any_record, batch['covariates']]
        if self.plot_level:
            index = table.on('plot_index', index.device)[batch['plot_visit'].long()]
            used = (index > 0).float()[..., None]
            same_species = (table.on('species', index.device)[index] == batch['species_code'][:, None, None]).float()[..., None] * used
            mean, any_record = self.pooled(self.plot_record_embedding(torch.cat([features[index], same_species], -1)), used)
            parts += [mean, batch['plot_record_count'][..., None], any_record]
        return self.output(self.transformer(self.input(torch.cat(parts, -1)), src_key_padding_mask=padding(batch)))


class Decoded(NamedTuple):
    dia: torch.Tensor                 # [K, trees, slots] latent diameter (in), never decreasing
    ht: torch.Tensor
    log_end: torch.Tensor             # [K, trees, slots, 3] log P(survive, die, cut) of the interval ending at the slot
    crown_ratio: torch.Tensor
    crown_class: torch.Tensor         # logits [.., 5]
    damage: torch.Tensor              # logits [.., damage groups]
    broken_top: torch.Tensor          # logit
    cull_class: torch.Tensor          # logits [.., 3]
    dia_scale: torch.Tensor = None    # D103: [K, trees, slots] the scale (in) of a diameter reading around the path, of a form that scores readings itself


class TreeModel(nn.Module):
    def __init__(self, sizes, rules, age=True, q='gauss', flow_config=None, height='gauss', architecture=None, censor='known', growth='flex', prior_frame=False, soft_limits=False,
                 fixed_prior=False):
        super().__init__()
        self.prior_frame, self.soft_limits, self.limit = prior_frame, soft_limits, soft_limit if soft_limits else hard_limit    # D101
        self.fixed_prior = fixed_prior        # D109: p(z) = N(0, 1) in every dimension; prior_head is kept (the saved layouts) and not read
        assert not (fixed_prior and prior_frame), 'the frame of a fixed prior is the identity: --prior01 1 is not used with --d101 1'
        assert q in ('gauss', 'flow') and height in ('gauss', 't') and censor in ('known', 'mar')
        architecture = {**ARCHITECTURE_DEFAULT, **(architecture or {})}                                # D82
        width, layers = architecture['d'], architecture['layers']
        self.age, self.q_family, self.height, self.censor, self.growth_name, self.width = age, q, height, censor, growth, width
        self.subplot_level = rules.subplot_level
        self.event_years, self.event_year_channel = rules.event_years, len(COVARIATES) + (len(NEIGHBOUR_FATE_COLUMNS) if rules.neighbour_fates else 0)   # where the D92 channels start
        n_covariates = self.event_year_channel + (N_EVENT_YEAR_CHANNELS if rules.event_years else 0) + (N_DISC_CHANNELS if rules.disc_climate else 0)   # D104: the last channels
        n_covariates += N_STAND_CHANNELS if rules.stand_inputs else 0                                    # D105: after those
        # encoder
        self.encoder_statics = Statics(sizes, width, record_summaries=True, age_prior=age, disc_normals=rules.disc_climate)
        self.reconcile_embedding, self.crown_class_embedding = nn.Embedding(10, 4), nn.Embedding(6, 3)
        self.encoder_input = nn.Linear(n_covariates + N_ENCODER_CHANNELS + 4 + 3 + N_ENCODER_DAMAGE, width)
        self.encoder, self.encoder_head = transformer(width, layers), nn.Linear(width, 2 * LATENT_DIM)
        # prior and decoder
        self.prior_statics = Statics(sizes, width, record_summaries=False, age_prior=False, disc_normals=rules.disc_climate)
        self.prior_head = nn.Sequential(nn.Linear(width, width), nn.GELU(), nn.Linear(width, 2 * LATENT_DIM))
        self.decoder_covariates, self.decoder_latent = nn.Linear(n_covariates, width), nn.Linear(LATENT_DIM, width)
        self.decoder, self.decoder_head = transformer(width, layers), nn.Linear(width, N_DECODER_OUTPUTS)
        with torch.no_grad():
            self.decoder_head.bias.zero_()
            self.decoder_head.bias[:3] = torch.tensor([-0.5, 1.5, 3.0])                                # small first increments; survival likely
        self.growth = make_growth(growth, width, sizes[-1], n_covariates)
        if rules.subplot_level: self.encoder_subplot, self.decoder_subplot = (SubplotLevel(n_covariates, width, rules.plot_level) for _ in range(2))
        # observation scales (log) and the error rate of soft labels (logit)
        self.log_sd_dia, self.log_sd_ht, self.log_sd_crown_ratio, self.label_error = (nn.Parameter(torch.tensor(x)) for x in (-4.0, -2.0, -2.0, -2.0))
        if height == 't': self.log_sd_ht_method = nn.Parameter(torch.full((2,), -2.0))                 # D74: per height method (measured, visual)
        if q == 'flow':                                                                                # D73: z[0] (age) stays Gaussian and separate
            config = {**FLOW_DEFAULT, **(flow_config or {})}
            self.n_gaussian = 1 if age else 0
            self.flow = flow.CondFlow(LATENT_DIM - self.n_gaussian, width, layers=config['layers'], hidden=config['hidden'], bins=config['bins'], B=config['bound'])
        self.cached = None                    # the age grid's shared draws: see AgeGrid

    @property
    def disturbance(self):
        return self.growth.disturbance

    @property
    def n_effects(self):
        return self.growth.n_effects

    def encoder_parameters(self):
        """the parameters DReG treats as the proposal's"""
        modules = [self.encoder_statics, self.reconcile_embedding, self.crown_class_embedding, self.encoder_input, self.encoder, self.encoder_head]
        if self.subplot_level: modules.append(self.encoder_subplot)
        if self.disturbance is not None: modules.append(self.disturbance.posterior)
        if self.n_effects: modules.append(self.growth.effect_posterior)
        if self.q_family == 'flow': modules.append(self.flow)
        return [p for m in modules for p in m.parameters()]

    # ---- the proposal q(z | x) and the prior

    def encode(self, batch, use_cache=True):
        """-> mean, log variance [trees, LATENT_DIM] of the Gaussian part of q; keeps the per-slot states and the tree state"""
        if use_cache and self.cached: return self.cached['posterior']
        slots = torch.arange(MAX_SLOTS, device=batch['valid'].device)[None]
        has_lower = (batch['absence'] == ABSENCE['interval']).float()
        observed = torch.stack([batch['log_dia'] * batch['has_dia'], batch['has_dia'], batch['log_ht'] * batch['has_ht'], batch['has_ht'], batch['crown_ratio'],
                                batch['has_crown_ratio'], batch['has_crown_class'], batch['recorded'], batch['sampled_share'], batch['log_tally_limit'], has_lower,
                                batch['log_lower_limit'].clamp(min=-1) * has_lower, (slots == batch['first_record'][:, None]).float(),
                                (slots == batch['last_record'][:, None]).float(), batch['valid']], -1)
        x = torch.cat([batch['covariates'], observed, F.one_hot(batch['evidence'], len(EVIDENCE)).float(), F.one_hot(batch['absence'], len(ABSENCE)).float(),
                       self.reconcile_embedding(batch['reconcile_code'])[:, None].expand(-1, MAX_SLOTS, -1),
                       self.crown_class_embedding(batch['crown_class'].long().clamp(0, 5)) * batch['has_crown_class'][..., None],
                       batch['damage'], batch['has_damage'][..., None], (batch['broken_top'] * batch['has_broken_top'])[..., None], batch['has_broken_top'][..., None],
                       F.one_hot(batch['cull_class'], 3).float() * batch['has_cull_class'][..., None], batch['has_cull_class'][..., None]], -1)
        h = self.encoder_input(x)
        if self.subplot_level: h = h + self.encoder_subplot(batch)
        states = self.encoder(torch.cat([self.encoder_statics(batch)[:, None], h], 1), src_key_padding_mask=padding(batch, with_token=True))
        self.tree_state, self.slot_states = states[:, 0], states[:, 1:]
        mean, log_var = self.encoder_head(self.tree_state).chunk(2, -1)
        if self.prior_frame:                  # D101: the proposal lives in the prior's coordinates (am. 2: z = mean + sd x u keeps its gradient to the prior's parameters)
            prior_mean, prior_log_var = self.prior(batch)
            self.frame = prior_mean, torch.exp(0.5 * prior_log_var)
        return mean, self.limit(log_var, -8, 4)

    def prior(self, batch):
        """-> mean, log variance [trees, LATENT_DIM] of p(z | statics); the age latent is N(0, 1) exactly. With fixed_prior (D109) every
        dimension is: the statics reach the model through the decoder alone"""
        if self.fixed_prior:
            zero = batch['valid'].new_zeros(batch['valid'].shape[0], LATENT_DIM)
            return zero, zero.clone()
        mean, log_var = self.prior_head(self.prior_statics(batch)).chunk(2, -1)
        log_var = self.limit(log_var, -6, 3)
        if not self.age: return mean, log_var
        keep = torch.ones_like(mean)
        keep[..., 0] = 0.0
        return mean * keep, log_var * keep

    def sample_latent(self, mean, log_var, K):
        """K draws from q and their log density: z [K, trees, LATENT_DIM], [K, trees]. With the prior's frame (D101) the Gaussian and the
        flow draw a standardised latent u and z = prior mean + prior sd x u, so the flow's box is in prior sds around the prior's mean.
        The frame keeps its gradient (am. 2), as in the JAX model that trains."""
        e = mean + torch.exp(0.5 * log_var) * torch.randn(K, *mean.shape, device=mean.device)
        u, log_q = e, gaussian_log_density(e, mean, log_var)
        if self.q_family == 'flow':
            rest, log_det = self.flow(e[..., self.n_gaussian:], self.tree_state)
            u, log_q = torch.cat([e[..., :self.n_gaussian], rest], -1), log_q - log_det
        if not self.prior_frame: return u, log_q
        centre, scale = self.frame
        return centre + scale * u, log_q - torch.log(scale).sum(-1)

    def log_q(self, z, mean, log_var, detach=False):
        """log q(z | x) [K, trees]. detach: q's parameters held fixed while z keeps its path (the DReG density)"""
        context, change = self.tree_state, 0.0
        if self.prior_frame:                  # back to the standardised latent
            centre, scale = self.frame
            z, change = (z - centre) / scale, -torch.log(scale).sum(-1)
        if detach: mean, log_var, context = mean.detach(), log_var.detach(), context.detach()
        if self.q_family != 'flow': return gaussian_log_density(z, mean, log_var) + change
        if detach: rest, log_det = functional_call(self.flow, {k: v.detach() for k, v in self.flow.named_parameters()}, (z[..., self.n_gaussian:], context), dict(inverse=True))
        else: rest, log_det = self.flow(z[..., self.n_gaussian:], context, inverse=True)
        return gaussian_log_density(torch.cat([z[..., :self.n_gaussian], rest], -1), mean, log_var) + log_det + change

    def decoder_latent_part(self, z):
        """z as the decoder (and the disturbance posterior) may read it: without the age latent"""
        if not self.age: return z
        z = z.clone()
        z[..., 0] = 0.0
        return z

    def disturbance_posterior(self, z, batch, detach=False):
        """D96: q(a_t | x): mean, log variance [K, trees, slots]"""
        K, states, net = z.shape[0], self.slot_states, self.disturbance.posterior
        x = torch.cat([(states.detach() if detach else states)[None].expand(K, -1, -1, -1), self.decoder_latent_part(z)[:, :, None].expand(-1, -1, MAX_SLOTS, -1),
                       batch['event_features'][None].expand(K, -1, -1, -1)], -1)
        out = functional_call(net, {k: v.detach() for k, v in net.named_parameters()}, (x,)) if detach else net(x)
        return out[..., 0], self.limit(out[..., 1], -8, 2)

    def effect_posterior(self, detach=False):
        """D97 / D98: q(tree effects | x): mean, log variance [trees, n_effects]"""
        net, state = self.growth.effect_posterior, self.tree_state
        out = functional_call(net, {k: v.detach() for k, v in net.named_parameters()}, (state.detach(),)) if detach else net(state)
        return out[..., :self.n_effects], self.limit(out[..., self.n_effects:], -8, 2)

    # ---- the decoder

    def decode(self, z, batch, severity=None, effects=None):
        """severity [K, trees, slots] (D96) of the interval ending at each slot; None: no tree is disturbed. effects [K, trees, n_effects]
        (D97 / D98); None: 0, the population's path."""
        if self.cached: return self.cached['decoded']
        K, n = z.shape[:2]
        if self.n_effects and effects is None: effects = torch.zeros(K, n, self.n_effects, device=z.device)
        if self.disturbance is not None: severity = (torch.zeros(K, n, MAX_SLOTS, device=z.device) if severity is None else severity) * Disturbance.intervals(batch)[None]
        token = self.prior_statics(batch)
        h = self.decoder_covariates(batch['covariates'])[None] + self.decoder_latent(self.decoder_latent_part(z))[:, :, None] + token[None, :, None]
        subplot = self.decoder_subplot(batch) if self.subplot_level else None
        if subplot is not None: h = h + subplot[None]
        pad = padding(batch)[None].expand(K, -1, -1).reshape(K * n, MAX_SLOTS)
        state = self.decoder(h.reshape(K * n, MAX_SLOTS, self.width), src_key_padding_mask=pad).reshape(K, n, MAX_SLOTS, self.width)
        head = self.decoder_head(state)
        seen = dict(batch, subplot_level=subplot) if self.growth.reads_subplot and subplot is not None else batch      # D103 am. 1
        paths = self.growth.paths(state, head, seen, token, severity, effects)
        dia, ht, dia_scale = paths if self.growth.own_reading else (*paths, None)
        n_damage = len(DAMAGE_GROUPS)
        end, damage, broken_top = head[..., 2:5], head[..., 11:11 + n_damage], head[..., 11 + n_damage]
        if self.disturbance is not None:      # a disturbed tree is more likely to die or be cut in the interval, and to show damage or a broken top
            effect = F.softplus(self.disturbance.effects)
            end = end + torch.stack([torch.zeros_like(severity), effect[0] * severity, effect[1] * severity], -1)
            damage, broken_top = damage + effect[2:2 + n_damage] * severity[..., None], broken_top + effect[2 + n_damage] * severity
        return Decoded(dia, ht, torch.log_softmax(end, -1), torch.sigmoid(head[..., 5]), head[..., 6:11], damage, broken_top, head[..., 12 + n_damage:15 + n_damage], dia_scale)

    # ---- age (D70): one birth date per tree

    def ages(self, z, batch):
        """total age [K, trees, slots] at every visit: positive at the age slot, elapsed years added exactly elsewhere (negative before birth)"""
        mean, sd = batch['age_prior_mean'] + batch['age_prior_shift'], batch['age_prior_sd'] * batch['age_prior_sd_factor']
        at_age_slot = torch.exp((mean[None] + sd[None] * age_scale(z[..., 0], batch)).clamp(max=7.0))
        year = batch['covariates'][..., YEAR_CHANNEL] * 20.0
        return at_age_slot[..., None] + (year - year.gather(1, batch['age_slot'][:, None]))[None]

    def breast_height_age(self, z, batch):
        """years since reaching breast height [K, trees, slots]; negative before it"""
        return self.ages(z, batch) - batch['years_to_breast_height'][None, :, None]

    # ---- the joint density

    def _height_log_density(self, log_ht, batch):
        if self.height != 't': return normal_log_density(batch['log_ht'][None], log_ht, self.log_sd_ht)
        log_scale = self.log_sd_ht_method[batch['height_method']][None]                # D74: Student-t, scale by height method
        residual, df = (batch['log_ht'][None] - log_ht) / torch.exp(log_scale), HEIGHT_T_DF
        return (math.lgamma((df + 1) / 2) - math.lgamma(df / 2) - 0.5 * math.log(df * math.pi)) - log_scale - (df + 1) / 2 * torch.log1p(residual ** 2 / df)

    def _log_unrecorded(self, at_limit, sampled_share, log_born, batch):
        """log P(no record) at a sampled slot: 1 - p_sampled x P(past breast height) x P(at the tally limit) (D72)"""
        if 'repeat_miss_rate' in batch: sampled_share = sampled_share * repeated_miss_keep(sampled_share, log_born, at_limit, batch)   # D85
        if not self.age:
            share = sampled_share.clamp(1e-6, 1 - 1e-6)                                # both branches finite, for the gradients
            return torch.where(sampled_share >= 1, F.logsigmoid(-at_limit), torch.logaddexp(torch.log(share) + F.logsigmoid(-at_limit), torch.log1p(-share)))
        log_present = torch.log(sampled_share.clamp(1e-6, 1.0)) + log_born
        return torch.logaddexp(torch.log((-torch.expm1(log_present)).clamp(min=1e-12)), log_present + F.logsigmoid(-at_limit))

    def joint(self, batch, K, dreg=False, z=None, log_q_z=None):
        """K importance draws per tree -> dict: log_weight [K, trees]; log_end_posterior [K, trees, slots + 1, 2] over the end slot (the last
        index: alive through the span) and the cause (death, cut); the paths dia, ht [K, trees, slots]; exists (the probability of the
        existence step); born; z; with the latents of the form: disturbance, severity, effects. dreg: also log_weight_dreg, the weights
        with the proposal's parameters held fixed. z given: those draws are scored (the age grid), with log_q_z their log density."""
        q_mean, q_log_var = self.encode(batch)
        p_mean, p_log_var = self.prior(batch)
        if z is None: z, log_q_z = self.sample_latent(q_mean, q_log_var, K)
        elif log_q_z is None: log_q_z = self.log_q(z, q_mean, q_log_var)
        token = self.prior_statics(batch)

        disturbance, severity, log_p_disturbance, log_q_disturbance = None, None, 0.0, 0.0
        if self.disturbance is not None:      # a_t ~ q, scored against N(background + weights . events, 1); severity = clip(a, 0, 1)
            intervals = Disturbance.intervals(batch)[None]
            if self.cached and 'disturbance' in self.cached: disturbance, mean_a, log_var_a = self.cached['disturbance']
            else:
                mean_a, log_var_a = self.disturbance_posterior(z, batch)
                disturbance = mean_a + torch.exp(0.5 * log_var_a) * torch.randn_like(mean_a)
            scored = lambda mean, log_var: ((-0.5 * (disturbance - mean) ** 2 / torch.exp(log_var) - 0.5 * log_var - LOG_SQRT_2PI) * intervals).sum(-1)
            log_p_disturbance = ((-0.5 * (disturbance - self.disturbance.prior_mean(token, batch)[None]) ** 2 - LOG_SQRT_2PI) * intervals).sum(-1)
            log_q_disturbance = scored(mean_a, log_var_a)
            severity = disturbance.clamp(0.0, 1.0) * intervals
        effects, log_p_effects, log_q_effects = None, 0.0, 0.0
        if self.n_effects:                    # the tree effects ~ q, scored against N(0, 1)
            if self.cached and 'effects' in self.cached: effects, mean_r, log_var_r = self.cached['effects']
            else:
                mean_r, log_var_r = self.effect_posterior()
                effects = mean_r[None] + torch.exp(0.5 * log_var_r)[None] * torch.randn(K, *mean_r.shape, device=mean_r.device)
            log_p_effects = (-0.5 * effects ** 2 - LOG_SQRT_2PI).sum(-1)
            log_q_effects = gaussian_log_density(effects, mean_r[None], log_var_r[None])

        d = self.decode(z, batch, severity, effects)
        slots = torch.arange(MAX_SLOTS, device=z.device)
        valid, recorded, evidence, absence = batch['valid'][None], batch['recorded'][None], batch['evidence'][None], batch['absence'][None]
        log_dia, log_ht = torch.log(d.dia.clamp(min=1e-3)), torch.log(d.ht.clamp(min=1.0))

        # existence: at the smallest tally level, and (age) past breast height
        at_existence = EXISTENCE_STEEPNESS * (log_dia - batch['log_existence_limit'][None])
        log_exists, log_absent = F.logsigmoid(at_existence), F.logsigmoid(-at_existence)
        born, log_born = torch.ones_like(log_exists, dtype=torch.bool), torch.zeros_like(log_exists)
        if self.age:
            since_breast_height = self.breast_height_age(z, batch)
            born, log_born = since_breast_height > 0, F.logsigmoid(BIRTH_STEEPNESS * since_breast_height)
            log_exists = log_exists + log_born
            log_absent = torch.log(-torch.expm1(log_exists.clamp(max=-1e-6)))

        # a slot at which the tree is alive: its measurements, its existence label, the tally rule
        if d.dia_scale is None:               # FIA's tolerance and the learned discrepancy, on log DIA
            dia_sd = 0.5 * torch.log(torch.exp(2 * dia_log_sd(batch['log_dia'])) + torch.exp(2 * self.log_sd_dia))
            measured_dia = normal_log_density(batch['log_dia'][None], log_dia, dia_sd[None])
        else: measured_dia = self.growth.reading_log_density(batch['log_dia'][None], d.dia, d.dia_scale)   # D103: the form's own error
        measured = measured_dia * batch['has_dia'][None] + self._height_log_density(log_ht, batch) * batch['has_ht'][None]
        error = LABEL_ERROR_MAX * torch.sigmoid(self.label_error)
        log_error, log_correct = torch.log(error), torch.log(1 - error)
        label = lambda name: evidence == EVIDENCE[name]
        zero = torch.zeros_like(log_exists)
        labelled_alive = torch.where(label('true_hard'), log_exists,
                         torch.where(label('false_hard'), log_absent,
                         torch.where(label('true_soft'), torch.logaddexp(log_exists + log_correct, log_absent + log_error),
                         torch.where(label('false_soft'), torch.logaddexp(log_absent + log_correct, log_exists + log_error), zero))))
        labelled_gone = torch.where(label('true_hard'), torch.full_like(log_exists, IMPOSSIBLE),
                        torch.where(label('true_soft'), log_error + zero, torch.where(label('false_soft'), log_correct + zero, zero))) + recorded * IMPOSSIBLE
        tally = zero
        if self.censor == 'known':            # FIA's design rule, no learned parameter
            at_limit = EXISTENCE_STEEPNESS * (log_dia - batch['log_tally_limit'][None])
            after_last = slots[None] > batch['last_record'][:, None]
            above_existence = ((batch['log_tally_limit'] > batch['log_existence_limit'] + 1e-6) | after_last)[None]   # at the microplot level the soft FALSE label carries it
            unrecorded = (1 - recorded) * batch['sampled'][None]
            sampled_share = (batch['sampled_share'] * batch['miss_keep'] if 'miss_keep' in batch else batch['sampled_share'])[None].expand_as(at_limit)   # D76
            log_unrecorded = self._log_unrecorded(at_limit, sampled_share, log_born, batch)
            mode = lambda name: absence == ABSENCE[name]
            tally = (recorded * F.logsigmoid(at_limit)                                                    # tallied: at or above the limit
                     + unrecorded * torch.where(mode('cutoff') & above_existence, log_unrecorded, zero)   # not tallied: below it, if the spot was sampled
                     + unrecorded * torch.where(mode('missed'), F.logsigmoid(at_limit), zero)             # missed: at or above
                     + unrecorded * torch.where(mode('interval'), F.logsigmoid(-at_limit), zero))         # a benchmark interval: below
        alive, gone = (measured + labelled_alive + tally) * valid, labelled_gone * valid

        # the end e (alive at every slot before e, gone from e on) and its cause, summed out
        pad = torch.zeros_like(alive[..., :1])
        before, after = torch.cat([pad, torch.cumsum(alive, -1)], -1), torch.cat([pad, torch.cumsum(gone, -1)], -1)
        log_evidence_by_end = before + (after[..., -1:] - after)                                          # [K, trees, slots + 1]
        last_record, n_slots = batch['last_record'][None, :, None], batch['valid'].sum(1).long()[None, :, None]
        with torch.no_grad():                                                                            # at risk from the first slot at which the tree exists
            exists_now = (at_existence > 0) & (valid > 0) & born
            first_record = batch['first_record'][None].expand(K, -1)
            at_risk_from = torch.minimum(torch.where(exists_now.any(-1), torch.argmax(exists_now.float(), -1), first_record), first_record)[..., None]
        log_survive, log_die, log_cut = d.log_end[..., 0], d.log_end[..., 1], d.log_end[..., 2]
        survived = torch.cumsum(log_survive * ((slots[None, None] > at_risk_from).float() * batch['valid'][None]), -1)
        survived_before = torch.cat([pad, survived[..., :-1]], -1)
        can_end = (slots[None, None] > last_record) & (slots[None, None] < n_slots)
        moved = (batch['moved'] == 1)[None, :, None]
        impossible = torch.full_like(log_die, IMPOSSIBLE)
        ends_dead = torch.where(can_end, survived_before + torch.where(moved, torch.zeros_like(log_die), log_die), impossible)
        ends_cut = torch.where(can_end & ~moved, survived_before + log_cut, impossible)
        alive_through = survived.gather(-1, (n_slots - 1).clamp(min=0).expand(K, -1, 1))
        log_end_prior = torch.stack([torch.cat([ends_dead, alive_through], -1), torch.cat([ends_cut, torch.full_like(alive_through, IMPOSSIBLE)], -1)], -1)
        known_cause = (batch['has_end'] == 1) & (batch['moved'] == 0)
        other_cause = torch.zeros(1, batch['valid'].shape[0], 1, 2, device=z.device)
        other_cause[0, known_cause, 0, 1 - batch['end_cause'][known_cause]] = IMPOSSIBLE
        log_end_prior = log_end_prior + other_cause * (torch.arange(MAX_SLOTS + 1, device=z.device)[None, None] < MAX_SLOTS)[..., None].float()
        log_joint_end = log_end_prior + log_evidence_by_end[..., None]
        log_p_x = torch.logsumexp(log_joint_end.reshape(K, log_joint_end.shape[1], -1), -1)

        # crown, damage, broken top and cull class at visible records
        expand = lambda x: x[None, ..., None].expand(K, -1, -1, 1)
        binary = lambda logits, target: -F.binary_cross_entropy_with_logits(logits, target[None].expand_as(logits), reduction='none')
        log_p_records = ((normal_log_density(batch['crown_ratio'][None], d.crown_ratio, self.log_sd_crown_ratio) * batch['has_crown_ratio'][None]).sum(-1)
                         + (torch.log_softmax(d.crown_class, -1).gather(-1, expand(batch['crown_class'].long().clamp(1, 5) - 1))[..., 0] * batch['has_crown_class'][None]).sum(-1)
                         + (binary(d.damage, batch['damage']).sum(-1) * batch['has_damage'][None]).sum(-1)
                         + (binary(d.broken_top, batch['broken_top']) * batch['has_broken_top'][None]).sum(-1)
                         + (torch.log_softmax(d.cull_class, -1).gather(-1, expand(batch['cull_class']))[..., 0] * batch['has_cull_class'][None]).sum(-1))
        log_p_z = gaussian_log_density(z, p_mean, p_log_var)
        log_p_anchors = 0.0
        if self.age and 'has_anchor' in batch:     # D74: measured breast-height ages of linked site trees
            residual = (batch['log_anchor_age'][None] - torch.log(self.breast_height_age(z, batch).clamp(min=0.1))) / ANCHOR_SD
            log_p_anchors = ((-0.5 * residual ** 2 - math.log(ANCHOR_SD) - LOG_SQRT_2PI) * batch['has_anchor'][None]).sum(-1)

        model_side = log_p_x + log_p_records + log_p_z
        out = dict(log_weight=model_side - log_q_z + log_p_anchors + log_p_disturbance - log_q_disturbance + log_p_effects - log_q_effects,
                   log_end_posterior=log_joint_end - log_p_x[..., None, None], dia=d.dia, ht=d.ht, exists=torch.exp(log_exists), log_sd_dia=self.log_sd_dia, z=z, born=born)
        if self.disturbance is not None: out.update(severity=severity, disturbance=disturbance)
        if d.dia_scale is not None: out.update(dia_scale=d.dia_scale)
        if self.n_effects: out.update(effects=effects)
        if dreg:                              # the same weights with every proposal's parameters (and the states they read) held fixed; the draws keep their paths
            log_q_disturbance_fixed = scored(*self.disturbance_posterior(z, batch, detach=True)) if self.disturbance is not None else 0.0
            log_q_effects_fixed = 0.0
            if self.n_effects:
                mean_r, log_var_r = self.effect_posterior(detach=True)
                log_q_effects_fixed = gaussian_log_density(effects, mean_r[None], log_var_r[None])
            out['log_weight_dreg'] = (model_side - self.log_q(z, q_mean, q_log_var, detach=True) + log_p_anchors + log_p_disturbance - log_q_disturbance_fixed
                                      + log_p_effects - log_q_effects_fixed)
        return out


# ---- making and loading models

def vocabulary_sizes(vocabulary):
    return (len(vocabulary['spgrpcd']), len(vocabulary['epa_l3']), len(vocabulary['major_spgrpcd']), len(vocabulary['fortypcd']) + 1, len(vocabulary['spcd']))


def architecture_off_default(architecture):
    """D82: the architecture to record: None for the default, so default models and their records are those of before D82"""
    full = {**ARCHITECTURE_DEFAULT, **(architecture or {})}
    return None if full == ARCHITECTURE_DEFAULT else full


def make_model(vocabulary, age=True, q='gauss', flow=None, height='gauss', arch=None, censor='known', growth='flex', prior_frame=False, soft_limits=False, fixed_prior=False):
    """a model for a vocabulary; the vocabulary's frame rules decide its optional inputs. model.config is what a checkpoint saves."""
    model = TreeModel(vocabulary_sizes(vocabulary), frame_rules(vocabulary), age=age, q=q, flow_config=flow, height=height, architecture=arch, censor=censor, growth=growth,
                      prior_frame=prior_frame, soft_limits=soft_limits, fixed_prior=fixed_prior)
    model.vocabulary = vocabulary
    model.config = dict(censor=censor, growth=growth, noise=False, prior_ctx=False, age=age, q=q, height=height,
                        **({'flow': {**FLOW_DEFAULT, **(flow or {})}} if q == 'flow' else {}), **({'arch': architecture_off_default(arch)} if architecture_off_default(arch) else {}),
                        **({'prior_frame': True} if prior_frame else {}), **({'soft_limits': True} if soft_limits else {}),      # D101: recorded only when on
                        **({'fixed_prior': True} if fixed_prior else {}))                                                       # D109: the same
    return model


def model_from_config(vocabulary, config):
    """rebuild a saved model's architecture; checkpoints from before D73 have no 'q' and are Gaussian"""
    return make_model(vocabulary, age=config['age'], q=config.get('q', 'gauss'), flow=config.get('flow'), height=config.get('height', 'gauss'),
                      arch=config.get('arch'), censor=config.get('censor', 'known'), growth=config.get('growth', 'flex'),
                      prior_frame=config.get('prior_frame', False), soft_limits=config.get('soft_limits', False), fixed_prior=config.get('fixed_prior', False))
