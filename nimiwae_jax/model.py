"""The D70 joint model in Flax NNX: an `encoder` subtree (the proposal q) and a `generative` subtree (prior, decoder, likelihood scales).

The split is the gradient split of the PyTorch training loop: the generative side learns from the IWAE bound, the encoder side from the DReG
surrogate (Tucker et al. 2018, arXiv 1810.04152). With the two subtrees separate, train.py routes the two gradients by subtree.

Every function here mirrors a method of nimiwae56.NIMIWAE56 / nimiwae70.NIMIWAE70 for the configuration the cross-validation trains:
censor 'known', growth 'flex', no process noise, static prior; D85 (lower age tail, correlated crew misses), D90 (neighbour-fate channels) and
D91 stage A (the subplot level, Level2) included. Shapes: n trees, T = 8 slots, K samples of z, DZ = 16 latent dimensions,
D_MODEL = 64. A batch `B` is the dict nimiwae70.build produces, as jnp arrays."""
import math
import jax, jax.numpy as jnp
from flax import nnx

import nimiwae56 as M, nimiwae70 as A
from nimiwae56 import T_MAX, DZ, D_MODEL, KAPPA, NEG, RHO_MAX, EV, MODE, DMG_GROUPS, NCOV, NSUMM, NDQ, NQ, NB_F, COV, CFC_M, NEVF, G_M0, CEIL, DIST, NSB, CEIL_LO, CEIL_HI, CEIL_S, HIER, H_S, H_LAM, H_PHI, H_SIG, H_SH, H_A, H_M, H_F, H_STATE, H_AL, H_BE
from .flow import CondFlow, rq_spline, D_ID

C2 = 0.5 * math.log(2 * math.pi)
gelu = lambda x: jax.nn.gelu(x, approximate=False)           # torch.nn.GELU default


def log_normal(x, mean, logvar):
    """sum over the last axis of log N(x; mean, exp(logvar))"""
    return (-0.5 * (x - mean) ** 2 / jnp.exp(logvar) - 0.5 * logvar - C2).sum(-1)


# ---------------------------------------------------------------------------------------------------------------------- building blocks
def cs_step(Dp, A_, k, sp_, dt):
    """nimiwae56.cs_step (D97): one step along a species curve S (a monotone spline of [0, 1] onto itself): v = S^-1(D / A), the clock
    advances v' = 1 - (1 - v) exp(-k dt), D' = A S(v')"""
    uw, uh, ud = sp_
    u = jnp.clip(Dp / A_, 1e-6, 1 - 1e-6); v = (rq_spline(2 * u - 1, uw, uh, ud, True, 1.0)[0] + 1) / 2
    v2 = jnp.clip(v + (1 - v) * (-jnp.expm1(-k * dt)), 1e-6, 1 - 1e-6)
    return jnp.maximum(A_ * (rq_spline(2 * v2 - 1, uw, uh, ud, False, 1.0)[0] + 1) / 2, Dp)


def cr_step(Dp, A_, k, p, dt):
    """nimiwae56.cr_step (D92): one Chapman-Richards step in state form, u = (D / A)^(1/p), u(t + dt) = 1 - (1 - u(t)) exp(-k dt), D = A u^p"""
    u = jnp.clip(Dp / A_, 1e-6, 1 - 1e-6) ** (1.0 / p)
    return jnp.maximum(A_ * (u + (1 - u) * (-jnp.expm1(-k * dt))) ** p, Dp)       # the stable form and the exact floor, as nimiwae56.cr_step


class EncoderLayer(nnx.Module):
    """torch.nn.TransformerEncoderLayer(d, 4 heads, ff 2d, dropout 0, batch_first, norm_first=True, activation relu):
    x + SelfAttention(LayerNorm(x)), then x + FF(LayerNorm(x))."""

    def __init__(self, d: int, heads: int, *, rngs: nnx.Rngs):
        self.norm1 = nnx.LayerNorm(d, epsilon=1e-5, rngs=rngs)       # torch LayerNorm eps
        self.attn = nnx.MultiHeadAttention(heads, d, d, d, decode=False, rngs=rngs)
        self.norm2 = nnx.LayerNorm(d, epsilon=1e-5, rngs=rngs)
        self.ff1 = nnx.Linear(d, 2 * d, rngs=rngs)
        self.ff2 = nnx.Linear(2 * d, d, rngs=rngs)

    def __call__(self, x, keep):
        """x [N, L, d]; keep [N, L] True for real positions (torch's key_padding_mask is its negation)"""
        mask = keep[:, None, None, :]                                 # [N, heads, q, k]: every query may attend to every kept key
        x = x + self.attn(self.norm1(x), mask=mask, deterministic=True)
        return x + self.ff2(jax.nn.relu(self.ff1(self.norm2(x))))


class Transformer(nnx.Module):
    """nimiwae56.tenc: two pre-norm encoder layers, no final norm"""

    def __init__(self, d: int = D_MODEL, layers: int = 2, heads: int = 4, *, rngs: nnx.Rngs):
        self.layers = nnx.List([EncoderLayer(d, heads, rngs=rngs) for _ in range(layers)])

    def __call__(self, x, keep):
        for layer in self.layers: x = layer(x, keep)
        return x


class Level2(nnx.Module):
    """nimiwae56.Level2 (D91 stage A): per tree, a state per visit from the pooled records of the OTHER trees on its subplot at that visit.
    R [1 + records, len(NB_F)] is the context's record table (row 0 = padding); B['nbi'] [n, T, M] indexes it (0 = none)."""

    def __init__(self, ncov: int, plot: bool = False, *, rngs: nnx.Rngs):
        self.plot = plot                                                    # D93: also the records of the plot's other subplots; R is then (R, PV, species)
        self.phi0 = nnx.Linear(len(NB_F), D_MODEL, rngs=rngs); self.phi1 = nnx.Linear(D_MODEL, D_MODEL, rngs=rngs)
        self.inp = nnx.Linear(D_MODEL + 2 + ncov + ((D_MODEL + 2) if plot else 0), D_MODEL, rngs=rngs)
        if plot: self.phip0 = nnx.Linear(len(NB_F) + 1, D_MODEL, rngs=rngs); self.phip1 = nnx.Linear(D_MODEL, D_MODEL, rngs=rngs)
        self.tr = Transformer(layers=1, rngs=rngs)
        self.out = nnx.Linear(D_MODEL, D_MODEL, rngs=rngs)

    def __call__(self, B, R):
        if self.plot: R, PV, SPC = R
        i = B['nbi']; m = (i > 0).astype(jnp.float32)[..., None]            # [n, T, M, 1]
        e = self.phi1(gelu(self.phi0(R[i])))                                # every neighbour record embedded
        cnt = m.sum(2); mean = (e * m).sum(2) / jnp.maximum(cnt, 1.0)       # mean over the records present
        feats = [mean, B['nbc'][..., None], (cnt > 0).astype(jnp.float32), B['cov']]
        if self.plot:                                                       # D93 (nimiwae56.Level2): the other subplots' records with "same species as this tree"
            j = PV[B['pvi']]; mp = (j > 0).astype(jnp.float32)[..., None]
            same = (SPC[j] == B['spcd_raw'][:, None, None]).astype(jnp.float32)[..., None] * mp
            ep = self.phip1(gelu(self.phip0(jnp.concatenate([R[j], same], -1)))); cp = mp.sum(2)
            feats += [(ep * mp).sum(2) / jnp.maximum(cp, 1.0), B['pvc'][..., None], (cp > 0).astype(jnp.float32)]
        x = self.inp(jnp.concatenate(feats, -1))
        return self.out(self.tr(x, B['v'] > 0.5))


class Static(nnx.Module):
    """nimiwae70.Static70: per-tree statics -> a 64-d tree token. Embeddings of species, ecoregion, groups, forest type, site and physiographic
    classes, then the numeric statics and soil; the encoder's version adds the (coupled) age prior and the tree's record summaries."""

    def __init__(self, vocab_sizes, use_summ: bool, use_af: bool, *, rngs: nnx.Rngs):
        nsp, nl3, nmaj, nfty, nspc = vocab_sizes
        dims = [(nsp + 1, 8), (nl3 + 1, 4), (nmaj + 1, 2), (nfty + 1, 4), (8, 3), (50, 3), (nspc + 1, 8)]
        self.emb = nnx.List([nnx.Embed(n, f, rngs=rngs) for n, f in dims])
        self.use_summ, self.use_af = use_summ, use_af
        n_in = sum(f for _, f in dims) + 9 + A.NSOIL + (2 if use_af else 0) + (NSUMM if use_summ else 0)
        self.out = nnx.Linear(n_in, D_MODEL, rngs=rngs)

    def __call__(self, B):
        ids = ('sp', 'l3', 'maj', 'fty', 'scl', 'phy', 'spc')
        x = [e(B[k]) for e, k in zip(self.emb, ids)] + [B['snum'], B['soil']]
        if self.use_af:                                               # D74: the prior the model uses (shift 0, factor 1 when uncalibrated)
            x.append(jnp.stack([B['af_mu'] + B['af_shift'] - A.AF_MU0, B['af_sd'] * B['af_sdf']], -1))
        if self.use_summ: x.append(B['summ'])                         # tree-own summaries: encoder only (D55 am. 4)
        return self.out(jnp.concatenate(x, -1))


# -------------------------------------------------------------------------------------------------------------------------- the encoder
class Encoder(nnx.Module):
    """q(z | x_obs, r, c): a bidirectional transformer over a tree token and every slot's inputs. Optionally (D73) the non-age dimensions go
    through a conditional spline flow on the tree token; z0 (age) stays a separate Gaussian, so the exact age grid keeps working."""

    def __init__(self, vocab_sizes, age: bool, qfam: str, flow_cfg, ncov: int = NCOV, pool: bool = False, plot: bool = False, dist: bool = False, nlat: int = 0, *, rngs: nnx.Rngs):
        self.st = Static(vocab_sizes, use_summ=True, use_af=age, rngs=rngs)
        self.dist = dist; self.nlat = nlat
        if nlat: self.c_net = nnx.Linear(D_MODEL, 2 * nlat, rngs=rngs)   # D97 / D98: q(tree effects | tree state): mean, log variance
        if dist: self.g_net0 = nnx.Linear(D_MODEL + DZ + NEVF, D_MODEL, rngs=rngs); self.g_net1 = nnx.Linear(D_MODEL, 2, rngs=rngs)   # D96: q(a_t | slot state, z, e_t)
        self.l2 = Level2(ncov, plot, rngs=rngs) if pool else None       # D91: the encoder's subplot level
        self.ercd = nnx.Embed(10, 4, rngs=rngs)                       # RECONCILECD of the tree's debut
        self.ecc = nnx.Embed(6, 3, rngs=rngs)                         # crown class at a visible record
        self.qin = nnx.Linear(ncov + NQ + 4 + 3 + NDQ, D_MODEL, rngs=rngs)
        self.tr = Transformer(rngs=rngs)
        self.qout = nnx.Linear(D_MODEL, 2 * DZ, rngs=rngs)
        self.qfam, self.f0 = qfam, (1 if age else 0)
        self.flow = CondFlow(DZ - self.f0, D_MODEL, **flow_cfg, rngs=rngs) if qfam == 'flow' else None

    def __call__(self, B, R=None):
        """-> mean, log variance [n, DZ] of the Gaussian, and the tree token [n, 64] (the flow's context). R: the D91 record table (pool models)"""
        n, T = B['v'].shape; ar = jnp.arange(T)[None]; f32 = lambda a: a.astype(jnp.float32)
        m = B['mD']; haslo = f32(B['mode'] == MODE['interval'])
        cc = self.ecc(jnp.clip(B['cc'].astype(jnp.int32), 0, 5)) * B['mcc'][..., None]
        x = jnp.concatenate([
            B['cov'],                                                 # known context: 28 channels (+ 12 neighbour fates, D90)
            jnp.stack([B['lD'] * m, m, B['lH'] * B['mH'], B['mH'], B['cr'], B['mcr'], B['mcc'], B['real'], B['psamp'], B['llim'], haslo,
                       jnp.maximum(B['llo'], -1) * haslo, f32(ar == B['f'][:, None]), f32(ar == B['l'][:, None]), B['v']], -1),
            jax.nn.one_hot(B['ev'], len(EV)), jax.nn.one_hot(B['mode'], len(MODE)),   # existence evidence and missingness mode
            jnp.broadcast_to(self.ercd(B['rcd'])[:, None], (n, T, 4)), cc,
            B['dmg'], B['m_dmg'][..., None], (B['brk'] * B['m_brk'])[..., None], B['m_brk'][..., None],   # damage, broken top
            jax.nn.one_hot(B['cl'], 3) * B['m_cl'][..., None], B['m_cl'][..., None]], -1)                    # cull class
        tok = self.st(B)[:, None]
        keep = jnp.concatenate([jnp.ones((n, 1), bool), B['v'] > 0.5], 1)  # the tree token is never padded
        h = self.qin(x)
        if self.l2 is not None: h = h + self.l2(B, R)
        oo = self.tr(jnp.concatenate([tok, h], 1), keep)
        mu, lv = jnp.split(self.qout(oo[:, 0]), 2, -1)
        return mu, jnp.clip(lv, -8, 4), oo[:, 0], oo[:, 1:]

    def qa(self, hs, z, B, net=None):
        """D96: q(a_t | x): hs [n, T, d] per-slot states, z [K, n, DZ] (z0 is not read) -> mean, log variance [K, n, T]. net: (g_net0, g_net1) to use
        instead of the model's own (the DReG density's copies without gradient)."""
        K, n = z.shape[:2]; n0, n1 = net or (self.g_net0, self.g_net1)
        if self.f0: z = z.at[..., 0].set(0.0)
        x = jnp.concatenate([jnp.broadcast_to(hs[None], (K,) + hs.shape), jnp.broadcast_to(z[:, :, None], (K, n, T_MAX, DZ)), jnp.broadcast_to(B['evf'][None], (K,) + B['evf'].shape)], -1)
        o = n1(gelu(n0(x))); return o[..., 0], jnp.clip(o[..., 1], -8, 2)

    def qr(self, hq, net=None):
        """D97: q(r | x): hq [n, d] the tree state -> mean, log variance [n, 2]"""
        o = (net or self.c_net)(hq); k = o.shape[-1] // 2; return o[..., :k], jnp.clip(o[..., k:], -8, 2)

    def log_qr_detached(self, r, hq):
        """D97: the DReG density of r: the posterior's weights and the tree state held fixed; r keeps its path"""
        sg = jax.lax.stop_gradient; gdef, state = nnx.split(self.c_net); mu, lv = self.qr(sg(hq), net=nnx.merge(gdef, jax.tree.map(sg, state)))
        return (-0.5 * (r - mu[None]) ** 2 / jnp.exp(lv)[None] - 0.5 * lv[None] - C2).sum(-1)

    def log_qa_detached(self, a, hs, z, B, iv):
        """D96: the DReG density of a: the posterior's weights and the slot states held fixed; a and z keep their paths"""
        sg = jax.lax.stop_gradient; nets = []
        for mod in (self.g_net0, self.g_net1):
            gdef, state = nnx.split(mod); nets.append(nnx.merge(gdef, jax.tree.map(sg, state)))
        mu, lv = self.qa(sg(hs), z, B, net=nets)
        return ((-0.5 * (a - mu) ** 2 / jnp.exp(lv) - 0.5 * lv - C2) * iv).sum(-1)

    def sample(self, mq, lq, c, eps):
        """K draws and their log density. eps [K, n, DZ] standard normal. Gaussian: z = e. Flow: z = (e_0, T(e_rest; c)), log q = log N(e) - log |dT/de|."""
        e = mq + jnp.exp(0.5 * lq) * eps
        if self.flow is None: return e, log_normal(e, mq, lq)
        zr, ld = self.flow(e[..., self.f0:], c)
        return jnp.concatenate([e[..., :self.f0], zr], -1), log_normal(e, mq, lq) - ld

    def log_q_detached(self, z, mq, lq, c):
        """The DReG density: log q(z) with every q parameter held fixed (Gaussian, context and flow weights) while z keeps its gradient path."""
        sg = jax.lax.stop_gradient; mq, lq, c = sg(mq), sg(lq), sg(c)
        if self.flow is None: return log_normal(z, mq, lq)
        gdef, state = nnx.split(self.flow)                            # a copy of the flow whose weights carry no gradient
        er, ld = nnx.merge(gdef, jax.tree.map(sg, state))(z[..., self.f0:], c, inverse=True)
        return log_normal(jnp.concatenate([z[..., :self.f0], er], -1), mq, lq) + ld


# ----------------------------------------------------------------------------------------------------------------------- the generative side
class Generative(nnx.Module):
    """p(z | statics) and p(x | z, c): the conditional prior, the decoder (never sees the tree's own records), and the likelihood's scales."""

    def __init__(self, vocab_sizes, age: bool, height: str, ncov: int = NCOV, pool: bool = False, growth: str = 'flex', plot: bool = False, *, rngs: nnx.Rngs):
        self.growth = growth                                             # D92: 'flex' | 'cr' (Chapman-Richards, state form) | 'cfc' | 'crx' (am. 3: persistent regime, one change point per interval)
        if growth == 'cfcx': self.evs = nnx.Linear(D_MODEL, 1, rngs=rngs)          # am. 5: the split per interval
        if growth == 'cftx': self.evs = nnx.Linear(D_MODEL, 1, rngs=rngs)          # am. 10: the split per interval
        self.dist = growth in DIST                                       # D96: a tree-level disturbance latent per interval
        self.ceil = growth in CEIL                                       # D97: one ceiling per tree for life
        self.hier = growth in HIER                                       # D98: a prior over trees
        if self.hier:
            self.h_c = nnx.Linear(D_MODEL + 8, D_MODEL, rngs=rngs); self.h_p = nnx.Linear(D_MODEL, 5, rngs=rngs); self.h_beta = nnx.Embed(vocab_sizes[4] + 1, 1, rngs=rngs)
            self.h_ev = nnx.Linear(D_MODEL + 6, (2 if growth == 'hir' else H_STATE) * NEVF, rngs=rngs)
            if growth == 'hir': self.h_b = nnx.Linear(D_MODEL, 2, rngs=rngs)
            else: self.h_x = nnx.Linear(D_MODEL, 3 * H_STATE, rngs=rngs); self.h_o = nnx.Linear(H_STATE, 1, rngs=rngs)
        if growth in ('cra', 'crk', 'csa', 'csk'): self.grk = nnx.Linear(D_MODEL, 2, rngs=rngs)
        if growth in ('cra', 'crk'): self.grp = nnx.Embed(vocab_sizes[4] + 1, 2, rngs=rngs)
        if growth in ('csa', 'csk'): self.cs_g = nnx.Param(jnp.zeros((2, 3 * NSB - 1))); self.cs_e = nnx.Embed(vocab_sizes[4] + 1, 2 * (3 * NSB - 1), rngs=rngs)
        if growth in ('cfa', 'cfk'):
            self.ct_x = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_f = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_h = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_o = nnx.Linear(CFC_M, 2, rngs=rngs)
        if growth in ('crk', 'cfk', 'csk'): self.evs = nnx.Linear(D_MODEL, 1, rngs=rngs)
        if self.ceil: self.c_m = nnx.Linear(D_MODEL + 2, 2, rngs=rngs); self.c_s = nnx.Linear(D_MODEL + 2, 2, rngs=rngs)   # the log ceiling's mean and spread from the non-tree inputs
        if self.dist: self.g_w = nnx.Linear(D_MODEL, NEVF, rngs=rngs); self.g_fx = nnx.Param(jnp.zeros((2 + len(DMG_GROUPS) + 1,)))   # the prior's weights; what g adds to die, cut | damage | broken
        if growth in ('crp', 'cre', 'crd'):                              # D95: Chapman-Richards, a regime kept until a recorded event (crp: for life)
            self.grk = nnx.Linear(D_MODEL, 2, rngs=rngs); self.gra = nnx.Linear(D_MODEL, 2, rngs=rngs); self.grp = nnx.Embed(vocab_sizes[4] + 1, 2, rngs=rngs)
        if growth in ('cfp', 'cfe', 'cfd'):                              # D95: the time-true cell, a regime kept until a recorded event (cfp: for life)
            self.ct_x = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_f = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_h = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_o = nnx.Linear(CFC_M, 2, rngs=rngs)
        if growth in ('cre', 'cfe', 'crd', 'cfd'): self.evs = nnx.Linear(D_MODEL, 1, rngs=rngs)   # the split of a flagged interval
        if growth in ('cft', 'cftx'):                                    # am. 8: a cell true to time
            self.ct_f = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_h = nnx.Linear(D_MODEL, CFC_M, rngs=rngs); self.ct_o = nnx.Linear(CFC_M, 2, rngs=rngs)
        if growth == 'crx':
            self.grk = nnx.Linear(D_MODEL, 2, rngs=rngs); self.gra = nnx.Linear(D_MODEL, 2, rngs=rngs); self.grp = nnx.Embed(vocab_sizes[4] + 1, 2, rngs=rngs)
            self.evs = nnx.Linear(D_MODEL, 1, rngs=rngs); self.evc = nnx.Linear(D_MODEL, 4, rngs=rngs)
        if growth == 'cr':
            self.grk = nnx.Linear(D_MODEL, 2, rngs=rngs); self.grp = nnx.Embed(vocab_sizes[4] + 1, 2, rngs=rngs)   # rate per year; log shape per species
        if growth in ('cfc', 'cfcx'):
            self.cf_b = nnx.Linear(CFC_M + D_MODEL, CFC_M, rngs=rngs); self.cf_f = nnx.Linear(CFC_M, CFC_M, rngs=rngs)
            self.cf_g = nnx.Linear(CFC_M, CFC_M, rngs=rngs); self.cf_h = nnx.Linear(CFC_M, CFC_M, rngs=rngs); self.cf_o = nnx.Linear(CFC_M, 2, rngs=rngs)
        self.st = Static(vocab_sizes, use_summ=False, use_af=False, rngs=rngs)   # prior / decoder token: no tree-own information (B10)
        self.l2 = Level2(ncov, plot, rngs=rngs) if pool else None       # D91: the decoder's subplot level (other trees' records only)
        self.prior0 = nnx.Linear(D_MODEL, D_MODEL, rngs=rngs); self.prior1 = nnx.Linear(D_MODEL, 2 * DZ, rngs=rngs)
        self.din = nnx.Linear(ncov, D_MODEL, rngs=rngs); self.dz = nnx.Linear(DZ, D_MODEL, rngs=rngs)
        self.tr = Transformer(rngs=rngs)
        nd = len(DMG_GROUPS)
        self.dout = nnx.Linear(D_MODEL, 2 + 3 + 1 + 5 + nd + 1 + 3, rngs=rngs)   # dD, dH | survive, die, cut | CR | CCLCD | damage | broken | cull
        self.lsdisc, self.lscr, self.lrho = nnx.Param(jnp.float32(-4.0)), nnx.Param(jnp.float32(-2.0)), nnx.Param(jnp.float32(-2.0))
        self.height = height
        if height == 't': self.lsHc = nnx.Param(jnp.full((2,), -2.0))  # D74: log HT scale per method (1 / null, 2-3)
        else: self.lsH = nnx.Param(jnp.float32(-2.0))
        self.age = age

    def hier_pop(self, B):
        """D98 (nimiwae56.hier_pop): what the population gives a tree, from the conditions, the crown class and the recorded events"""
        n = B['v'].shape[0]; cc = jnp.clip(B['cc'].astype(jnp.int32), 0, 5); mcc = B['mcc'] * B['v']; has = mcc.sum(1) > 0
        cc0 = jnp.take_along_axis(cc, jnp.argmax(mcc, 1)[:, None], 1)[:, 0] * has.astype(jnp.int32); seen, cur, ccev = jnp.zeros(n, bool), cc0, []
        for t in range(T_MAX):
            ccev.append(jnp.where(seen, cur, cc0)); m = mcc[:, t] > 0; cur = jnp.where(m, cc[:, t], cur); seen = seen | m
        ccev = jnp.stack(ccev, 1); sg = jax.nn.sigmoid
        can = jnp.nan_to_num(B['cov'][..., COV.index('can')]); mc = B['cov'][..., COV.index('mcan')] * B['v']; nc = mc.sum(1)
        phi = gelu(self.h_c(jnp.concatenate([self.st(B), ((can * mc).sum(1) / jnp.maximum(nc, 1.0))[:, None], (nc > 0).astype(jnp.float32)[:, None], jax.nn.one_hot(cc0, 6)], -1)))
        p = self.h_p(phi); P = dict(sf=H_S * sg(p[:, 0]), ph=H_PHI * sg(p[:, 1]), sig=H_SIG * sg(p[:, 2]), alpha=H_AL[0] + (H_AL[1] - H_AL[0]) * sg(p[:, 3]), sh=H_SH * sg(p[:, 4]), beta=H_BE * sg(self.h_beta(B['spc'])[:, 0]))
        raw = self.h_ev(jnp.concatenate([jnp.broadcast_to(phi[:, None], (n, T_MAX, D_MODEL)), jax.nn.one_hot(ccev, 6)], -1)); e = B['evf']
        if self.growth == 'hir':
            q = self.h_b(phi); P.update(b=jnp.exp(jnp.clip(q[:, 0], -9.0, 1.0)), lam=H_LAM * sg(q[:, 1]))
            P.update(a=H_A * jnp.tanh((raw[..., :NEVF] * e).sum(-1)), mm1=jnp.exp(H_M * jnp.tanh((raw[..., NEVF:] * e).sum(-1))) - 1)
        else:
            q = self.h_x(phi).reshape(n, 3, H_STATE); P.update(x0=jnp.tanh(q[:, 0]), h=jnp.tanh(q[:, 1]), f=H_F * sg(q[:, 2]))
            P.update(dl=jnp.tanh((raw.reshape(n, T_MAX, H_STATE, NEVF) * e[:, :, None]).sum(-1)))
        return P

    def ceil_A(self, B, r):
        """D97 (nimiwae56.ceil_prior / ceil_A): the ceilings [K, n, 2] at tree effects r, from the prior token and the stand's mean crown cover"""
        can = jnp.nan_to_num(B['cov'][..., COV.index('can')]); mc = B['cov'][..., COV.index('mcan')] * B['v']; nc = mc.sum(1)
        c = jnp.concatenate([self.st(B), ((can * mc).sum(1) / jnp.maximum(nc, 1.0))[:, None], (nc > 0).astype(jnp.float32)[:, None]], -1)
        lo, hi = math.log(CEIL_LO), math.log(CEIL_HI)                  # am. 5: anchored at the species' reference size; the adjustment and the spread bounded
        return jnp.exp((B['cref'] + lo + (hi - lo) * jax.nn.sigmoid(self.c_m(c)))[None] + (CEIL_S * jax.nn.sigmoid(self.c_s(c)))[None] * r)

    def g_prior(self, B):
        """D96: the prior mean of a [n, T]: the fixed background plus non-negative per-tree weights on the interval's recorded event features"""
        return G_M0 + (jax.nn.softplus(self.g_w(self.st(B)))[:, None] * B['evf']).sum(-1)

    def prior(self, B):
        """mean, log variance of p(z | statics); with age on, z0 ~ N(0, 1) exactly"""
        mu, lv = jnp.split(self.prior1(gelu(self.prior0(self.st(B)))), 2, -1); lv = jnp.clip(lv, -6, 3)
        if self.age:
            keep = jnp.ones(DZ).at[0].set(0.0); mu, lv = mu * keep, lv * keep
        return mu, lv

    def decode(self, z, B, R=None, g=None, r=None):
        """-> D, H [K, n, T] latent size paths (cumulative softplus increments), log hazards [K, n, T, 3], CR, CCLCD, damage, broken, cull logits"""
        K, n = z.shape[:2]
        if self.age: z = z.at[..., 0].set(0.0)                        # the decoder never reads z0: growth cannot be read as age
        h = self.din(B['cov'])[None] + self.dz(z)[:, :, None] + self.st(B)[None, :, None]
        if self.l2 is not None: h = h + self.l2(B, R)[None]
        keep = jnp.broadcast_to(B['v'][None] > 0.5, (K, n, T_MAX)).reshape(K * n, T_MAX)
        hh = self.tr(h.reshape(K * n, T_MAX, D_MODEL), keep).reshape(K, n, T_MAX, D_MODEL); o = self.dout(hh)
        nd = len(DMG_GROUPS); sp = jax.nn.softplus
        if self.dist:                                                  # D96: g [K, n, T], the severity of the interval ending at the slot; None: no tree is disturbed
            iv = B['v'].at[:, 0].set(0.0); g = (jnp.zeros((K, n, T_MAX)) if g is None else g) * iv[None]
        if self.ceil: Ac = self.ceil_A(B, jnp.zeros((K, n, 2)) if r is None else r)   # (not `A`: that is the nimiwae70 module here)
        if self.hier and r is None: r = jnp.zeros((K, n, 3))
        if self.growth == 'cr':                                        # D92: a closed-form step per visit toward a ceiling above the current size
            dt = jnp.maximum(B['cov'][..., COV.index('dt')] * 10.0, 0.0) * B['v']       # years; 0 on padding: the path holds
            kk = sp(self.grk(hh)); pp = jnp.exp(jnp.clip(self.grp(B['spc']), -1.0, 1.5))
            Ds, Hs = [sp(o[:, :, 0, 0])], [sp(o[:, :, 0, 1])]
            for t in range(1, T_MAX):
                Ds.append(cr_step(Ds[-1], Ds[-1] + sp(o[:, :, t, 0]) + 1e-3, kk[:, :, t, 0], pp[None, :, 0], dt[None, :, t]))
                Hs.append(cr_step(Hs[-1], Hs[-1] + sp(o[:, :, t, 1]) + 1e-3, kk[:, :, t, 1], pp[None, :, 1], dt[None, :, t]))
            D, H = jnp.stack(Ds, -1), jnp.stack(Hs, -1)
        elif self.growth == 'crx':                                     # D92 am. 3: the regime so far over s dt, the change, the new regime over (1 - s) dt (nimiwae56)
            dt = jnp.maximum(B['cov'][..., COV.index('dt')] * 10.0, 0.0) * B['v']
            lk, le = self.grk(hh[:, :, 0]), self.gra(hh[:, :, 0]); pp = jnp.exp(jnp.clip(self.grp(B['spc']), -1.0, 1.5))[None]
            sf = jax.nn.sigmoid(self.evs(hh)[..., 0]); ch = self.evc(hh) * B['v'][None, :, :, None]
            X0 = sp(o[:, :, 0, :2]); X = X0; Xs = [X0]
            for t in range(1, T_MAX):
                d1 = (sf[:, :, t] * dt[None, :, t])[..., None]; d2 = ((1 - sf[:, :, t]) * dt[None, :, t])[..., None]
                Xm = cr_step(X, jnp.maximum(X0 + jnp.exp(jnp.clip(le, -5.0, 6.0)), X + 1e-3), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d1)
                lk = lk + ch[:, :, t, :2]; le = le + ch[:, :, t, 2:]
                X = cr_step(Xm, jnp.maximum(X0 + jnp.exp(jnp.clip(le, -5.0, 6.0)), Xm + 1e-3), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d2); Xs.append(X)
            XX = jnp.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif self.growth == 'cfc':                                     # D92: x_t = sigma(-f dt) g + (1 - sigma(-f dt)) h; increments from x_t
            dt = jnp.maximum(B['cov'][..., COV.index('dt')], 0.0); x = jnp.zeros((K, n, CFC_M)); inc = []
            for t in range(T_MAX):
                bb = jnp.tanh(self.cf_b(jnp.concatenate([x, hh[:, :, t]], -1))); gate = jax.nn.sigmoid(-self.cf_f(bb) * dt[None, :, t, None])
                xn = gate * jnp.tanh(self.cf_g(bb)) + (1 - gate) * jnp.tanh(self.cf_h(bb))
                x = jnp.where(B['v'][None, :, t, None] > 0, xn, x); inc.append(sp(self.cf_o(x)))
            inc = jnp.stack(inc, 2); D = jnp.cumsum(inc[..., 0] * B['v'], -1); H = jnp.cumsum(inc[..., 1] * B['v'], -1)
        elif self.growth in ('crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd'):   # D95 (nimiwae56): a regime is kept until a recorded event (crp / cfp: for life); D96: until the tree is disturbed, then moved by the share g
            cr_, ev_, dd_ = self.growth in ('crp', 'cre', 'crd'), self.growth in ('cre', 'cfe'), self.dist
            dt = (jnp.maximum(B['cov'][..., COV.index('dt')], 0.0) * B['v'])[None, :, :, None] * (10.0 if cr_ else 1.0)
            e = (B['evt'][None, :, :, None] > 0) if ev_ else (g[..., None] > 0) if dd_ else jnp.zeros((1, n, T_MAX, 1), bool)
            sf = jax.nn.sigmoid(self.evs(hh)) if ev_ or dd_ else None
            gg = g[..., None] if dd_ else None
            X = sp(o[:, :, 0, :2]); Xs = [X]
            if cr_:
                lk_, le_ = self.grk(hh), self.gra(hh); lk, le, ref = lk_[:, :, 0], le_[:, :, 0], X
                pp = jnp.exp(jnp.clip(self.grp(B['spc']), -1.0, 1.5))[None]
            else:
                f_, h_ = sp(self.ct_f(hh)), jnp.tanh(self.ct_h(hh)); x, f, h = jnp.tanh(self.ct_x(hh[:, :, 0])), f_[:, :, 0], h_[:, :, 0]
                rate = lambda x_: sp(self.ct_o(x_))
            for t in range(1, T_MAX):
                et = e[:, :, t]; d1 = jnp.where(et, sf[:, :, t] * dt[:, :, t], dt[:, :, t]) if ev_ or dd_ else dt[:, :, t]; d2 = dt[:, :, t] - d1
                if cr_:
                    step = lambda X_, d_: cr_step(X_, jnp.maximum(ref + jnp.exp(jnp.clip(le, -5.0, 6.0)), X_ + 1e-3), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d_)
                    Xm = step(X, d1)
                    if dd_:                                             # toward this visit's regime by the share g
                        gt = gg[:, :, t]; ex = jnp.log(jnp.maximum(ref + jnp.exp(jnp.clip(le, -5.0, 6.0)), Xm + 1e-3) - Xm)
                        lk = jnp.where(et, lk + gt * (lk_[:, :, t] - lk), lk); le = jnp.where(et, ex + gt * (jnp.clip(le_[:, :, t], -5.0, 6.0) - ex), le); ref = jnp.where(et, Xm, ref)
                    else: lk = jnp.where(et, lk_[:, :, t], lk); le = jnp.where(et, le_[:, :, t], le); ref = jnp.where(et, Xm, ref)
                    step = lambda X_, d_: cr_step(X_, jnp.maximum(ref + jnp.exp(jnp.clip(le, -5.0, 6.0)), X_ + 1e-3), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d_)
                    X = step(Xm, d2)
                else:
                    def part(x_, d_, f=f, h=h):
                        xm = h + (x_ - h) * jnp.exp(-f * d_ / 2); xn = h + (x_ - h) * jnp.exp(-f * d_)
                        return d_ * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
                    g1, xm_ = part(x, d1)
                    if dd_: gt = gg[:, :, t]; f = jnp.where(et, f + gt * (f_[:, :, t] - f), f); h = jnp.where(et, h + gt * (h_[:, :, t] - h), h)
                    else: f = jnp.where(et, f_[:, :, t], f); h = jnp.where(et, h_[:, :, t], h)
                    g2, x = part(xm_, d2, f, h); X = X + g1 + g2
                Xs.append(X)
            XX = jnp.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif self.hier:                                                # D98 (nimiwae56): the population's rate plus the tree's capped effect; height follows the diameter
            P = self.hier_pop(B); ue, ve, we = r[..., 0], r[..., 1], r[..., 2]; relu = jax.nn.relu
            yr = B['cov'][..., COV.index('tyr')] * 20.0; tau = yr - yr[:, :1]; dt = jnp.maximum(B['cov'][..., COV.index('dt')], 0.0) * B['v'] * 10.0
            X = sp(o[:, :, 0, 0]); Ds = [X]; ki = jnp.exp(P['sig'][None] * ve); ph = P['ph'][None]
            if self.growth == 'hir':
                rho = jnp.maximum(P['b'][None] * (1 + P['sf'][None] * ue), 0.0); lam = P['lam'][None]; Sa = jnp.zeros_like(X); Sm = jnp.zeros_like(X)
                for t in range(1, T_MAX):
                    d, t0 = dt[None, :, t], tau[None, :, t - 1]
                    rate = lambda x_, Sa=Sa, Sm=Sm, t0=t0: jnp.exp(-lam * (t0 + x_)) * relu(rho * relu(1 + Sm * jnp.exp(-ph * x_)) + Sa * jnp.exp(-ph * x_))
                    X = X + d * (rate(jnp.zeros_like(d)) + 4 * rate(d / 2) + rate(d)) / 6; Ds.append(X)
                    Sa = Sa * jnp.exp(-ph * d) + ki * P['a'][None, :, t]; Sm = Sm * jnp.exp(-ph * d) + ki * P['mm1'][None, :, t]
            else:
                pop = lambda x_: sp(self.h_o(x_))[..., 0]; x = jnp.broadcast_to(P['x0'][None], (K, n, H_STATE)); S_ = jnp.zeros((K, n, H_STATE))
                eff = (P['sf'] * pop(P['x0']))[None] * ue; h, f = P['h'][None], P['f'][None]
                for t in range(1, T_MAX):
                    d = dt[None, :, t]; tg = jnp.clip(h + S_ * jnp.exp(-ph * d / 2)[..., None], -1.0, 1.0)
                    xs = lambda x_, x=x, tg=tg: tg + (x - tg) * jnp.exp(-f * x_[..., None]); rate = lambda x_, xs=xs: relu(pop(xs(x_)) + eff)
                    X = X + d * (rate(jnp.zeros_like(d)) + 4 * rate(d / 2) + rate(d)) / 6; Ds.append(X)
                    x = xs(d); S_ = S_ * jnp.exp(-ph * d)[..., None] + ki[..., None] * P['dl'][None, :, t]
            D = jnp.stack(Ds, 2); H = jnp.exp(P['alpha'][None, :, None] + P['beta'][None, :, None] * jnp.log(jnp.maximum(D, 1e-3)) + (P['sh'][None] * we)[..., None])
        elif self.ceil:                                                # D97 (nimiwae56): steps toward the tree's one ceiling; only the rate side can change, where g > 0
            fam, dd_ = self.growth[:2], self.dist
            dt = (jnp.maximum(B['cov'][..., COV.index('dt')], 0.0) * B['v'])[None, :, :, None] * (1.0 if fam == 'cf' else 10.0)
            e = (g[..., None] > 0) if dd_ else jnp.zeros((1, n, T_MAX, 1), bool)
            sf = jax.nn.sigmoid(self.evs(hh)) if dd_ else None; gg = g[..., None] if dd_ else None
            X = sp(o[:, :, 0, :2]); Xs = [X]; Ae = lambda X_: jnp.maximum(Ac, X_ + 1e-3)
            if fam == 'cf':
                f_, h_ = sp(self.ct_f(hh)), jnp.tanh(self.ct_h(hh)); x, f, h = jnp.tanh(self.ct_x(hh[:, :, 0])), f_[:, :, 0], h_[:, :, 0]
                rate = lambda x_: sp(self.ct_o(x_))
                sat = lambda X_, R_: X_ + (Ae(X_) - X_) * (-jnp.expm1(-R_ / Ae(X_)))
            else:
                lk_ = self.grk(hh); lk = lk_[:, :, 0]
                if fam == 'cr': pp = jnp.exp(jnp.clip(self.grp(B['spc']), -1.0, 1.5))[None]
                else:
                    p_ = jnp.broadcast_to((self.cs_g[...][None] + self.cs_e(B['spc']).reshape(n, 2, 3 * NSB - 1))[None], (K, n, 2, 3 * NSB - 1))
                    sp_ = (p_[..., :NSB], p_[..., NSB:2 * NSB], D_ID + p_[..., 2 * NSB:])
            for t in range(1, T_MAX):
                et = e[:, :, t]; d1 = jnp.where(et, sf[:, :, t] * dt[:, :, t], dt[:, :, t]) if dd_ else dt[:, :, t]; d2 = dt[:, :, t] - d1
                if fam == 'cf':
                    def part(x_, d_, f=f, h=h):
                        xm = h + (x_ - h) * jnp.exp(-f * d_ / 2); xn = h + (x_ - h) * jnp.exp(-f * d_)
                        return d_ * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
                    R1, xm_ = part(x, d1); Xm = sat(X, R1)
                    if dd_: gt = gg[:, :, t]; f = jnp.where(et, f + gt * (f_[:, :, t] - f), f); h = jnp.where(et, h + gt * (h_[:, :, t] - h), h)
                    R2, x = part(xm_, d2, f, h); X = sat(Xm, R2)
                else:
                    step = (lambda X_, d_, lk=lk: cr_step(X_, Ae(X_), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d_)) if fam == 'cr' else (lambda X_, d_, lk=lk: cs_step(X_, Ae(X_), jnp.exp(jnp.clip(lk, -9.0, 0.7)), sp_, d_))
                    Xm = step(X, d1)
                    if dd_: lk = jnp.where(et, lk + gg[:, :, t] * (lk_[:, :, t] - lk), lk)
                    step = (lambda X_, d_, lk=lk: cr_step(X_, Ae(X_), jnp.exp(jnp.clip(lk, -9.0, 0.7)), pp, d_)) if fam == 'cr' else (lambda X_, d_, lk=lk: cs_step(X_, Ae(X_), jnp.exp(jnp.clip(lk, -9.0, 0.7)), sp_, d_))
                    X = step(Xm, d2)
                Xs.append(X)
            XX = jnp.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif self.growth in ('cft', 'cftx'):                           # D92 am. 8 (cftx, am. 10: with a split): exact relaxation of the state; the size integrates a positive rate (Simpson) (nimiwae56)
            dt = (jnp.maximum(B['cov'][..., COV.index('dt')], 0.0) * B['v'])[None, :, :, None]
            f_, h_ = sp(self.ct_f(hh)), jnp.tanh(self.ct_h(hh)); rate = lambda x_: sp(self.ct_o(x_))
            x = h_[:, :, 0]; Xs = [sp(o[:, :, 0, :2])]
            def part(x_, f, h, d):
                xm = h + (x_ - h) * jnp.exp(-f * d / 2); xn = h + (x_ - h) * jnp.exp(-f * d)
                return d * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
            sf = jax.nn.sigmoid(self.evs(hh)) if self.growth == 'cftx' else None
            for t in range(1, T_MAX):
                if sf is None: g, x = part(x, f_[:, :, t], h_[:, :, t], dt[:, :, t])
                else:
                    g1, xm_ = part(x, f_[:, :, t - 1], h_[:, :, t - 1], sf[:, :, t] * dt[:, :, t]); g2, x = part(xm_, f_[:, :, t], h_[:, :, t], (1 - sf[:, :, t]) * dt[:, :, t]); g = g1 + g2
                Xs.append(Xs[-1] + g)
            XX = jnp.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif self.growth == 'cfcx':                                    # D92 am. 5: the cell over s dt on the previous visit's state, then over (1 - s) dt on this visit's (nimiwae56)
            dt = jnp.maximum(B['cov'][..., COV.index('dt')], 0.0); x = jnp.zeros((K, n, CFC_M)); inc = []
            sf = jax.nn.sigmoid(self.evs(hh)[..., 0])
            def cell(x_, h_, d_):
                bb = jnp.tanh(self.cf_b(jnp.concatenate([x_, h_], -1))); gate = jax.nn.sigmoid(-self.cf_f(bb) * d_[..., None])
                return gate * jnp.tanh(self.cf_g(bb)) + (1 - gate) * jnp.tanh(self.cf_h(bb))
            for t in range(T_MAX):
                if t == 0: xn = cell(x, hh[:, :, 0], jnp.broadcast_to(dt[None, :, 0], (K, n))); it = sp(self.cf_o(xn))
                else:
                    xm = cell(x, hh[:, :, t - 1], sf[:, :, t] * dt[None, :, t]); xn = cell(xm, hh[:, :, t], (1 - sf[:, :, t]) * dt[None, :, t])
                    it = sf[:, :, t, None] * sp(self.cf_o(xm)) + (1 - sf[:, :, t, None]) * sp(self.cf_o(xn))
                x = jnp.where(B['v'][None, :, t, None] > 0, xn, x); inc.append(it)
            inc = jnp.stack(inc, 2); D = jnp.cumsum(inc[..., 0] * B['v'], -1); H = jnp.cumsum(inc[..., 1] * B['v'], -1)
        else:
            D = jnp.cumsum(sp(o[..., 0]) * B['v'], -1); H = jnp.cumsum(sp(o[..., 1]) * B['v'], -1)
        fl, dm, bk = o[..., 2:5], o[..., 11:11 + nd], o[..., 11 + nd]
        if self.dist:                                                  # D96: a disturbed tree is more likely to die or be cut, and to show damage or a broken top
            fx = sp(self.g_fx[...]); fl = fl + jnp.stack([jnp.zeros_like(g), fx[0] * g, fx[1] * g], -1); dm = dm + fx[2:2 + nd] * g[..., None]; bk = bk + fx[2 + nd] * g
        return D, H, jax.nn.log_softmax(fl, -1), jax.nn.sigmoid(o[..., 5]), o[..., 6:11], dm, bk, o[..., 12 + nd:15 + nd]

    def height_ll(self, lHp, B):
        """log density of measured log HT given the path: Gaussian, or (D74) Student-t, nu = 4, with a scale per height method"""
        if self.height == 't':
            ls = self.lsHc[...][B['htcls']][None]; r = (B['lH'][None] - lHp) / jnp.exp(ls); nu = A.T_NU
            return math.lgamma((nu + 1) / 2) - math.lgamma(nu / 2) - 0.5 * math.log(nu * math.pi) - ls - (nu + 1) / 2 * jnp.log1p(r ** 2 / nu)
        ls = self.lsH[...]; return -0.5 * ((B['lH'][None] - lHp) / jnp.exp(ls)) ** 2 - ls - C2


# ------------------------------------------------------------------------------------------------------------------------------ the model
class NIMIWAE70(nnx.Module):
    """The joint model. `joint(B, eps)` returns the IWAE log weights, the DReG log weights and the draws, exactly as nimiwae56.NIMIWAE56.joint
    with nimiwae70.NIMIWAE70's hooks (birth gate, gated cut-off term, anchors, height model, flow)."""

    def __init__(self, vocab_sizes, age: bool = True, qfam: str = 'gauss', flow_cfg=None, height: str = 'gauss', ncov: int = NCOV, pool: bool = False, growth: str = 'flex', plot: bool = False, *, rngs: nnx.Rngs):
        self.age = age
        self.dist, self.ceil, self.hier = growth in DIST, growth in CEIL, growth in HIER; self.nlat = 2 if self.ceil else 3 if self.hier else 0   # tree effects that are latents
        self.eps_dim = DZ + (T_MAX if self.dist else 0) + self.nlat   # D96 - D98: the noise of the disturbance latent, then of the tree effects, rides behind z's
        self.encoder = Encoder(vocab_sizes, age, qfam, flow_cfg or {}, ncov, pool, plot, self.dist, self.nlat, rngs=rngs)
        self.generative = Generative(vocab_sizes, age, height, ncov, pool, growth, plot, rngs=rngs)

    # --- age (D70): one birth date per tree
    def ages(self, z, B):
        """a_t [K, n, T]: log a_l = af_mu + shift + af_sd w z0 at the prior's slot la; every other slot adds elapsed years exactly"""
        mu = B['af_mu'] + B['af_shift']; sd = B['af_sd'] * B['af_sdf']
        z0 = z[..., 0]; za = jnp.where(z0 < 0, B['age_sl'][None] * z0, z0)   # D85: sigma_L z0 below the prior median (age_sl = 1: no tail)
        al = jnp.exp(jnp.minimum(mu[None] + sd[None] * za, 7.0))
        t = B['cov'][..., A.ITYR] * 20.0                              # years since 2000, from measurement dates
        return al[..., None] + (t - jnp.take_along_axis(t, B['la'][:, None], 1))[None]

    def joint(self, B, eps, R=None, aux=False):
        """eps [K, n, DZ] standard normal -> (lw, lw_dreg) [K, n] and z [K, n, DZ]. The end slot e and the cause f are summed out exactly.
        R: the D91 record table for pool models. aux (D93): also the draws' log DIA and log P(exists) per slot [K, n, T]."""
        enc, gen = self.encoder, self.generative
        mq, lq, hq, hs = enc(B, R); mp, lp = gen.prior(B); K = eps.shape[0]; T = T_MAX; ar = jnp.arange(T)
        assert eps.shape[-1] == self.eps_dim, f'the noise has {eps.shape[-1]} columns, the model needs {self.eps_dim}'
        z, lqz = enc.sample(mq, lq, hq, eps[..., :DZ])
        g, lpa, lqa, lqa_d = None, 0.0, 0.0, 0.0
        if self.dist:                                                  # D96 (nimiwae56.joint): a_t ~ q, scored against N(G_M0 + w . e_t, 1); g = clip(a, 0, 1)
            iv = B['v'].at[:, 0].set(0.0)[None]; mua, lva = enc.qa(hs, z, B); a = mua + jnp.exp(0.5 * lva) * eps[..., DZ:DZ + T_MAX]
            lpa = ((-0.5 * (a - gen.g_prior(B)[None]) ** 2 - C2) * iv).sum(-1); lqa = ((-0.5 * (a - mua) ** 2 / jnp.exp(lva) - 0.5 * lva - C2) * iv).sum(-1)
            lqa_d = enc.log_qa_detached(a, hs, z, B, iv); g = jnp.clip(a, 0.0, 1.0) * iv
        r, lpr, lqr, lqr_d = None, 0.0, 0.0, 0.0
        if self.nlat:                                                  # D97 / D98 (nimiwae56.joint): the tree effects, r ~ q against N(0, 1); their noise is the last columns
            mur, lvr = enc.qr(hq); r = mur[None] + jnp.exp(0.5 * lvr)[None] * eps[..., -self.nlat:]
            lpr = (-0.5 * r ** 2 - C2).sum(-1); lqr = (-0.5 * (r - mur[None]) ** 2 / jnp.exp(lvr)[None] - 0.5 * lvr[None] - C2).sum(-1); lqr_d = enc.log_qr_detached(r, hq)
        D, H, lend, crm, ccl, dml, brl, cll = gen.decode(z, B, R, g, r)
        lDp, lHp = jnp.log(jnp.maximum(D, 1e-3)), jnp.log(jnp.maximum(H, 1.0))
        # existence: the size step at the smallest tally level, gated by breast height when age is on (D70 am. 16)
        xe = KAPPA * (lDp - B['lex'][None])
        lp1, lp0 = jax.nn.log_sigmoid(xe), jax.nn.log_sigmoid(-xe)
        if self.age:
            bh = self.ages(z, B) - B['l0'][None, :, None]              # years since breast height
            lgate = jax.nn.log_sigmoid(A.KAPPA_B * bh)
            lp1 = lp1 + lgate; lp0 = jnp.log(-jnp.expm1(jnp.minimum(lp1, -1e-6))); born = bh > 0
        else:
            born = jnp.ones_like(lp1, bool); lgate = jnp.zeros_like(lp1)
        nl = lambda x, mu, ls: -0.5 * ((x - mu) / jnp.exp(ls)) ** 2 - ls - C2
        rho = RHO_MAX * jax.nn.sigmoid(gen.lrho[...]); lr, l1r = jnp.log(rho), jnp.log(1 - rho)   # soft-label error rate
        v, real, ev, mode = B['v'][None], B['real'][None], B['ev'][None], B['mode'][None]
        # measurements at visible records: log DIA with FIA's measurement error plus a learned discrepancy; log HT by the height model
        sdD = 0.5 * jnp.log(0.02 ** 2 + (0.06 / jnp.exp(B['lD'])) ** 2 + jnp.exp(2 * gen.lsdisc[...]))
        meas = nl(B['lD'][None], lDp, sdD[None]) * B['mD'][None] + gen.height_ll(lHp, B) * B['mH'][None]
        # existence evidence per slot, while alive (ev_alive) and once gone (ev_gone); soft labels are wrong with rate rho
        lse = jnp.logaddexp
        ev_alive = jnp.where(ev == EV['true_hard'], lp1, jnp.where(ev == EV['false_hard'], lp0, jnp.where(ev == EV['true_soft'], lse(lp1 + l1r, lp0 + lr),
                   jnp.where(ev == EV['false_soft'], lse(lp0 + l1r, lp1 + lr), 0.0))))
        ev_gone = jnp.where(ev == EV['true_hard'], NEG, jnp.where(ev == EV['true_soft'], lr, jnp.where(ev == EV['false_soft'], l1r, 0.0))) + real * NEG
        ev_gone = jnp.broadcast_to(ev_gone, lp1.shape)
        # FIA's design rule as a fixed mask model on the latent size (no learned parameter)
        xt = KAPPA * (lDp - B['llim'][None])                           # at / above the tally limit
        above_ex = ((B['llim'] > B['lex'] + 1e-6) | (ar[None] > B['l'][:, None]))[None]
        unrec = (1 - real) * B['sampled'][None]
        ps = jnp.broadcast_to((B['psamp'] * B['miss_keep'])[None], xt.shape)  # D76: x (1 - eps) where a not-yet-listed tree can be missed (1 elsewhere)
        # D85: correlated crew misses. eps_t = eps + (rho - eps) Q_t at the eligible slots, Q_t = P(already missed at an earlier one | absences);
        # with no eligible slot (miss_elig = 0) the keep factor is 1 everywhere (nimiwae70.corr_keep)
        el = B['miss_elig'][None]; qm = jnp.minimum(jnp.clip(ps, 0.0, 1.0) * jnp.exp(lgate) * jax.nn.sigmoid(xt) * el, 1 - 1e-6)
        e0, r0 = B['miss_eps_t'][None], B['miss_rho_t'][None]; Q = jnp.zeros_like(qm[..., 0]); keep = []
        for t in range(T):
            e_t = e0 + (r0 - e0) * Q; elt = el[..., t] > 0
            keep.append(jnp.where(elt, 1 - e_t, 1.0))
            m_t = qm[..., t] * e_t / jnp.maximum(1 - qm[..., t] * (1 - e_t), 1e-12)
            Q = jnp.where(elt, 1 - (1 - Q) * (1 - m_t), Q)
        ps = ps * jnp.stack(keep, -1)
        if self.age:                                                   # D72: sampled, no record: log(1 - p_s g_t sigma(x_t))
            lq_ = jnp.log(jnp.clip(ps, 1e-6, 1.0)) + lgate
            lcutoff = jnp.logaddexp(jnp.log(jnp.maximum(-jnp.expm1(lq_), 1e-12)), lq_ + jax.nn.log_sigmoid(-xt))
        else:                                                          # D55 am. 6: the spot was sampled with probability p_s
            psc = jnp.clip(ps, 1e-6, 1 - 1e-6)
            lcutoff = jnp.where(ps >= 1, jax.nn.log_sigmoid(-xt), jnp.logaddexp(jnp.log(psc) + jax.nn.log_sigmoid(-xt), jnp.log1p(-psc)))
        cens = (real * jax.nn.log_sigmoid(xt)
                + unrec * jnp.where((mode == MODE['cutoff']) & above_ex, lcutoff, 0.0)
                + unrec * jnp.where(mode == MODE['missed'], jax.nn.log_sigmoid(xt), 0.0)
                + unrec * jnp.where(mode == MODE['interval'], jax.nn.log_sigmoid(-xt), 0.0))
        # per end slot e: log p(slots before e | alive) + log p(slots from e on | gone), by prefix sums  [K, n, E = T + 1]
        la = (meas + ev_alive + cens) * v; lg = ev_gone * v
        Ca = jnp.concatenate([jnp.zeros_like(la[..., :1]), jnp.cumsum(la, -1)], -1)
        Cg = jnp.concatenate([jnp.zeros_like(lg[..., :1]), jnp.cumsum(lg, -1)], -1); Cg = Cg[..., -1:] - Cg
        lle = Ca + Cg
        # end and cause prior: at risk from the first slot at which the tree exists (never after its first record)
        l, nv = B['l'][None, :, None], B['v'].sum(1).astype(jnp.int32)[None, :, None]
        exists = jax.lax.stop_gradient((xe > 0) & (v > 0) & born)
        a_ = jnp.where(exists.any(-1), jnp.argmax(exists, -1), B['f'][None])
        a_ = jnp.minimum(a_, B['f'][None])[..., None]
        lsv, ldie, lcut = lend[..., 0], lend[..., 1], lend[..., 2]
        risk = (ar[None, None] > a_) * B['v'][None]
        csum = jnp.cumsum(lsv * risk, -1); cprev = jnp.concatenate([jnp.zeros_like(csum[..., :1]), csum[..., :-1]], -1)
        valid = (ar[None, None] > l) & (ar[None, None] < nv); mv = (B['moved'] == 1)[None, :, None]
        lpe_die = jnp.where(valid, cprev + jnp.where(mv, 0.0, ldie), NEG)   # a move-out ends the lineage without a cause hazard
        lpe_cut = jnp.where(valid & ~mv, cprev + lcut, NEG)
        alive = jnp.take_along_axis(csum, jnp.broadcast_to(jnp.maximum(nv - 1, 0), (K,) + nv.shape[1:]), -1)
        lpe = jnp.stack([jnp.concatenate([lpe_die, alive], -1), jnp.concatenate([lpe_cut, jnp.full_like(alive, NEG)], -1)], -1)
        known = (B['ndef'] == 1) & (B['moved'] == 0)                  # a recorded end fixes the cause
        cmask = jnp.where(known[:, None] & (jnp.arange(2)[None] == (1 - B['cause'])[:, None]), NEG, 0.0)[None, :, None, :]
        lpe = lpe + cmask * (jnp.arange(T + 1)[None, None] < T)[..., None]
        lpx = jax.nn.logsumexp((lpe + lle[..., None]).reshape(K, lpe.shape[1], -1), -1)
        # crown, damage, broken top and cull class at visible records
        bce = lambda x, y: -(y * jax.nn.log_sigmoid(x) + (1 - y) * jax.nn.log_sigmoid(-x))
        pick = lambda logits, idx: jnp.take_along_axis(jax.nn.log_softmax(logits, -1), jnp.broadcast_to(idx[None, ..., None], logits.shape[:-1] + (1,)), -1)[..., 0]
        lrec = ((nl(B['cr'][None], crm, gen.lscr[...]) * B['mcr'][None]).sum(-1)
                + (pick(ccl, jnp.clip(B['cc'].astype(jnp.int32), 1, 5) - 1) * B['mcc'][None]).sum(-1)
                + (-bce(dml, B['dmg'][None]).sum(-1) * B['m_dmg'][None]).sum(-1)
                + (-bce(brl, B['brk'][None]) * B['m_brk'][None]).sum(-1)
                + (pick(cll, B['cl']) * B['m_cl'][None]).sum(-1))
        lpz = log_normal(z, mp, lp)
        lanc = 0.0
        if self.age:                                                   # D74: measured breast-height ages of linked site trees (zero without anchors)
            bha = jnp.maximum(self.ages(z, B) - B['l0'][None, :, None], 0.1)
            lanc = ((-0.5 * ((B['anc_y'][None] - jnp.log(bha)) / A.S_ANCHOR) ** 2 - math.log(A.S_ANCHOR) - C2) * B['anc_m'][None]).sum(-1)
        lw = lpx + lrec + lpz - lqz + lanc + lpa - lqa + lpr - lqr
        lw_dreg = lpx + lrec + lpz - enc.log_q_detached(z, mq, lq, hq) + lanc + lpa - lqa_d + lpr - lqr_d
        return (lw, lw_dreg, z, lDp, lp1) if aux else (lw, lw_dreg, z)
