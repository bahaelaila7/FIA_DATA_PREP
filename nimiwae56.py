"""D56 — D55 plus per-interval process noise on growth with its own proposal (DECISIONS.md D56; everything else as D55 + amendments 1-3).
Noise     u_t ∈ R² ~ N(0, I) per slot: increment (flex) or rate (struct) × exp(σ u_t − σ²/2), σ_D, σ_H learned; monotone kept.
Proposal  q(u_t | z, x_obs, r) from the z encoder's per-slot states and z (NIMIWAE encoder 2); DReG with both q densities' parameters detached.
--- D55 ---
Latents   z ~ p(z | statics); end e (first slot at which the tree is gone; T = alive through the span) and cause f ∈ {death, cut}, summed out.
Size      latent DIA path D_t = Σ_{u<=t} δD_u (δ >= 0; may stay below 1 in, unobservable), HT likewise: monotone.
Existence E_t = 1[D_t >= 1 in] · 1[t < e]  (soft step σ(κ (log D_t − log 0.95 in)), κ = 40): exactly one appearance, at most one end.
Censoring 'known': FIA's design rule as a fixed mask model on the latent size (no learned parameter; D55 am. 1-2);
          'mar': no mask likelihood, only the OBSERVED existence variable (TRUE / FALSE, hard / soft).
Structure missing sizes = the decoder's latent path D(z) (no second encoder, as in not-MIWAE); q(z | x_obs, r, c) sees the mask.
At risk   from the first slot at which the tree exists; competing per-interval (survive, die, cut).
Bound     IWAE; encoder gradients DReG."""
import math, time, json
import zlib
from torch.func import functional_call
import numpy as np, pandas as pd, torch, torch.nn as nn, torch.nn.functional as F
import nimiwae_flow as NF_

T_MAX, DZ, D_MODEL = 8, 16, 64
KAPPA, NEG, RHO_MAX = 40.0, -1e4, 0.05
HALF_UNIT = 0.05            # DIA is recorded to 0.1 in: the tally step sits half a unit below the limit (amendment 3)
BA_K = 0.005454             # ft² per in² (basal area = BA_K · DIA²)
K_ = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
NORM_COLS = ('sicond', 'slope', 'tm_n', 'pp_n', 'vp_n')
TRT = [10, 20, 30, 40, 50]; DST = [10, 20, 30, 40, 50, 60, 70, 80, 90]
COV = ['comp', 'stems', 'tma', 'ppa', 'vpa', 'nbs', 'mnbs', 'nbp', 'mnbp', 'nbn', 'can', 'mcan', 'tyr', 'dt'] + \
      [f'trt{c}' for c in TRT] + [f'dst{c}' for c in DST]
NCOV = len(COV)
# D90 item 4: neighbour fates (nimiwae90_frame.py): leave-one-out counts of the subplot's trees alive at its previous visit, by outcome recorded at
# this visit, for trees below (s) and at or above (t) the subplot tally level; channels = shares of the counted trees, then log1p(count) / 3
NF_GROUPS = ['fire', 'wthr', 'biot', 'othr', 'cut']
NF_RAW = [f'nf_{g}_{l}' for l in ('s', 't') for g in NF_GROUPS] + ['nf_n_s', 'nf_n_t']
NNF = len(NF_RAW)

def frame_rules(vocab):
    """(d90, nbfate) of a vocabulary (D90); both off when it has no 'frame' entry"""
    fr = (vocab or {}).get('frame', {}); return bool(fr.get('d90')), bool(fr.get('nbfate'))

# D92 am. 3: the recorded disturbance and treatment years (nimiwae92_frame.py) as inputs: crew ESTIMATES (FIADB v9.4 2.5.38, 2.5.44), so
# never a date; per slot the position of the year's middle in (previous slot date, slot date]
EV_RAW = ['ev_d_yr', 'ev_d_cont', 'ev_t_yr']
EV_CH = ['ev_d_has', 'ev_d_pos', 'ev_d_cont', 'ev_t_has', 'ev_t_pos']
NEV = len(EV_CH)

EVT_MIN_NB, EVT_LOSS = 4, 0.25              # D95: at least 4 neighbours with a recorded outcome, at least 25 % of them dead or cut

def evt_rules(vocab):
    """evt of a vocabulary (D95): the per-slot event flag is built (the growth forms cre / cfe change regime only where it is set)"""
    return bool((vocab or {}).get('frame', {}).get('evt'))

def evt_flags(seq):
    """D95: per slot of seq (sorted by tree and date), 1 where the interval ending at that visit holds a recorded event: a treatment code or a
    disturbance code other than 60 on the subplot there, or at least EVT_MIN_NB of the subplot's other trees alive at the previous visit with a
    recorded outcome and at least EVT_LOSS of them recorded dead or cut (the D90 neighbour-fate counts, the tree itself left out). Records only:
    no year. A tree's first slot has no interval: 0."""
    code = np.zeros(len(seq), bool)
    for c in [f'trt_s{k}' for k in TRT] + [f'dst_s{k}' for k in DST if k != 60]: code |= seq[c].fillna(0).to_numpy(float) > 0
    lost = sum(seq[c].fillna(0).to_numpy(float) for c in NF_RAW if not c.startswith('nf_n')); cnt = seq.nf_n_s.fillna(0).to_numpy(float) + seq.nf_n_t.fillna(0).to_numpy(float)
    first = seq.groupby(K_, sort=False).cumcount().to_numpy() == 0
    return ((code | ((cnt >= EVT_MIN_NB) & (lost >= EVT_LOSS * cnt))) & ~first).astype(float)

G_M0 = -2.14                                   # D96: the fixed background of the disturbance latent a ~ N(G_M0 + w . e, 1): P(a > 0) = 1.61 % with no recorded event
NEVF = len(TRT) + len(DST) - 1 + 2 * 5        # D96: the trigger's inputs: treatment shares, disturbance shares but 60, neighbour-fate shares (below / at the tally level)

def trig_rules(vocab):
    """trig of a vocabulary (D96): the recorded event features of every interval are built (the prior of the tree-level disturbance latent)"""
    return bool((vocab or {}).get('frame', {}).get('trig'))

def evf_features(seq):
    """D96: per slot of seq (sorted by tree and date) the NEVF recorded event features of the interval ending there, all in [0, 1] and all 0 when
    nothing is recorded: the subplot's area share of each treatment code group and of each disturbance code group but 60, then the shares of the
    subplot's other trees (alive at the previous visit, the tree itself left out) recorded dead or cut by cause, below and at the tally level.
    Subplot records only, no year. A tree's first slot has no interval: all 0."""
    first = seq.groupby(K_, sort=False).cumcount().to_numpy() == 0
    out = [seq[f'trt_s{k}'].fillna(0).to_numpy(float) for k in TRT] + [seq[f'dst_s{k}'].fillna(0).to_numpy(float) for k in DST if k != 60] + nf_channels(seq)[:2 * len(NF_GROUPS)]
    assert len(out) == NEVF
    return [np.where(first, 0.0, np.clip(x, 0.0, 1.0)) for x in out]

def ev_rules(vocab):
    """evyr of a vocabulary (D92 am. 3): the event-year channels are model inputs"""
    return bool((vocab or {}).get('frame', {}).get('evyr'))

def ev_channels(seq, t):
    """the NEV event-year channels in EV_CH order. seq sorted by tree and date, t its dates in years since 2000. A tree's first slot has no
    interval: all 0 there."""
    prev = t.groupby([seq[c] for c in K_], sort=False).shift(1).to_numpy(float); now = t.to_numpy(float); ok = ~np.isnan(prev) & (now > prev)
    def pos(col):
        y = seq[col].to_numpy(float) + 0.5 - 2000.0; has = ok & ~np.isnan(y)
        with np.errstate(invalid='ignore', divide='ignore'): p = np.clip((y - prev) / (now - prev), 0.0, 1.0)
        return has.astype(float), np.where(has, p, 0.0)
    dh, dp = pos('ev_d_yr'); th, tp = pos('ev_t_yr')
    return [dh, dp, np.where(ok, seq.ev_d_cont.fillna(0).to_numpy(float), 0.0), th, tp]

# D91 stage A: the subplot level. Each tree slot reads the records of the OTHER trees of its subplot at that visit (live records, measured
# closures, and ends with their cause), pooled by a learned embedding and passed through a transformer over the tree's visits (Level2).
NP_M = 128                                  # D93: records of the plot's OTHER subplots read per slot (more: evenly spaced by subplot and tree number)
NB_M = 60                                   # records read per slot = the largest subplot visit in R4 (60): none is truncated; larger ones: evenly spaced by tree number
NB_F = ['live', 'closure', 'gone', 'cut', 'fire', 'wthr', 'biot', 'othr', 'ld', 'lh', 'mh', 'cr', 'mcr', 'soft', 'small', 'inc', 'minc']   # inc: the record's own annual log-DIA increment since the tree's previous measured record (pooling cannot pair a neighbour's visits)
HAND_NB = ['comp', 'stems', 'nbs', 'mnbs']                            # the hand-built SUBPLOT-level neighbour covariates the `nohand` rule zeroes (the plot-level ones stay: level 2 reads one subplot)
SUBP_K = ['statecd', 'unitcd', 'countycd', 'plot', 'subp']
CONTEXT = None

def pool_rules(vocab):
    """(pool, nohand) of a vocabulary (D91)"""
    fr = (vocab or {}).get('frame', {}); return bool(fr.get('pool')), bool(fr.get('nohand'))

def plot_rules(vocab):
    """plotpool of a vocabulary (D93): the subplot level also reads the plot's other subplots"""
    return bool((vocab or {}).get('frame', {}).get('plotpool'))

class Context:
    """The record table of a set of ORIGINAL lineages (never benchmark copies): R [1 + records, len(NB_F)] (row 0 = padding), the records
    of each subplot visit contiguous and ordered by tree number, and the lookup from (subplot, invyr)."""
    def __init__(s, seq):
        q = seq.sort_values(K_ + ['measdate'])
        md = pd.to_datetime(q.measdate); dm = pd.to_datetime(q.dead_md) if 'dead_md' in q else pd.Series(pd.NaT, index=q.index)
        live = (q.slot_kind == 'real').to_numpy()
        clo = q.d90_meas.fillna(False).to_numpy(bool) if 'd90_meas' in q else np.zeros(len(q), bool)
        after = (md >= dm).to_numpy()                                                       # the end: the first slot on or after the dead / cut record
        gone = after & ~pd.Series(after, index=q.index).groupby([q[c] for c in K_]).shift(1, fill_value=False).to_numpy() & ~live
        dia = np.where(clo & ~live, q.s0_dia.to_numpy(float) if 's0_dia' in q else np.nan, q.dia.to_numpy(float))
        ht = np.where(clo & ~live, q.s0_ht.to_numpy(float) if 's0_ht' in q else np.nan, q.ht.to_numpy(float))
        last = pd.Series(np.where(live | clo, dia, np.nan), index=q.index).groupby([q[c] for c in K_]).ffill().to_numpy()   # an end carries the last measured size
        meas = (live | clo) & ~np.isnan(dia); gk = [q[c] for c in K_]                               # the record's own growth: per year since the tree's previous measured record
        pd_ = pd.Series(np.where(meas, dia, np.nan), index=q.index).groupby(gk).shift(1).groupby(gk).ffill().to_numpy()
        pt_ = pd.Series(np.where(meas, md.to_numpy().astype('datetime64[D]').astype(float), np.nan), index=q.index).groupby(gk).shift(1).groupby(gk).ffill().to_numpy()
        yrs = (md.to_numpy().astype('datetime64[D]').astype(float) - pt_) / 365.25; minc = meas & ~np.isnan(pd_) & (yrs > 0.5)
        inc = np.where(minc, np.clip((np.log(np.clip(np.nan_to_num(dia, nan=1.0), 0.05, None)) - np.log(np.clip(np.nan_to_num(pd_, nan=1.0), 0.05, None))) / np.where(minc, yrs, 1.0), -0.05, 0.5) * 10, 0.0)
        dia = np.where(gone, last, dia)
        cut = gone & ((q.end_cause.to_numpy(object) == 'cut') if 'end_cause' in q else np.zeros(len(q), bool))
        ag = np.where(gone & ~cut, np.nan_to_num(q.dead_agent.to_numpy(float), nan=0), -1)
        F = dict(live=live, closure=clo & ~live, gone=gone, cut=cut, fire=(ag >= 30) & (ag < 40), wthr=(ag >= 50) & (ag < 60),
                 biot=((ag >= 10) & (ag < 30)) | ((ag >= 40) & (ag < 50)), othr=(ag >= 0) & ~(((ag >= 10) & (ag < 60))),
                 ld=np.log(np.clip(np.nan_to_num(dia, nan=1.0), 0.05, None)), lh=np.where(np.isnan(ht) | gone, 0.0, np.log(np.clip(np.nan_to_num(ht, nan=4.5), 1.0, None))),
                 mh=~np.isnan(ht) & ~gone, cr=np.where(live, np.nan_to_num(q.cr.to_numpy(float), nan=0) / 100, 0.0), mcr=live & q.cr.notna().to_numpy(),
                 soft=(q.sftwd_hrdwd.to_numpy(object) == 'S'), small=np.nan_to_num(dia, nan=0) < q.thr_subp.to_numpy(float), inc=inc, minc=minc)
        rec = live | clo | gone
        r = q.loc[rec, SUBP_K + ['invyr', 'tree']].copy(); X = np.stack([np.asarray(F[c], np.float32)[rec] for c in NB_F], 1)
        o = np.lexsort((r.tree.to_numpy(), r.invyr.to_numpy(), *[r[c].to_numpy() for c in SUBP_K[::-1]]))      # by subplot, visit, then tree number
        r = r.iloc[o].reset_index(drop=True); X = X[o]
        gid = r.groupby(SUBP_K + ['invyr'], sort=False).ngroup().to_numpy()
        s.tree = r.tree.to_numpy(np.int64); s.len = np.bincount(gid); s.start = np.concatenate([[0], np.cumsum(s.len)[:-1]])
        s.keys = r.loc[np.concatenate([[True], gid[1:] != gid[:-1]]), SUBP_K + ['invyr']].assign(_gid=np.arange(len(s.len))).reset_index(drop=True)
        s.R = torch.cat([torch.zeros(1, len(NB_F)), torch.tensor(X)]); s._dev = {}
        s.uid = int((zlib.crc32(np.ascontiguousarray(s.tree).tobytes()) ^ len(s.tree)) & 0x7fffffff)             # which table an index was built against (Level2 checks it)
        s.own = pd.Series(rec, index=q.index)                                              # the slots at which a lineage has a record of its own
        # D93 (plot-level pooling, built on first use): the records' plot, visit, subplot and species; every subplot visit of the frame
        s._rk = r[SUBP_K + ['invyr']].reset_index(drop=True); s._rspc = np.nan_to_num(q.loc[rec, 'spcd'].to_numpy(float)[o], nan=0).astype(np.int64)
        s._slots = seq[SUBP_K + ['invyr']].drop_duplicates().reset_index(drop=True); s.PV = None
    def plot_tables(s):
        """D93: per subplot visit of the frame, up to NP_M indices into R (+ 1; 0 = none) of the records on the plot's OTHER subplots at that
        visit, and their count. A tree's own records are on its own subplot, so none of them is ever read here."""
        if s.PV is not None: return
        P4 = SUBP_K[:4] + ['invyr']; rk = s._rk
        o2 = np.lexsort((np.arange(len(rk)), rk.subp.to_numpy(), *[rk[c].to_numpy() for c in P4[::-1]]))      # by plot, visit, subplot, then the table's order (tree number)
        g = rk.iloc[o2].reset_index(drop=True); pg = g.groupby(P4, sort=False).ngroup().to_numpy(); plen = np.bincount(pg); pst = np.concatenate([[0], np.cumsum(plen)[:-1]])
        pk = g.loc[np.concatenate([[True], pg[1:] != pg[:-1]]), P4].assign(_pg=np.arange(len(plen)))
        sg = g.groupby(SUBP_K + ['invyr'], sort=False).ngroup().to_numpy(); slen = np.bincount(sg); sst = np.concatenate([[0], np.cumsum(slen)[:-1]])   # a subplot's records are contiguous inside its plot visit
        sk = g.loc[np.concatenate([[True], sg[1:] != sg[:-1]]), SUBP_K + ['invyr']].assign(_ss=sst, _sl=slen)
        k = s._slots.merge(pk, on=P4, how='left').merge(sk, on=SUBP_K + ['invyr'], how='left')
        has = k._pg.notna().to_numpy(); pgi = np.where(has, k._pg.fillna(0).to_numpy(), 0).astype(np.int64)
        st = np.where(has, pst[pgi], 0).astype(np.int64); L = np.where(has, plen[pgi], 0).astype(np.int64)
        own_l = k._sl.fillna(0).to_numpy().astype(np.int64); own_a = np.where(own_l > 0, k._ss.fillna(0).to_numpy().astype(np.int64) - st, 0)   # the own subplot's offset inside the plot visit
        Lo = L - own_l; PV = np.zeros((len(k) + 1, NP_M), np.int32); j = np.arange(NP_M, dtype=np.int64)[None]
        for c0 in range(0, len(k), 200_000):
            sl = slice(c0, c0 + 200_000); lo = Lo[sl, None]
            off = np.where(lo <= NP_M, j, (j * lo) // NP_M); valid = j < np.minimum(lo, NP_M)
            off = np.where(off >= own_a[sl, None], off + own_l[sl, None], off)                 # skip the own subplot's records
            PV[1 + c0:1 + c0 + off.shape[0]] = np.where(valid, o2[np.where(valid, st[sl, None] + off, 0)] + 1, 0)
        s.PV = torch.from_numpy(PV); s.pvn = np.concatenate([[0], Lo]); s.pv_keys = s._slots.assign(_pid=np.arange(1, len(k) + 1))
        s.spc = torch.cat([torch.zeros(1, dtype=torch.long), torch.from_numpy(s._rspc)])
    def on(s, name, dev):
        key = (name, dev)
        if key not in s._dev: s._dev[key] = getattr(s, name).to(dev)
        return s._dev[key]
    def R_on(s, dev): return s.on('R', dev)

def set_context(seq):
    """D91: the record table every later build reads its subplot neighbours from. Pass the ORIGINAL rows of every plot that will be built
    (benchmark copies read their original's neighbours and never their own records)."""
    global CONTEXT; CONTEXT = Context(seq); return CONTEXT

def neighbour_index(seq, ctx):
    """per slot of seq: up to NB_M indices into ctx.R of the OTHER trees' records at that subplot visit (0 = none), and how many there are"""
    k = seq[SUBP_K + ['invyr']].merge(ctx.keys, on=SUBP_K + ['invyr'], how='left'); gid = k._gid.fillna(-1).to_numpy(np.int64)
    ok = gid >= 0; st = np.where(ok, ctx.start[np.where(ok, gid, 0)], 0).astype(np.int64); ln = np.where(ok, ctx.len[np.where(ok, gid, 0)], 0).astype(np.int64)
    own = (seq._orig_tree if '_orig_tree' in seq else seq.tree).to_numpy(np.int64)
    out = np.zeros((len(seq), NB_M), np.int32); j = np.arange(NB_M, dtype=np.int64)[None]
    for c0 in range(0, len(seq), 400_000):                                                  # in pieces: [slots, NB_M] int64 work arrays stay under 1 GB
        sl = slice(c0, c0 + 400_000); l_ = ln[sl, None]
        off = np.where(l_ <= NB_M, j, (j * l_) // NB_M); valid = j < np.minimum(l_, NB_M)
        rec = np.where(valid, st[sl, None] + off, 0); valid &= ctx.tree[rec] != own[sl, None]
        out[sl] = np.where(valid, rec + 1, 0)
    # the count of other trees' records: the group size less the lineage's own record there (found in the group, sampled or not)
    key = pd.DataFrame({c: seq[c].to_numpy() for c in SUBP_K + ['invyr']}); key['tree'] = own
    has = key.merge(pd.DataFrame({**{c: ctx.keys[c].to_numpy()[np.repeat(np.arange(len(ctx.len)), ctx.len)] for c in SUBP_K + ['invyr']}, 'tree': ctx.tree, '_h': 1}).drop_duplicates(SUBP_K + ['invyr', 'tree']),
                    on=SUBP_K + ['invyr', 'tree'], how='left')._h.notna().to_numpy()
    return out, np.clip(ln - has, 0, None)

CFC_M = 32                                  # D92: state size of the cfc growth cell

CEIL = ('cra', 'crk', 'cfa', 'cfk', 'csa', 'csk')     # D97: one absolute ceiling per tree for life; a disturbance never moves it
DIST = ('crd', 'cfd', 'crk', 'cfk', 'csk')            # D96 / D97: forms with the tree-level disturbance latent
NSB = 8                                               # D97: bins of the species curve
CEIL_Q, CEIL_MIN_N = 0.99, 200                        # D97 am. 5: the reference size: this quantile of a species' recorded sizes; fewer records than this: the species group's, then all
CEIL_LO, CEIL_HI, CEIL_S = 0.75, 2.0, 0.3             # the ceiling's mean lies within these multiples of the reference; the tree effect's spread (log) is at most CEIL_S

HIER = ('hir', 'hic')                                 # D98: a prior over trees: population rate (hir) or population cell (hic), a capped tree effect, population-level responses to recorded events
H_S, H_LAM, H_PHI, H_SIG, H_SH = 0.7, 0.1, 0.3, 0.3, 0.35   # caps: tree-effect spread over the population rate; slowdown and fade per year; spread of the response strength (log); of the height offset (log)
H_A, H_M, H_F, H_STATE = 0.3, math.log(3.0), 2.0, 8   # caps: the response's step (in / yr) and log factor; the cell's relaxation per year; its state size
H_AL, H_BE = (0.5, 4.5), 1.5                          # the height curve log HT = alpha + beta log DIA: alpha within these (1.6 to 90 ft at 1 in), beta within (0, H_BE)

def hier_rules(vocab):
    """hier of a vocabulary (D98): the recorded event features of every interval are built (the exposure the population-level responses read)"""
    return bool((vocab or {}).get('frame', {}).get('hier'))

def ceil_rules(vocab):
    """ceil of a vocabulary (D97 am. 5): the reference sizes of the species are in it and every tree carries its own (B['cref'])"""
    return bool((vocab or {}).get('frame', {}).get('ceil'))

def ceil_reference(spcd, spgrp, dia, ht, mD, mH):
    """D97 am. 5: the reference sizes from the fitting rows: per species the CEIL_Q quantile of its recorded DIA and of its recorded HT (rows
    with a measured size); a species with fewer than CEIL_MIN_N such records takes its species group's, a group with fewer the value over all.
    -> dict(sp={species code: [dia, ht]}, grp={group code: [dia, ht]}, all=[dia, ht], n=...) with only the entries that have enough records."""
    out = dict(sp={}, grp={}, all=[None, None], q=CEIL_Q, min_n=CEIL_MIN_N)
    for j, (x, m) in enumerate(((dia, mD), (ht, mH))):
        d = pd.DataFrame(dict(sp=spcd, grp=spgrp, x=x))[np.asarray(m, bool)]; out['all'][j] = float(d.x.quantile(CEIL_Q))
        for key, col in (('sp', 'sp'), ('grp', 'grp')):
            a = d.dropna(subset=[col]).groupby(col).x.agg(['size', lambda s: s.quantile(CEIL_Q)]); a.columns = ['n', 'q']
            for code, row in a[a.n >= CEIL_MIN_N].iterrows(): out[key].setdefault(str(int(code)), [None, None])[j] = float(row.q)
    return out

def ceil_lookup(ref, spcd, spgrp):
    """the log reference sizes [n, 2] of trees with species codes spcd and group codes spgrp: the species' own, else its group's, else all"""
    out = np.zeros((len(spcd), 2))
    for i, (s_, g_) in enumerate(zip(spcd, spgrp)):
        for j in (0, 1):
            v = (ref['sp'].get(str(int(s_))) or [None, None])[j] if not pd.isna(s_) else None
            if v is None: v = (ref['grp'].get(str(int(g_))) or [None, None])[j] if not pd.isna(g_) else None
            out[i, j] = np.log(v if v is not None else ref['all'][j])
    return out

def cs_step(Dp, A, k, sp, dt):
    """D97: one step along a species curve S (a monotone rational-quadratic spline of [0, 1] onto itself; sp = its raw widths, heights and
    interior slopes, [..., NSB], [..., NSB], [..., NSB - 1]). Relative size u = D / A, clock position v = S^-1(u), the clock advances
    v' = 1 - (1 - v) exp(-k dt), D' = A S(v'). Chapman-Richards is the case S(v) = v^p. Never decreases, never passes A, and a step over
    dt1 + dt2 equals the two steps in a row; dt = 0 returns Dp."""
    uw, uh, ud = sp
    u = (Dp / A).clamp(1e-6, 1 - 1e-6); v = (NF_.rq_spline(2 * u - 1, uw, uh, ud, inverse=True, B=1.0)[0] + 1) / 2
    v2 = (v + (1 - v) * (-torch.expm1(-k * dt))).clamp(1e-6, 1 - 1e-6)
    return torch.maximum(A * (NF_.rq_spline(2 * v2 - 1, uw, uh, ud, B=1.0)[0] + 1) / 2, Dp)

def cr_step(Dp, A, k, p, dt):
    """D92: one Chapman-Richards step in state form. With u = (D / A)^(1/p): u(t + dt) = 1 - (1 - u(t)) exp(-k dt), D = A u^p. Dp the size
    before the step (below the ceiling A), k the rate per year, p the shape, dt years. Never decreases, never passes A, and with fixed
    (A, k, p) a step over dt1 + dt2 equals the two steps in a row; dt = 0 returns Dp."""
    u = (Dp / A).clamp(1e-6, 1 - 1e-6) ** (1.0 / p)
    # 1 - (1 - u) e^(-k dt) written as u + (1 - u)(1 - e^(-k dt)): no cancellation at small u or small k dt (float32 lost up to 1e-3 there and
    # could step down by round-off); the max keeps the path non-decreasing exactly
    return torch.maximum(A * (u + (1 - u) * (-torch.expm1(-k * dt))) ** p, Dp)

class Level2(nn.Module):
    """D91 stage A: per tree, a state per visit from the pooled records of the other trees on its subplot (deterministic; observed records only)."""
    def __init__(s, ncov, d, plot=False):
        super().__init__()
        s.plot = plot                                                                            # D93: also the records of the plot's other subplots
        s.phi = nn.Sequential(nn.Linear(len(NB_F), d), nn.GELU(), nn.Linear(d, d)); s.inp = nn.Linear(d + 2 + ncov + ((d + 2) if plot else 0), d); s.tr = tenc(d, 1); s.out = nn.Linear(d, d)
        if plot: s.phip = nn.Sequential(nn.Linear(len(NB_F) + 1, d), nn.GELU(), nn.Linear(d, d))   # a record of another subplot + "same species as this tree"
        with torch.no_grad(): s.out.weight.zero_(); s.out.bias.zero_()                           # starts as the model without a subplot level
    def forward(s, B):
        assert int(B['ctx_uid'][0]) == CONTEXT.uid, 'these tensors were built against another record table (set_context was called since)'
        i = B['nbi'].long(); m = (i > 0).float()[..., None]; e = s.phi(CONTEXT.R_on(i.device)[i])
        mean = (e * m).sum(2) / m.sum(2).clamp(min=1.0)
        feats = [mean, B['nbc'][..., None], (m.sum(2) > 0).float(), B['cov']]
        if s.plot:
            j = CONTEXT.on('PV', i.device)[B['pvi'].long()]; mp = (j > 0).float()[..., None]                # [n, T, NP_M, 1]
            same = (CONTEXT.on('spc', i.device)[j] == B['spcd_raw'][:, None, None]).float()[..., None] * mp
            ep = s.phip(torch.cat([CONTEXT.R_on(i.device)[j], same], -1)); feats += [(ep * mp).sum(2) / mp.sum(2).clamp(min=1.0), B['pvc'][..., None], (mp.sum(2) > 0).float()]
        x = s.inp(torch.cat(feats, -1))
        return s.out(s.tr(x, src_key_padding_mask=(1 - B['v']).bool()))

def nf_channels(seq):
    """the NNF neighbour-fate channels, in NF_RAW order: shares of counted neighbours (0 when none were counted), then log1p(counted) / 3"""
    out = []
    for l in ('s', 't'):
        n = seq[f'nf_n_{l}'].fillna(0).to_numpy(float)
        out += [seq[f'nf_{g}_{l}'].fillna(0).to_numpy(float) / np.maximum(n, 1.0) for g in NF_GROUPS]
    return out + [np.log1p(seq[f'nf_n_{l}'].fillna(0).to_numpy(float)) / 3 for l in ('s', 't')]
DMG_GROUPS = [1, 2, 3, 4, 5, 6, 7, 8, 9]       # DAMAGE_AGENT_CD // 10000: insect, disease, fire, animal, abiotic, competition, human, multi, other
NDQ = len(DMG_GROUPS) + 1 + 2 + 3 + 1          # encoder damage channels: groups, recorded mask, broken (+mask), cull class one-hot, mask
NSUMM = 9
EV = {'none': 0, 'true_hard': 1, 'false_hard': 2, 'true_soft': 3, 'false_soft': 4}
MODE = {'cutoff': 0, 'ignore': 1, 'missed': 2, 'interval': 3}
CUT_FATES = ('silvicultural_death', 'harvest_inferred', 'disappeared_inferred_removal')

def ls_dia(lD):
    return 0.5 * torch.log(0.02 ** 2 + (0.06 / torch.exp(lD)) ** 2)

# ------------------------------------------------------------------------------------------------------------------------------- data
def build(seq: pd.DataFrame, vocab=None, frame=None):
    """Per-tree tensors [n, T_MAX]. Optional benchmark columns: hidden (real visit hidden), limit_in, lo_in, e_known, drop_false (tree),
    rcd_override (tree), end_hidden (tree: hide the end evidence; absence uninformative from j on), cut_at (slot measdate: truncate).
    frame (D90; only when the vocabulary is made here, i.e. for training; otherwise vocab['frame'] decides): {'d90': True} measures a sized
    closure and puts the graduation cutoff on its later slots (d90_meas, d90_cut, old_list); {'nbfate': True} appends the neighbour-fate
    channels NF to the covariates (nf_* columns). Off by default: older vocabularies and checkpoints build exactly as before."""
    seq = seq.sort_values(K_ + ['measdate']).copy()
    if vocab is None:
        vocab = {c: {v: i + 1 for i, v in enumerate(sorted(seq[c].dropna().unique()))} for c in ('spcd', 'spgrpcd', 'epa_l3', 'major_spgrpcd', 'fortypcd')}
        vocab['_norm'] = {c: (float(seq[c].mean()), float(seq[c].std()) or 1.0) for c in NORM_COLS}
        fr = {k: True for k, v in (frame or {}).items() if v}
        assert set(fr) <= {'d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool', 'evt', 'trig', 'ceil', 'hier'}, f'unknown frame rule {fr}'
        if fr: vocab['frame'] = fr                                                                    # recorded only when on: older vocabularies stay identical
        new_vocab = True
    else:
        new_vocab = False
        assert not frame, 'frame rules are fixed by the vocabulary (set vocab["frame"] for inference with another rule)'
    d90, nbf = frame_rules(vocab); pool, nohand = pool_rules(vocab)
    assert not (nohand and (nbf or not pool)), 'nohand replaces the hand-built neighbour inputs by the subplot level: it needs pool and excludes nbfate'
    if pool: assert CONTEXT is not None, 'D91: set_context(original rows) before building with the subplot level'
    plotp = plot_rules(vocab); assert pool or not plotp, 'plot-level pooling feeds the subplot level: it needs pool'
    if d90: assert {'d90_meas', 'd90_cut', 'old_list', 's0_dia', 's0_ht', 'thr_subp'} <= set(seq.columns), 'D90 frame rule on a frame without its columns (nimiwae90_frame.py)'
    if nbf: assert set(NF_RAW) <= set(seq.columns), 'neighbour fates on a frame without them (nimiwae90_frame.py)'
    evy = ev_rules(vocab); evtr = evt_rules(vocab); trig = trig_rules(vocab) or hier_rules(vocab)   # D98 reads the same event features, as exposure
    if trig: assert set(NF_RAW) <= set(seq.columns) and {'trt_s10', 'dst_s10'} <= set(seq.columns), 'the disturbance trigger needs the d90 frame (neighbour fates) and the subplot code shares'
    if evtr: assert set(NF_RAW) <= set(seq.columns) and {'trt_s10', 'dst_s10'} <= set(seq.columns), 'the event flag needs the d90 frame (neighbour fates) and the subplot code shares'
    if evy: assert set(EV_RAW) <= set(seq.columns), 'event years on a frame without them (nimiwae92_frame.py)'
    t = (pd.to_datetime(seq.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=1) / 365.25
    g = seq.groupby(K_, sort=False); tid = g.ngroup().to_numpy(); pos = g.cumcount().to_numpy()
    assert pos.max() < T_MAX, f'more slots ({pos.max() + 1}) than T_MAX'
    n = int(tid.max()) + 1; N = len(seq)
    def mat(v, fill=0.0):
        out = np.full((n, T_MAX), fill, np.float32)
        out[tid, pos] = np.nan_to_num(np.asarray(v, np.float64), nan=fill).astype(np.float32); return out
    tcol = lambda c, d=None: seq[c].to_numpy() if c in seq else np.full(N, d, dtype=object if d is None else type(d))
    hid = seq.hidden.fillna(False).to_numpy(bool) if 'hidden' in seq else np.zeros(N, bool)
    kind = seq.slot_kind.to_numpy()
    rec_any = kind == 'real'; real = rec_any & ~hid
    dia, ht = seq.dia.to_numpy(float), seq.ht.to_numpy(float)
    if d90:                                                                                           # D90 item 1 (D65 am. 2): a sized closure is a measurement
        meas = seq.d90_meas.fillna(False).to_numpy(bool)
        rec_any = rec_any | meas; real = rec_any & ~hid
        dia = np.where(meas, seq.s0_dia.to_numpy(float), dia); ht = np.where(meas, seq.s0_ht.to_numpy(float), ht)
    mD = real & ~np.isnan(dia); mH = real & ~np.isnan(ht)
    mcr = real & seq.cr.notna().to_numpy(); mcc = real & seq.cclcd.notna().to_numpy()
    def per_tree_minmax(mask, fn):
        out = np.full(n, -1); s = pd.Series(pos[mask], index=tid[mask]).groupby(level=0).agg(fn); out[s.index.to_numpy()] = s.to_numpy(); return out
    f_idx = per_tree_minmax(real, 'min'); l_idx = per_tree_minmax(real, 'max')
    assert (f_idx >= 0).all(), 'every tree needs a visible real record'
    F_, L_ = f_idx[tid], l_idx[tid]
    rcd = seq.rcd_override.to_numpy(float) if 'rcd_override' in seq else seq.rcd0.to_numpy(float)
    thr_micro = seq.thr_micro.to_numpy(float)                                                       # design levels from the data (am. 9)
    limit = seq.limit_in.to_numpy(float) if 'limit_in' in seq else np.where(rcd == 2, thr_micro, seq.thr_in.to_numpy(float))
    d90cut = seq.d90_cut.fillna(False).to_numpy(bool) if d90 else np.zeros(N, bool)
    if d90: limit = np.where(d90cut, seq.thr_subp.to_numpy(float), limit)                          # D90 item 2: a graduate would be tallied at subplot level
    micro = limit <= thr_micro + 1e-9                                                                 # tallied at the design's smallest level
    lo = seq.lo_in.to_numpy(float) if 'lo_in' in seq else np.full(N, np.nan)
    cst = seq.cond_status.to_numpy(float)
    fsp, fmp = seq.forest_subpcond_prop.to_numpy(float), seq.forest_micrcond_prop.to_numpy(float)
    # D55 am. 6 (user): a no-record visit's sampling is known only at subplot / microplot level (no record ties the tree to a condition):
    # psamp = the forested share of the tree's tally area (microplot for microplot-level slots, else subplot); 1 at real records
    psamp = np.where(real, 1.0, np.clip(np.nan_to_num(np.where(micro, fmp, fsp), nan=0.0), 0.0, 1.0))
    sampled = psamp > 0
    fate = seq.terminal_fate.fillna('').to_numpy(str)
    end_hidden = seq.end_hidden.fillna(False).to_numpy(bool) if 'end_hidden' in seq else np.zeros(N, bool)
    dead_md = pd.to_datetime(seq.dead_md); s0_md = pd.to_datetime(seq.s0_md); md = pd.to_datetime(seq.measdate)
    agent = seq.dead_agent.to_numpy(float)
    # definitive end slot (first slot at which the tree is gone) and its cause
    is_dead_end = (md >= dead_md).to_numpy() & ~end_hidden                                       # first slot ON OR AFTER the dead record
    has_end = 'end_cause' in seq                                                                   # D72 frames date every end, inferred removals too
    is_inf_cut = np.isin(fate, ['harvest_inferred', 'disappeared_inferred_removal']) & (kind == 'post') & ~end_hidden & (not has_end)
    is_moved = (fate == 'censored_moved') & (md >= s0_md).to_numpy() & ~end_hidden
    end_here = is_dead_end | is_moved
    first_post = (kind == 'post') & (pos == L_ + 1)
    end_here = end_here | (is_inf_cut & first_post)
    endpos = per_tree_minmax(end_here, 'min'); EP = endpos[tid]
    cause_cut = (seq.end_cause.to_numpy(object) == 'cut') if has_end else (np.isin(fate, CUT_FATES) | (agent == 80))   # D72: the cause from tree_end
    tree_cause = pd.Series(np.where(cause_cut, 1, 0), index=tid).groupby(level=0).max().reindex(range(n)).fillna(0).to_numpy().astype(int)
    tree_moved = pd.Series(fate == 'censored_moved', index=tid).groupby(level=0).max().reindex(range(n)).fillna(False).to_numpy(bool)
    # existence evidence
    ev = np.zeros(N, int)
    e_known = seq.e_known.fillna(False).to_numpy(bool) if 'e_known' in seq else np.zeros(N, bool)
    drop_false = seq.drop_false.fillna(False).to_numpy(bool) if 'drop_false' in seq else np.zeros(N, bool)
    ev[(pos >= F_) & (pos <= L_)] = EV['true_hard']                                         # debut -> last visible record, gaps included
    ev[hid & e_known] = EV['true_hard']
    clean_pre = (pos < F_) & micro & np.isin(rcd, [1, 2]) & sampled & (np.nan_to_num(fmp, nan=0) >= 1.0) & ~drop_false & (kind == 'pre')
    ev[clean_pre] = EV['false_soft']
    missed_prev = (pos == F_ - 1) & np.isin(rcd, [3, 6, 7]) & sampled & ~hid
    ev[missed_prev] = EV['true_soft']
    ev[(EP >= 0) & (pos >= EP)] = EV['false_hard']
    shrank = (fate == 'censored_shrank') & (md == s0_md).to_numpy() & ~end_hidden
    ev[shrank] = EV['true_soft']
    # missingness mode for unrecorded slots
    mode = np.full(N, MODE['cutoff'])
    mode[(pos > F_) & (pos < L_)] = MODE['ignore']                                          # gaps: exist, no cutoff penalty
    mode[~sampled] = MODE['ignore']
    post = pos > L_
    ign_after = np.isin(fate, ['censored_procedural', 'censored_procedural_unrecorded', 'censored_shrank', 'censored_nonsampled']) | end_hidden   # am. 5: code 9 = no information
    mode[post & ign_after] = MODE['ignore']
    if d90: mode[d90cut & post & sampled] = MODE['cutoff']                                         # D90 item 2 (D65 am. 1 / 5): no graduate found -> below 5 in or gone
    mode[missed_prev] = MODE['missed']
    # pre-debut visits that carry NO information (user): procedural change (8) / previously non-sampled area (9): all earlier visits;
    # missed tallies (3 / 6 / 7): every visit BEFORE the missed one (the tree may have been missed earlier too; inferred back)
    pre_ = pos < F_
    mode[pre_ & np.isin(rcd, [8, 9])] = MODE['ignore']
    mode[pre_ & np.isin(rcd, [3, 6, 7]) & (pos < F_ - 1)] = MODE['ignore']
    mode[~np.isnan(lo)] = MODE['interval']
    own_ba = np.where(rec_any, seq.own_ba.fillna(0).to_numpy(), 0.0); own_tpa = np.where(rec_any, seq.tpa.fillna(0).to_numpy(), 0.0)
    dt = t.groupby([seq[c] for c in K_], sort=False).diff().fillna(5.0).to_numpy()
    tr_ = np.stack([seq[c].fillna(0).to_numpy(float) for c in ('trtcd1', 'trtcd2', 'trtcd3')], 1)
    ds_ = np.stack([seq[c].fillna(0).to_numpy(float) for c in ('dstrbcd1', 'dstrbcd2', 'dstrbcd3')], 1)
    cov = dict(comp=np.log1p(np.clip(seq.sub_ba.fillna(0).to_numpy() - own_ba, 0, None)) / 5,
               stems=np.log1p(np.clip(seq.sub_tpa.fillna(0).to_numpy() - own_tpa, 0, None)) / 8,
               tma=seq.tm_anom.to_numpy(float) / 0.5, ppa=seq.pp_anom.to_numpy(float) / 0.1, vpa=seq.vp_anom.to_numpy(float) / 0.5,
               nbs=seq.nb_inc_sub.to_numpy(float) * 10, mnbs=seq.nb_inc_sub.notna().to_numpy(float),
               nbp=seq.nb_inc_plt.to_numpy(float) * 10, mnbp=seq.nb_inc_plt.notna().to_numpy(float),
               nbn=np.log1p(seq.nb_n_plt.fillna(0).to_numpy(float)) / 3,
               can=seq.canopy_pct.to_numpy(float) / 100, mcan=seq.canopy_pct.notna().to_numpy(float), tyr=t.to_numpy() / 20, dt=dt / 10,
               # D55 am. 7: subplot area share carrying each code group (prep trt_s* / dst_s*); legacy frames: the slot's own codes, 0 / 1
               **{f'trt{c}': (seq[f'trt_s{c}'].fillna(0).to_numpy(float) if f'trt_s{c}' in seq else ((tr_ >= c) & (tr_ < c + 10)).any(1).astype(float)) for c in TRT},
               **{f'dst{c}': (seq[f'dst_s{c}'].fillna(0).to_numpy(float) if f'dst_s{c}' in seq else ((ds_ >= c) & (ds_ < c + 10)).any(1).astype(float)) for c in DST})
    # completion span (user): unsampled visits are completed only when sandwiched between the tree's sampled visits
    sfirst = per_tree_minmax(sampled, 'min'); slast = per_tree_minmax(sampled, 'max')
    in_span = (pos >= sfirst[tid]) & (pos <= slast[tid])
    # D54 am. 5: damage observations at VISIBLE real records only (masked like any measurement); DAMAGE_AGENT_CD recorded 2013+
    dcodes = np.stack([seq[c].to_numpy(float) if c in seq else np.full(N, np.nan) for c in ('dmg1', 'dmg2', 'dmg3')], 1)
    m_dmg = real & ~np.isnan(dcodes[:, 0])
    dgrp = np.floor(np.nan_to_num(dcodes, nan=0) / 10000).astype(int)
    dmg = np.stack([((dgrp == g).any(1) & m_dmg).astype(float) for g in DMG_GROUPS], 1)
    aht = seq.actualht.to_numpy(float) if 'actualht' in seq else np.full(N, np.nan)
    m_brk = real & ~np.isnan(aht) & ~np.isnan(ht); brk = (m_brk & (aht < ht)).astype(float)
    tcl = seq.treeclcd.to_numpy(float) if 'treeclcd' in seq else np.full(N, np.nan)
    m_cl = real & np.isin(tcl, [2, 3, 4]); cl = np.where(m_cl, np.clip(np.nan_to_num(tcl, nan=2) - 2, 0, 2), 0)
    lgD = np.log(np.clip(np.nan_to_num(dia, nan=1.0), 0.05, None)); lgH = np.log(np.clip(np.nan_to_num(ht, nan=4.5), 1.0, None))
    X = dict(lD=mat(lgD), lH=mat(lgH),
             mD=mat(mD), mH=mat(mH), cr=mat(np.where(mcr, seq.cr.to_numpy(float) / 100, 0)), mcr=mat(mcr),
             cc=mat(np.where(mcc, seq.cclcd.to_numpy(float), 0)), mcc=mat(mcc), v=mat(np.ones(N)), hid=mat(hid), real=mat(real),
             sampled=mat(sampled), psamp=mat(psamp), llim=mat(np.log(limit - HALF_UNIT)), llo=mat(np.log(lo - HALF_UNIT), -20.0), fmp=mat(fmp),
             lex=mat(np.log(thr_micro - HALF_UNIT)),                                                   # existence = qualifies at the smallest level
             ev=mat(ev), mode=mat(mode), cov=np.stack([mat(np.zeros(N) if nohand and c in HAND_NB else cov[c]) for c in COV] + ([mat(x) for x in nf_channels(seq)] if nbf else []) + ([mat(x) for x in ev_channels(seq, t)] if evy else []), -1),
             in_span=mat(in_span),
             dmg=np.stack([mat(dmg[:, j]) for j in range(len(DMG_GROUPS))], -1), m_dmg=mat(m_dmg), brk=mat(brk), m_brk=mat(m_brk),
             cl=mat(cl), m_cl=mat(m_cl))
    st = g.head(1)
    if ceil_rules(vocab):                                                                            # D97 am. 5: the species' reference sizes, from the fitting rows only
        if 'ceil_ref' not in vocab:
            assert new_vocab, 'the reference sizes are made with the vocabulary, from the fitting rows: this vocabulary has the rule but not the sizes'
            vocab['ceil_ref'] = ceil_reference(seq.spcd.to_numpy(float), seq.spgrpcd.to_numpy(float), dia, ht, mD, mH)
    def ids(c): return st[c].map(vocab[c]).fillna(0).astype(int).to_numpy()
    def z_(c): mu, sd = vocab['_norm'][c]; return np.nan_to_num((st[c].to_numpy(dtype=float) - mu) / sd, nan=0.0)
    asp = np.deg2rad(st.aspect.fillna(0).to_numpy(dtype=float)); flat = st.slope.fillna(0).to_numpy(dtype=float) < 5
    rc0 = pd.Series(rcd, index=tid).groupby(level=0).first().reindex(range(n)).to_numpy()
    tmax = lambda a_: pd.Series(np.asarray(a_, float), index=tid).groupby(level=0).max().reindex(range(n)).fillna(0).to_numpy()
    revised = st.sp_revised.fillna(False).astype(float).to_numpy() if 'sp_revised' in st else np.zeros(n)
    summ = np.stack([revised, tmax(m_dmg), tmax(dmg.sum(1) > 0), tmax(dmg[:, 0]), tmax(dmg[:, 1]), tmax(dmg[:, 4]), tmax(dmg[:, 8]),
                     tmax(brk), tmax(m_cl & (cl > 0))], 1)          # visible records only; 'damage ever recorded' disambiguates 0 (pre-2013)
    S = dict(sp=ids('spgrpcd'), l3=ids('epa_l3'), maj=ids('major_spgrpcd'), fty=ids('fortypcd'),
             scl=np.clip(st.siteclcd.fillna(0).to_numpy(dtype=float), 0, 7).astype(int), phy=np.clip(st.physclcd.fillna(0).to_numpy(dtype=float), 0, 49).astype(int),
             snum=np.stack([st.planted.fillna(False).astype(float).to_numpy(), z_('sicond'), st.sicond.isna().to_numpy(float), z_('slope'),
                            np.where(flat, 0, np.sin(asp)), np.where(flat, 0, np.cos(asp)), z_('tm_n'), z_('pp_n'), z_('vp_n')], 1),
             summ=summ, spc=ids('spcd'),
             rcd=np.nan_to_num(rc0, nan=0).clip(0, 9).astype(int), f=f_idx, l=l_idx, cause=tree_cause, moved=tree_moved.astype(int),
             ndef=(endpos >= 0).astype(int))
    longs = ('spc', 'sp', 'l3', 'maj', 'fty', 'scl', 'phy', 'rcd', 'f', 'l', 'cause', 'moved', 'ndef')
    if ceil_rules(vocab): S['cref'] = ceil_lookup(vocab['ceil_ref'], st.spcd.to_numpy(float), st.spgrpcd.to_numpy(float))   # [n, 2] log reference (DIA, HT)
    if trig: X['evf'] = np.stack([mat(x) for x in evf_features(seq)], -1)                           # D96: [n, T, NEVF], what the trigger's prior reads
    if evtr: X['evt'] = mat(evt_flags(seq))                                                         # D95: a recorded event in the interval ending at the slot
    if d90: X['old_list'] = mat(seq.old_list.fillna(False).to_numpy(bool))                          # D90 item 3: stand totals use one list per visit
    T = {k: torch.tensor(np.array(v), dtype=torch.long if k in longs else torch.float32) for k, v in {**X, **S}.items()}
    T['ev'] = T['ev'].long(); T['mode'] = T['mode'].long(); T['cl'] = T['cl'].long()
    if pool:                                                                                         # D91: the other trees' records per slot
        ni, nc = neighbour_index(seq, CONTEXT); nbi = np.zeros((n, T_MAX, NB_M), np.int32); nbi[tid, pos] = ni
        T['nbi'] = torch.from_numpy(nbi); T['nbc'] = torch.tensor(mat(np.log1p(nc) / 3)); T['ctx_uid'] = torch.full((n,), CONTEXT.uid, dtype=torch.long)
        if plotp:                                                                                    # D93: the plot's other subplots, one table row per subplot visit
            CONTEXT.plot_tables(); pid = seq[SUBP_K + ['invyr']].merge(CONTEXT.pv_keys, on=SUBP_K + ['invyr'], how='left')._pid.fillna(0).to_numpy(np.int64)
            pvi = np.zeros((n, T_MAX), np.int32); pvi[tid, pos] = pid; T['pvi'] = torch.from_numpy(pvi); T['pvc'] = torch.tensor(mat(np.log1p(CONTEXT.pvn[pid]) / 3))
            T['spcd_raw'] = torch.tensor(np.nan_to_num(st.spcd.to_numpy(float), nan=-1).astype(np.int64))
    return T, vocab, seq.assign(_tid=tid, _pos=pos)

def sub(B, ix): return {k: v[ix] for k, v in B.items()}

# ------------------------------------------------------------------------------------------------------------------------------ model
class Static(nn.Module):
    """Per-tree statics -> 64-d token. use_summ: the per-tree record summaries (species revised, damage / broken / cull ever recorded) are
    functions of the tree's OWN record sequence (they leak its survival: D55 am. 4) -> encoder only, never the prior / decoder."""
    def __init__(s, nsp, nl3, nmaj, nfty, nspc, use_summ=True, d=D_MODEL):
        super().__init__()
        s.use_summ = use_summ
        s.e = nn.ModuleList([nn.Embedding(nsp + 1, 8), nn.Embedding(nl3 + 1, 4), nn.Embedding(nmaj + 1, 2), nn.Embedding(nfty + 1, 4),
                             nn.Embedding(8, 3), nn.Embedding(50, 3), nn.Embedding(nspc + 1, 8)])   # + species (resolved SPCD); unseen -> 0
        s.out = nn.Linear(8 + 4 + 2 + 4 + 3 + 3 + 8 + 9 + (NSUMM if use_summ else 0), d)
    def forward(s, B):
        x = [s.e[0](B['sp']), s.e[1](B['l3']), s.e[2](B['maj']), s.e[3](B['fty']), s.e[4](B['scl']), s.e[5](B['phy']), s.e[6](B['spc']), B['snum']]
        return s.out(torch.cat(x + ([B['summ']] if s.use_summ else []), -1))

def tenc(d, layers=2):
    return nn.TransformerEncoder(nn.TransformerEncoderLayer(d, 4, 2 * d, dropout=0.0, batch_first=True, norm_first=True), layers,
                                 enable_nested_tensor=False)

NQ = 15 + len(EV) + len(MODE)

class NIMIWAE56(nn.Module):
    """censor: 'known' (FIA design rule as an observed inequality, no learned missingness) | 'mar' (existence labels only).
    growth: 'flex' (per-slot increments from the decoder on z + context) | 'struct' (Δt · exp(vigour(z) + g(size, species) + c(context)))."""
    def __init__(s, nsp, nl3, nmaj, nfty, nspc, censor='known', growth='flex', noise=True, prior_ctx=False, d_model=D_MODEL, layers=2, nbfate=False, pool=False, evyr=False, plot=False):
        super().__init__()
        assert censor in ('known', 'mar') and growth in ('flex', 'struct', 'cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx', 'crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd') + CEIL + HIER
        assert growth in ('flex', 'struct') or not noise, 'the D92 growth laws have no process noise'
        s.censor, s.growth, s.noise, s.prior_ctx = censor, growth, noise, prior_ctx
        s.pool = pool; s.plot = plot; s.dist = growth in DIST                                        # D96: a tree-level disturbance latent per interval
        s.ceil = growth in CEIL                                                                      # D97: one ceiling per tree (a tree effect on a prior from the inputs that are not the tree's own)
        s.hier = growth in HIER; s.lat = s.ceil or s.hier                                            # D98; lat: the form has tree effects that are latents (2 for a ceiling, 3 for D98)
        s.nbfate, s.evyr = nbfate, evyr
        nc = s.ncov = NCOV + (NNF if nbfate else 0) + (NEV if evyr else 0)                           # D90 neighbour fates, D92 event years: optional channels widen every covariate input
        d = s.d_model = d_model; s.n_layers = layers                                                  # D82: width and depth (defaults: the D55-D80 network)
        s.st_q = Static(nsp, nl3, nmaj, nfty, nspc, d=d); s.ercd = nn.Embedding(10, 4); s.ecc = nn.Embedding(6, 3)
        s.qin = nn.Linear(nc + NQ + 4 + 3 + NDQ, d); s.qtr = tenc(d, layers); s.qout = nn.Linear(d, 2 * DZ)
        s.st_p = Static(nsp, nl3, nmaj, nfty, nspc, use_summ=False, d=d)                         # am. 4: no tree-own summaries
        s.prior = nn.Sequential(nn.Linear(d, d), nn.GELU(), nn.Linear(d, 2 * DZ))
        if prior_ctx:                                                                                 # D57: prior over the known context sequence
            s.pin = nn.Linear(nc, d); s.ptr = tenc(d, layers)
        s.din = nn.Linear(nc, d); s.dz = nn.Linear(DZ, d); s.dtr = tenc(d, layers)
        s.dout = nn.Linear(d, 2 + 3 + 1 + 5 + len(DMG_GROUPS) + 1 + 3)            # dD, dH (flex) | (survive, die, cut) | cr | cclcd | damage | broken | cull
        with torch.no_grad():
            s.dout.bias.zero_(); s.dout.bias[0] = -0.5; s.dout.bias[1] = 1.5; s.dout.bias[2] = 3.0
        if growth == 'cr':                                                            # D92: Chapman-Richards in state form; dout[0:2] = initial size, then the ceiling's excess
            s.grk = nn.Linear(d, 2); s.grp = nn.Embedding(nspc + 1, 2)                # rate per year (DIA, HT) from the decoder state; log shape per species
            with torch.no_grad(): s.grk.weight.mul_(0.1); s.grk.bias.fill_(-3.0); s.grp.weight.fill_(0.5)   # starts near k = 0.05 / yr, p = 1.65
        if growth == 'crx':                                                           # D92 am. 3: Chapman-Richards with a regime kept for the tree's life and one change point per interval
            s.grk = nn.Linear(d, 2); s.gra = nn.Linear(d, 2); s.grp = nn.Embedding(nspc + 1, 2)   # per tree (first slot's state): log rate per year, log of the ceiling's excess over the initial size; log shape per species
            s.evs = nn.Linear(d, 1); s.evc = nn.Linear(d, 4)                          # per interval: the split (logit) and the change in (log rate DIA, HT; log excess DIA, HT)
            with torch.no_grad():
                s.grk.weight.mul_(0.1); s.grk.bias.fill_(-3.0); s.gra.weight.mul_(0.1); s.gra.bias.copy_(torch.tensor([1.6, 3.0])); s.grp.weight.fill_(0.5)   # k = 0.05 / yr, ceiling 5 in / 20 ft above the start, p = 1.65
                s.evs.weight.mul_(0.1); s.evs.bias.zero_(); s.evc.weight.zero_(); s.evc.bias.zero_()                                        # starts with no change: one regime per tree
        if growth in ('crp', 'cre', 'crd'):                                                  # D95: Chapman-Richards with one regime per tree (crp) or a new one only at a recorded event (cre)
            s.grk = nn.Linear(d, 2); s.gra = nn.Linear(d, 2); s.grp = nn.Embedding(nspc + 1, 2)   # a regime: log rate per year and log of the ceiling's excess (DIA, HT); log shape per species
            with torch.no_grad(): s.grk.weight.mul_(0.1); s.grk.bias.fill_(-3.0); s.gra.weight.mul_(0.1); s.gra.bias.copy_(torch.tensor([1.6, 3.0])); s.grp.weight.fill_(0.5)
        if growth in ('cfp', 'cfe', 'cfd'):                                                  # D95: the time-true cell with one regime per tree (cfp) or a new one only at a recorded event (cfe)
            s.ct_x = nn.Linear(d, CFC_M); s.ct_f = nn.Linear(d, CFC_M); s.ct_h = nn.Linear(d, CFC_M); s.ct_o = nn.Linear(CFC_M, 2)   # initial state; a regime: relaxation rate and target; the growth rate
            with torch.no_grad(): s.ct_o.bias.copy_(torch.tensor([0.46, 3.37]))
        if growth in ('cra', 'crk', 'csa', 'csk'):                                    # D97: the rate of the tree's clock (log, per year: DIA, HT) from the first slot's state
            s.grk = nn.Linear(d, 2)
            with torch.no_grad(): s.grk.weight.mul_(0.1); s.grk.bias.fill_(-4.6)      # k = 0.01 / yr: about 0.16 in / yr for a 5 in tree under a 30 in ceiling
        if growth in ('cra', 'crk'):
            s.grp = nn.Embedding(nspc + 1, 2)                                         # Chapman-Richards: log shape per species
            with torch.no_grad(): s.grp.weight.fill_(0.5)
        if growth in ('csa', 'csk'):                                                  # the species curve: a common spline plus a species offset, both starting at the identity
            s.cs_g = nn.Parameter(torch.zeros(2, 3 * NSB - 1)); s.cs_e = nn.Embedding(nspc + 1, 2 * (3 * NSB - 1))
            with torch.no_grad(): s.cs_e.weight.zero_()
        if growth in ('cfa', 'cfk'):                                                  # the time-true cell (as cfp): starting state, target, relaxation rate, growth rate
            s.ct_x = nn.Linear(d, CFC_M); s.ct_f = nn.Linear(d, CFC_M); s.ct_h = nn.Linear(d, CFC_M); s.ct_o = nn.Linear(CFC_M, 2)
            with torch.no_grad(): s.ct_o.bias.copy_(torch.tensor([0.46, 3.37]))
        if s.ceil:                                                                    # log A = m + s r per dimension (DIA, HT); r ~ N(0, 1) is the tree effect
            s.c_m = nn.Linear(d + 2, 2); s.c_s = nn.Linear(d + 2, 2); s.c_net = nn.Linear(d, 4)   # mean and spread from the non-tree inputs; q(r | tree state): mean, log variance
            with torch.no_grad():                                                     # am. 5: the mean starts at the reference size, the spread at half its bound
                s.c_m.weight.mul_(0.1); s.c_m.bias.fill_(math.log(-math.log(CEIL_LO) / math.log(CEIL_HI))); s.c_s.weight.zero_(); s.c_s.bias.zero_()
                s.c_net.weight.zero_(); s.c_net.bias.zero_()                           # q starts at the prior
        if s.hier:                                                                    # D98: everything about growth comes from the conditions, the recorded events and three capped tree effects
            s.h_c = nn.Sequential(nn.Linear(d + 2 + 6, d), nn.GELU())                 # the conditions: prior token, the stand's canopy cover (mean, any), crown class at the first visible record
            s.h_p = nn.Linear(d, 5); s.h_beta = nn.Embedding(nspc + 1, 1)             # tree-effect spread, fade, response-strength spread (raw), height intercept, height-offset spread (raw); height slope per species
            s.h_ev = nn.Linear(d + 6, (2 if growth == 'hir' else H_STATE) * NEVF)     # the response per event feature, from the conditions and the crown class before the event's visit
            s.c_net = nn.Linear(d, 6)                                                 # q(tree effects | tree state): rate, response strength, height offset: mean, log variance
            if growth == 'hir': s.h_b = nn.Linear(d, 2)                               # log population rate (in / yr), slowdown (raw)
            else: s.h_x = nn.Linear(d, 3 * H_STATE); s.h_o = nn.Linear(H_STATE, 1)    # the cell: starting state, target, relaxation (raw); the population rate read from the state
            with torch.no_grad():
                s.h_p.weight.mul_(0.1); s.h_p.bias.copy_(torch.tensor([0.0, -0.69, 0.0, 0.22, 0.0])); s.h_beta.weight.fill_(-0.405);   # the height curve starts at 49 ft for a 7 in tree (slope 0.6)
                s.h_ev.weight.zero_(); s.h_ev.bias.zero_(); s.c_net.weight.zero_(); s.c_net.bias.zero_()
                if growth == 'hir': s.h_b.weight.mul_(0.1); s.h_b.bias.copy_(torch.tensor([math.log(0.15), -0.49]))   # 0.15 in / yr, slowing 3.8 % a year (measured)
                else: s.h_x.weight.mul_(0.1); s.h_x.bias.zero_(); s.h_o.weight.mul_(0.1); s.h_o.bias.fill_(-1.82)       # a population rate of 0.15 in / yr
        if growth in ('cre', 'cfe', 'crd', 'cfd', 'crk', 'cfk', 'csk'):
            s.evs = nn.Linear(d, 1)                                                   # the split of a flagged interval (logit)
            with torch.no_grad(): s.evs.weight.mul_(0.1); s.evs.bias.zero_()
        if s.dist:                                                                    # D96: severity g = clip(a, 0, 1), a ~ N(G_M0 + w . e, 1) per interval
            s.g_w = nn.Linear(d, NEVF)                                                # the prior's weights on the event features, per tree (static token); softplus: an event can only raise it
            s.g_fx = nn.Parameter(torch.zeros(2 + len(DMG_GROUPS) + 1))               # softplus: what g adds to the logits of die, cut | each damage group | broken top
            s.g_net = nn.Sequential(nn.Linear(d + DZ + NEVF, d), nn.GELU(), nn.Linear(d, 2))   # q(a_t | slot state, z, e_t): mean, log variance
            with torch.no_grad(): s.g_w.weight.zero_(); s.g_w.bias.zero_(); s.g_net[-1].weight.zero_(); s.g_net[-1].bias.copy_(torch.tensor([G_M0, 0.0]))   # q starts at the background prior
        if growth in ('cft', 'cftx'):                                                 # D92 am. 8: a cell true to time (cftx, am. 10: with a split per interval). From the decoder state alone: relaxation rate and target; the size integrates a positive rate
            s.ct_f = nn.Linear(d, CFC_M); s.ct_h = nn.Linear(d, CFC_M); s.ct_o = nn.Linear(CFC_M, 2)
            with torch.no_grad(): s.ct_o.bias.copy_(torch.tensor([0.46, 3.37]))       # rates per decade: about 0.95 in and 3.4 ft, the flex start over a 5-yr interval
            if growth == 'cftx':
                s.evs = nn.Linear(d, 1)                                               # the split (logit) per interval
                with torch.no_grad(): s.evs.weight.mul_(0.1); s.evs.bias.zero_()
        if growth in ('cfc', 'cfcx'):                                                 # D92: closed-form continuous-time cell between the transformer and the increments (cfcx, am. 5: with a split per interval)
            s.cf_b = nn.Linear(CFC_M + d, CFC_M); s.cf_f = nn.Linear(CFC_M, CFC_M); s.cf_g = nn.Linear(CFC_M, CFC_M); s.cf_h = nn.Linear(CFC_M, CFC_M); s.cf_o = nn.Linear(CFC_M, 2)
            with torch.no_grad(): s.cf_o.bias.copy_(torch.tensor([-0.5, 1.5]))        # the increments start where flex starts
            if growth == 'cfcx':
                s.evs = nn.Linear(d, 1)                                               # the split (logit) per interval
                with torch.no_grad(): s.evs.weight.mul_(0.1); s.evs.bias.zero_()
        if growth == 'struct':                                                        # shared responses + per-tree vigour
            s.gv = nn.Linear(DZ, 2)                                                   # vigour (log scale) for DIA, HT
            s.gs = nn.Sequential(nn.Linear(2 + 8, 32), nn.GELU(), nn.Linear(32, 2))   # size response: [log D_prev, log H_prev, species emb]
            s.gsp = nn.Embedding(nspc + 1, 8)
            s.gc = nn.Sequential(nn.Linear(nc + d, 64), nn.GELU(), nn.Linear(64, 2))   # context response (no z)
            s.g0 = nn.Linear(DZ + d, 2)                                               # initial size at slot 0 (DIA may be < 1 in)
            with torch.no_grad():
                for m_ in (s.gs[-1], s.gc[-1]): m_.weight.zero_(); m_.bias.zero_()
                s.gv.bias.copy_(torch.tensor([math.log(0.1), math.log(0.8)])); s.g0.bias.copy_(torch.tensor([0.0, 2.0]))
        if pool: s.l2q = Level2(nc, d, plot); s.l2p = Level2(nc, d, plot)                                     # D91: one for the encoder, one for the decoder
        s.lsdisc, s.lsH, s.lscr = nn.Parameter(torch.tensor(-4.0)), nn.Parameter(torch.tensor(-2.0)), nn.Parameter(torch.tensor(-2.0))
        s.lrho = nn.Parameter(torch.tensor(-2.0))
        if noise:                                                                                     # D56: process noise + encoder 2
            s.lsu = nn.Parameter(torch.full((2,), math.log(0.3)))                                     # σ_D, σ_H (log)
            s.u_net = nn.Sequential(nn.Linear(d + DZ, d), nn.GELU(), nn.Linear(d, 4))               # per slot: μ_u (2), log σ²_u (2)
            with torch.no_grad(): s.u_net[-1].weight.zero_(); s.u_net[-1].bias.zero_()                # starts at the prior
    def born_gate(s, lp1, lp0, z, B):
        return lp1, lp0, torch.ones_like(lp1, dtype=torch.bool)
    def extra_lw(s, lDp, z, B, mp, lp):
        return 0.0
    def cutoff_term(s, xt, ps, z, B):
        """log P(no record) at a sampled, unrecorded slot: the spot was sampled with probability p_s, and a sampled tree is missed only below the limit"""
        psc = ps.clamp(1e-6, 1 - 1e-6)                                                               # both where-branches finite (gradients)
        return torch.where(ps >= 1, F.logsigmoid(-xt), torch.logaddexp(torch.log(psc) + F.logsigmoid(-xt), torch.log1p(-psc)))
    def height_ll(s, lHp, B):
        """log density of measured log HT given the latent path [K, n, T] (unmasked). D74 hook; base: Gaussian with one learned scale."""
        return -0.5 * ((B['lH'][None] - lHp) / torch.exp(s.lsH)) ** 2 - s.lsH - 0.5 * math.log(2 * math.pi)
    def sample_z(s, mq, lq, K):
        """K draws from q(z | x) and their log density: (z [K, n, DZ], log q [K, n]). D73 hook; base: the diagonal Gaussian."""
        z = mq + torch.exp(0.5 * lq) * torch.randn(K, *mq.shape, device=mq.device)
        return z, s.log_qz(z, mq, lq)
    def log_qz(s, z, mq, lq, detach=False):
        """log q(z | x) [K, n] at given z. detach: the q parameters held fixed while z keeps its path (the DReG density)."""
        if detach: mq, lq = mq.detach(), lq.detach()
        return (-0.5 * (z - mq) ** 2 / torch.exp(lq) - 0.5 * lq - 0.5 * math.log(2 * math.pi)).sum(-1)
    def enc_params(s):
        mods = (s.st_q, s.ercd, s.ecc, s.qin, s.qtr, s.qout) + ((s.u_net,) if s.noise else ()) + ((s.l2q,) if s.pool else ()) + ((s.g_net,) if s.dist else ()) + ((s.c_net,) if s.lat else ())
        return [p for m in mods for p in m.parameters()]
    def qu(s, hs, z, params=None):
        """q(u_t | z, x_obs, r): hs [n, T, d] per-slot encoder states, z [K, n, DZ] -> μ_u, log σ²_u [K, n, T, 2].
        params: a (detached) parameter dict for the DReG density (stop-gradient on the weights, z keeps its path)."""
        K = z.shape[0]
        x = torch.cat([hs[None].expand(K, -1, -1, -1), z[:, :, None].expand(-1, -1, T_MAX, -1)], -1)
        o = s.u_net(x) if params is None else functional_call(s.u_net, params, (x,))
        mu, lv = o.chunk(2, -1); return mu, lv.clamp(-8, 2)
    def z_dec(s, z):
        """the part of z the decoder (and the disturbance posterior) may read; base: all of it"""
        return z
    def g_prior(s, B):
        """D96: the prior mean of a [n, T]: the fixed background plus non-negative weights (per tree) on the interval's recorded event features"""
        return G_M0 + (F.softplus(s.g_w(s.st_p(B)))[:, None] * B['evf']).sum(-1)
    def g_iv(s, B):
        """D96: the intervals that carry the latent [n, T]: every valid slot but the first"""
        iv = B['v'].clone(); iv[:, 0] = 0.0; return iv
    def qg(s, hs, z, B, params=None):
        """D96: q(a_t | x): hs [n, T, d] per-slot encoder states, z [K, n, DZ] -> mean, log variance [K, n, T]. params: a detached parameter
        dict for the DReG density (stop-gradient on the weights, z keeps its path)."""
        K = z.shape[0]
        x = torch.cat([hs[None].expand(K, -1, -1, -1), s.z_dec(z)[:, :, None].expand(-1, -1, T_MAX, -1), B['evf'][None].expand(K, -1, -1, -1)], -1)
        o = s.g_net(x) if params is None else functional_call(s.g_net, params, (x,))
        return o[..., 0], o[..., 1].clamp(-8, 2)
    def ceil_prior(s, B):
        """D97: mean and spread [n, 2] of the log ceiling (DIA, HT) from what is not specific to the tree: the prior token (species, site,
        climate normals, soil, ...) and the stand's crown cover (its mean over the lineage's visits with a record, and whether any has one).
        am. 5: the mean is the species' reference size (B['cref'], from the fitting rows) times an adjustment within [CEIL_LO, CEIL_HI]; the
        spread is at most CEIL_S"""
        can = torch.nan_to_num(B['cov'][..., COV.index('can')]); mc = B['cov'][..., COV.index('mcan')] * B['v']; nc = mc.sum(1)
        c = torch.cat([s.st_p(B), ((can * mc).sum(1) / nc.clamp(min=1.0))[:, None], (nc > 0).float()[:, None]], -1)
        lo, hi = math.log(CEIL_LO), math.log(CEIL_HI)                                 # am. 5: anchored at the species' reference size, the adjustment and the spread bounded
        return B['cref'] + lo + (hi - lo) * torch.sigmoid(s.c_m(c)), CEIL_S * torch.sigmoid(s.c_s(c))
    def ceil_A(s, B, r):
        """D97: the ceilings [K, n, 2] at tree effects r [K, n, 2]"""
        m_, s_ = s.ceil_prior(B); return torch.exp(m_[None] + s_[None] * r)
    def qr(s, hq, params=None):
        """D97: q(r | x): hq [n, d] the encoder's tree state -> mean, log variance [n, 2]"""
        o = s.c_net(hq) if params is None else functional_call(s.c_net, params, (hq,)); k = o.shape[-1] // 2
        return o[..., :k], o[..., k:].clamp(-8, 2)
    def hier_pop(s, B):
        """D98: what the population gives a tree (nothing here reads the tree's records but its crown class): dict of
        cc0 [n] crown class at the first visible record, ccev [n, T] the most recent visible crown class before each visit (else cc0), and from
        the conditions (prior token, canopy, cc0): sf the tree-effect spread as a share of the population rate (<= H_S), ph the fade per year
        (<= H_PHI), sig the spread of the response strength (<= H_SIG), alpha / beta / sh the height curve's intercept, slope (per species,
        positive) and offset spread (<= H_SH); hir: b the population rate (in / yr), lam the slowdown per year (<= H_LAM); hic: x0, h the
        starting state and target [n, H_STATE] (within [-1, 1]), f the relaxation per year (<= H_F); and the responses to the recorded
        events of each interval: hir: a [n, T] the step (|a| <= H_A in / yr) and mm1 [n, T] the factor minus 1 (factor within 1/3..3);
        hic: dl [n, T, H_STATE] the shift of the target. All 0 where nothing is recorded."""
        n = B['v'].shape[0]; cc, mcc = B['cc'].long().clamp(0, 5), B['mcc'] * B['v']; has = mcc.sum(1) > 0
        cc0 = cc.gather(1, torch.argmax(mcc, 1)[:, None])[:, 0] * has.long(); seen, cur, ccev = torch.zeros(n, dtype=torch.bool, device=cc.device), cc0.clone(), []
        for t in range(T_MAX):
            ccev.append(torch.where(seen, cur, cc0)); m = mcc[:, t] > 0; cur = torch.where(m, cc[:, t], cur); seen = seen | m
        ccev = torch.stack(ccev, 1)
        can = torch.nan_to_num(B['cov'][..., COV.index('can')]); mc = B['cov'][..., COV.index('mcan')] * B['v']; nc = mc.sum(1)
        phi = s.h_c(torch.cat([s.st_p(B), ((can * mc).sum(1) / nc.clamp(min=1.0))[:, None], (nc > 0).float()[:, None], F.one_hot(cc0, 6).float()], -1))
        p = s.h_p(phi); P = dict(cc0=cc0, ccev=ccev, sf=H_S * torch.sigmoid(p[:, 0]), ph=H_PHI * torch.sigmoid(p[:, 1]), sig=H_SIG * torch.sigmoid(p[:, 2]), alpha=H_AL[0] + (H_AL[1] - H_AL[0]) * torch.sigmoid(p[:, 3]), sh=H_SH * torch.sigmoid(p[:, 4]),
                                 beta=H_BE * torch.sigmoid(s.h_beta(B['spc'])[:, 0]))
        raw = s.h_ev(torch.cat([phi[:, None].expand(-1, T_MAX, -1), F.one_hot(ccev, 6).float()], -1)); e = B['evf']
        if s.growth == 'hir':
            q = s.h_b(phi); P.update(b=torch.exp(q[:, 0].clamp(-9.0, 1.0)), lam=H_LAM * torch.sigmoid(q[:, 1]))
            P.update(a=H_A * torch.tanh((raw[..., :NEVF] * e).sum(-1)), mm1=torch.exp(H_M * torch.tanh((raw[..., NEVF:] * e).sum(-1))) - 1)
        else:
            q = s.h_x(phi).view(n, 3, H_STATE); P.update(x0=torch.tanh(q[:, 0]), h=torch.tanh(q[:, 1]), f=H_F * torch.sigmoid(q[:, 2]))
            P.update(dl=torch.tanh((raw.view(n, T_MAX, H_STATE, NEVF) * e[:, :, None]).sum(-1)))
        return P
    def cs_params(s, B, K):
        """D97: the species curve's raw widths, heights and interior slopes per tree and dimension, [K, n, 2, .]"""
        p = (s.cs_g[None] + s.cs_e(B['spc']).view(-1, 2, 3 * NSB - 1))[None].expand(K, -1, -1, -1)
        return p[..., :NSB], p[..., NSB:2 * NSB], NF_.D_ID + p[..., 2 * NSB:]
    def q(s, B):
        m = B['mD']; cc = s.ecc(B['cc'].long().clamp(0, 5)) * B['mcc'][..., None]
        haslo = (B['mode'] == MODE['interval']).float()
        T = T_MAX; ar = torch.arange(T, device=B['v'].device)[None]
        x = torch.cat([B['cov'], torch.stack([B['lD'] * m, m, B['lH'] * B['mH'], B['mH'], B['cr'], B['mcr'], B['mcc'], B['real'], B['psamp'],
                                              B['llim'], haslo, B['llo'].clamp(min=-1) * haslo, (ar == B['f'][:, None]).float(),
                                              (ar == B['l'][:, None]).float(), B['v']], -1),
                       F.one_hot(B['ev'], len(EV)).float(), F.one_hot(B['mode'], len(MODE)).float(),
                       s.ercd(B['rcd'])[:, None].expand(-1, T, -1), cc,
                       B['dmg'], B['m_dmg'][..., None], (B['brk'] * B['m_brk'])[..., None], B['m_brk'][..., None],
                       F.one_hot(B['cl'], 3).float() * B['m_cl'][..., None], B['m_cl'][..., None]], -1)
        h = s.qin(x); cls = s.st_q(B)[:, None]
        if s.pool: h = h + s.l2q(B)
        pad = torch.cat([torch.zeros_like(B['v'][:, :1]), 1 - B['v']], 1).bool()
        oo = s.qtr(torch.cat([cls, h], 1), src_key_padding_mask=pad)
        mu, lv = s.qout(oo[:, 0]).chunk(2, -1); s._hs = oo[:, 1:]; s._hq = oo[:, 0]                  # per-slot states for encoder 2; tree state for a flow q (D73)
        return mu, lv.clamp(-8, 4)
    def p_z(s, B):
        tok = s.st_p(B)
        if s.prior_ctx:                                                                               # context only (B10: invariant to the tree's records)
            pad = torch.cat([torch.zeros_like(B['v'][:, :1]), 1 - B['v']], 1).bool()
            tok = s.ptr(torch.cat([tok[:, None], s.pin(B['cov'])], 1), src_key_padding_mask=pad)[:, 0]
        mu, lv = s.prior(tok).chunk(2, -1); return mu, lv.clamp(-6, 3)
    def mult(s, u, B):
        """Noise multipliers [K, n, T, 2] = exp(σ u − σ²/2) (1 when noise is off or u is None)."""
        if not s.noise or u is None: return None
        sg = torch.exp(s.lsu); return torch.exp(sg * u - 0.5 * sg ** 2)
    def decode(s, z, B, u=None, g=None, r=None):
        """g [K, n, T] (D96): the severity of each interval (the one ending at the slot); None: no tree is disturbed (all 0).
        r [K, n, 2] (D97): the tree effects of the ceilings; None: 0, the ceilings at their prior means"""
        K, n = z.shape[:2]; mu_ = s.mult(u, B)
        if s.ceil: A = s.ceil_A(B, torch.zeros(K, n, 2, device=z.device) if r is None else r)
        if s.hier and r is None: r = torch.zeros(K, n, 3, device=z.device)                 # D98: no tree effects: the population's path
        if s.dist: g = (torch.zeros(K, n, T_MAX, device=z.device) if g is None else g) * s.g_iv(B)[None]
        tok = s.st_p(B)
        h = s.din(B['cov'])[None] + s.dz(z)[:, :, None] + tok[None, :, None]
        if s.pool: h = h + s.l2p(B)[None]
        pad = (1 - B['v']).bool()[None].expand(K, -1, -1).reshape(K * n, T_MAX)
        hh = s.dtr(h.reshape(K * n, T_MAX, s.d_model), src_key_padding_mask=pad).reshape(K, n, T_MAX, s.d_model); o = s.dout(hh)
        nd = len(DMG_GROUPS)
        if s.growth == 'cr':                                                          # D92: a closed-form step per visit over the real interval, toward a ceiling above the current size
            dt = (B['cov'][..., COV.index('dt')] * 10.0).clamp(min=0.0) * B['v']            # years since the previous slot; 0 on padding: the path holds
            kk = F.softplus(s.grk(hh)); pp = torch.exp(s.grp(B['spc']).clamp(-1.0, 1.5))   # [K, n, T, 2] per year; [n, 2] shape per species
            Ds, Hs = [F.softplus(o[:, :, 0, 0])], [F.softplus(o[:, :, 0, 1])]
            for t in range(1, T_MAX):
                Ds.append(cr_step(Ds[-1], Ds[-1] + F.softplus(o[:, :, t, 0]) + 1e-3, kk[:, :, t, 0], pp[None, :, 0], dt[None, :, t]))
                Hs.append(cr_step(Hs[-1], Hs[-1] + F.softplus(o[:, :, t, 1]) + 1e-3, kk[:, :, t, 1], pp[None, :, 1], dt[None, :, t]))
            D, H = torch.stack(Ds, -1), torch.stack(Hs, -1)
        elif s.growth == 'crx':                                                       # D92 am. 3: the regime so far over s dt, the change, the new regime over (1 - s) dt; it carries on
            dt = (B['cov'][..., COV.index('dt')] * 10.0).clamp(min=0.0) * B['v']            # years; 0 on padding: the path holds
            lk, le = s.grk(hh[:, :, 0]), s.gra(hh[:, :, 0])                                 # [K, n, 2] (DIA, HT): the tree's regime
            pp = torch.exp(s.grp(B['spc']).clamp(-1.0, 1.5))[None]                          # [1, n, 2]
            sf = torch.sigmoid(s.evs(hh)[..., 0]); ch = s.evc(hh) * B['v'][None, :, :, None]  # split [K, n, T]; change [K, n, T, 4], none on padding
            X0 = F.softplus(o[:, :, 0, :2]); X = X0; Xs = [X0]                              # [K, n, 2]
            for t in range(1, T_MAX):
                d1 = (sf[:, :, t] * dt[None, :, t])[..., None]; d2 = ((1 - sf[:, :, t]) * dt[None, :, t])[..., None]
                Xm = cr_step(X, torch.maximum(X0 + torch.exp(le.clamp(-5.0, 6.0)), X + 1e-3), torch.exp(lk.clamp(-9.0, 0.7)), pp, d1)   # the size at the change point
                lk = lk + ch[:, :, t, :2]; le = le + ch[:, :, t, 2:]
                X = cr_step(Xm, torch.maximum(X0 + torch.exp(le.clamp(-5.0, 6.0)), Xm + 1e-3), torch.exp(lk.clamp(-9.0, 0.7)), pp, d2); Xs.append(X)
            XX = torch.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif s.growth == 'cfc':                                                       # D92: x_t = sigma(-f dt) g + (1 - sigma(-f dt)) h; increments from x_t
            dt = B['cov'][..., COV.index('dt')].clamp(min=0.0); x = torch.zeros(K, n, CFC_M, device=z.device); inc = []
            for t in range(T_MAX):
                bb = torch.tanh(s.cf_b(torch.cat([x, hh[:, :, t]], -1))); gate = torch.sigmoid(-s.cf_f(bb) * dt[None, :, t, None])
                xn = gate * torch.tanh(s.cf_g(bb)) + (1 - gate) * torch.tanh(s.cf_h(bb))
                x = torch.where(B['v'][None, :, t, None] > 0, xn, x); inc.append(F.softplus(s.cf_o(x)))
            inc = torch.stack(inc, 2); D, H = torch.cumsum(inc[..., 0] * B['v'], -1), torch.cumsum(inc[..., 1] * B['v'], -1)
        elif s.growth in ('crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd'):                  # D95: a regime is kept until a recorded event (crp / cfp: for life); D96: until the tree is disturbed, then moved by the share g
            cr_, ev_, dd_ = s.growth in ('crp', 'cre', 'crd'), s.growth in ('cre', 'cfe'), s.dist
            assert not ev_ or 'evt' in B, 'the growth forms cre / cfe need the event flag: build with the frame rule evt'
            dt = (B['cov'][..., COV.index('dt')].clamp(min=0.0) * B['v'])[None, :, :, None] * (10.0 if cr_ else 1.0)   # years (Chapman-Richards) or decades (cell); 0 on padding
            e = (B['evt'][None, :, :, None] > 0) if ev_ else (g[..., None] > 0) if dd_ else torch.zeros(1, n, T_MAX, 1, dtype=torch.bool, device=z.device)   # crp / cfp read no flag: nothing ever changes
            sf = torch.sigmoid(s.evs(hh)) if ev_ or dd_ else None                             # [K, n, T, 1]
            gg = g[..., None] if dd_ else None                                                # [K, n, T, 1]
            X = F.softplus(o[:, :, 0, :2]); Xs = [X]
            if cr_:
                lk_, le_ = s.grk(hh), s.gra(hh); lk, le, ref = lk_[:, :, 0], le_[:, :, 0], X     # the regime: log rate, log excess of the ceiling over ref (the size where the regime began)
                pp = torch.exp(s.grp(B['spc']).clamp(-1.0, 1.5))[None]
                step = lambda X_, d_: cr_step(X_, torch.maximum(ref + torch.exp(le.clamp(-5.0, 6.0)), X_ + 1e-3), torch.exp(lk.clamp(-9.0, 0.7)), pp, d_)
            else:
                f_, h_ = F.softplus(s.ct_f(hh)), torch.tanh(s.ct_h(hh)); x, f, h = torch.tanh(s.ct_x(hh[:, :, 0])), f_[:, :, 0], h_[:, :, 0]
                rate = lambda x_: F.softplus(s.ct_o(x_))
                def part(x_, d_):                                                            # relax toward the regime's target over d_ -> (growth, the state after)
                    xm = h + (x_ - h) * torch.exp(-f * d_ / 2); xn = h + (x_ - h) * torch.exp(-f * d_)
                    return d_ * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
            for t in range(1, T_MAX):
                et = e[:, :, t]; d1 = torch.where(et, sf[:, :, t] * dt[:, :, t], dt[:, :, t].expand(K, -1, -1)) if ev_ or dd_ else dt[:, :, t]; d2 = dt[:, :, t] - d1
                if cr_ and dd_:                                                              # toward this visit's regime by the share g: the log rate, and the log excess of the ceiling over the size at the change
                    Xm = step(X, d1); gt = gg[:, :, t]; ex = torch.log(torch.maximum(ref + torch.exp(le.clamp(-5.0, 6.0)), Xm + 1e-3) - Xm)
                    lk = torch.where(et, lk + gt * (lk_[:, :, t] - lk), lk); le = torch.where(et, ex + gt * (le_[:, :, t].clamp(-5.0, 6.0) - ex), le); ref = torch.where(et, Xm, ref); X = step(Xm, d2)
                elif cr_:
                    Xm = step(X, d1); lk = torch.where(et, lk_[:, :, t], lk); le = torch.where(et, le_[:, :, t], le); ref = torch.where(et, Xm, ref); X = step(Xm, d2)
                elif dd_:                                                                    # the relaxation rate and the target move by the share g; the state carries on
                    g1, xm_ = part(x, d1); gt = gg[:, :, t]; f = torch.where(et, f + gt * (f_[:, :, t] - f), f); h = torch.where(et, h + gt * (h_[:, :, t] - h), h); g2, x = part(xm_, d2); X = X + g1 + g2
                else:
                    g1, xm_ = part(x, d1); f = torch.where(et, f_[:, :, t], f); h = torch.where(et, h_[:, :, t], h); g2, x = part(xm_, d2); X = X + g1 + g2
                Xs.append(X)
            XX = torch.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif s.hier:                                                                  # D98: the rate is the population's (conditions, time, recorded events) plus the tree's capped effect; height follows the diameter
            P = s.hier_pop(B); ue, ve, we = r[..., 0], r[..., 1], r[..., 2]                  # [K, n]: the tree's rate effect, response strength, height offset
            yr = B['cov'][..., COV.index('tyr')] * 20.0; tau = yr - yr[:, :1]; dt = B['cov'][..., COV.index('dt')].clamp(min=0.0) * B['v'] * 10.0   # years since the first slot; interval years (0 on padding)
            X = F.softplus(o[:, :, 0, 0]); Ds = [X]; ki = torch.exp(P['sig'][None] * ve); ph = P['ph'][None]
            if s.growth == 'hir':
                rho = (P['b'][None] * (1 + P['sf'][None] * ue)).clamp(min=0.0); lam = P['lam'][None]; Sa = torch.zeros_like(X); Sm = torch.zeros_like(X)   # the faded sums of the steps and of the factors - 1
                for t in range(1, T_MAX):                                                    # the events recorded up to the interval's first visit act in it; the one this visit records acts from here on
                    d, t0 = dt[None, :, t], tau[None, :, t - 1]
                    rate = lambda x_: torch.exp(-lam * (t0 + x_)) * F.relu(rho * F.relu(1 + Sm * torch.exp(-ph * x_)) + Sa * torch.exp(-ph * x_))   # the summed factor never below 0
                    X = X + d * (rate(torch.zeros_like(d)) + 4 * rate(d / 2) + rate(d)) / 6; Ds.append(X)
                    Sa = Sa * torch.exp(-ph * d) + ki * P['a'][None, :, t]; Sm = Sm * torch.exp(-ph * d) + ki * P['mm1'][None, :, t]
            else:
                pop = lambda x_: F.softplus(s.h_o(x_))[..., 0]; x = P['x0'][None].expand(K, -1, -1); S_ = torch.zeros(K, n, H_STATE, device=z.device)
                eff = (P['sf'] * pop(P['x0']))[None] * ue; h, f = P['h'][None], P['f'][None]   # the tree effect, capped against the population rate at the first slot
                for t in range(1, T_MAX):
                    d = dt[None, :, t]; tg = (h + S_ * torch.exp(-ph * d / 2)[..., None]).clamp(-1.0, 1.0)   # the target with the faded shifts, at the interval's middle
                    xs = lambda x_: tg + (x - tg) * torch.exp(-f * x_[..., None]); rate = lambda x_: F.relu(pop(xs(x_)) + eff)
                    X = X + d * (rate(torch.zeros_like(d)) + 4 * rate(d / 2) + rate(d)) / 6; Ds.append(X)
                    x = xs(d); S_ = S_ * torch.exp(-ph * d)[..., None] + ki[..., None] * P['dl'][None, :, t]
            D = torch.stack(Ds, 2); H = torch.exp(P['alpha'][None, :, None] + P['beta'][None, :, None] * torch.log(D.clamp(min=1e-3)) + (P['sh'][None] * we)[..., None])
        elif s.ceil:                                                                  # D97: every interval is a step toward the tree's one ceiling; only the rate side can change, and only where g > 0
            fam, dd_ = s.growth[:2], s.dist
            dt = (B['cov'][..., COV.index('dt')].clamp(min=0.0) * B['v'])[None, :, :, None] * (1.0 if fam == 'cf' else 10.0)   # decades (cell) or years; 0 on padding
            e = (g[..., None] > 0) if dd_ else torch.zeros(1, n, T_MAX, 1, dtype=torch.bool, device=z.device)
            sf = torch.sigmoid(s.evs(hh)) if dd_ else None; gg = g[..., None] if dd_ else None
            X = F.softplus(o[:, :, 0, :2]); Xs = [X]; Ae = lambda X_: torch.maximum(A, X_ + 1e-3)     # a tree at or above its ceiling: the step is toward its size + 0.001
            if fam == 'cf':
                f_, h_ = F.softplus(s.ct_f(hh)), torch.tanh(s.ct_h(hh)); x, f, h = torch.tanh(s.ct_x(hh[:, :, 0])), f_[:, :, 0], h_[:, :, 0]
                rate = lambda x_: F.softplus(s.ct_o(x_))
                def part(x_, d_):                                                            # the cell's growth over d_ and the state after
                    xm = h + (x_ - h) * torch.exp(-f * d_ / 2); xn = h + (x_ - h) * torch.exp(-f * d_)
                    return d_ * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
                sat = lambda X_, R_: X_ + (Ae(X_) - X_) * (-torch.expm1(-R_ / Ae(X_)))          # A - (A - X) exp(-R / A): the growth scaled by the room left
            else:
                lk_ = s.grk(hh); lk = lk_[:, :, 0]
                if fam == 'cr': pp = torch.exp(s.grp(B['spc']).clamp(-1.0, 1.5))[None]; step = lambda X_, d_: cr_step(X_, Ae(X_), torch.exp(lk.clamp(-9.0, 0.7)), pp, d_)
                else: sp_ = s.cs_params(B, K); step = lambda X_, d_: cs_step(X_, Ae(X_), torch.exp(lk.clamp(-9.0, 0.7)), sp_, d_)
            for t in range(1, T_MAX):
                et = e[:, :, t]; d1 = torch.where(et, sf[:, :, t] * dt[:, :, t], dt[:, :, t].expand(K, -1, -1)) if dd_ else dt[:, :, t]; d2 = dt[:, :, t] - d1
                if fam == 'cf':
                    R1, xm_ = part(x, d1); Xm = sat(X, R1)
                    if dd_: gt = gg[:, :, t]; f = torch.where(et, f + gt * (f_[:, :, t] - f), f); h = torch.where(et, h + gt * (h_[:, :, t] - h), h)
                    R2, x = part(xm_, d2); X = sat(Xm, R2)
                else:
                    Xm = step(X, d1)
                    if dd_: lk = torch.where(et, lk + gg[:, :, t] * (lk_[:, :, t] - lk), lk)   # the rate alone moves
                    X = step(Xm, d2)
                Xs.append(X)
            XX = torch.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif s.growth in ('cft', 'cftx'):                                             # D92 am. 8: x(s) = h + (x_prev - h) exp(-f s); increment = integral of softplus(W x(s)) over the interval (Simpson)
            dt = (B['cov'][..., COV.index('dt')].clamp(min=0.0) * B['v'])[None, :, :, None]   # decades [1, n, T, 1]; 0 on padding: no growth, the state holds
            f_, h_ = F.softplus(s.ct_f(hh)), torch.tanh(s.ct_h(hh))                          # [K, n, T, M]: from the decoder state alone, so the step composes exactly in time
            rate = lambda x_: F.softplus(s.ct_o(x_))                                         # per decade (DIA, HT), positive
            x = h_[:, :, 0]; Xs = [F.softplus(o[:, :, 0, :2])]                               # the first slot: the initial size (free) and the state at its target
            def part(x_, f, h, d):                                                           # relax toward h at rate f over d -> (growth, the state after)
                xm = h + (x_ - h) * torch.exp(-f * d / 2); xn = h + (x_ - h) * torch.exp(-f * d)
                return d * (rate(x_) + 4 * rate(xm) + rate(xn)) / 6, xn
            sf = torch.sigmoid(s.evs(hh)) if s.growth == 'cftx' else None                    # am. 10: the split [K, n, T, 1]
            for t in range(1, T_MAX):
                if sf is None: g, x = part(x, f_[:, :, t], h_[:, :, t], dt[:, :, t])
                else:                                                                        # up to the split the previous visit's regime, after it this visit's
                    g1, xm_ = part(x, f_[:, :, t - 1], h_[:, :, t - 1], sf[:, :, t] * dt[:, :, t]); g2, x = part(xm_, f_[:, :, t], h_[:, :, t], (1 - sf[:, :, t]) * dt[:, :, t]); g = g1 + g2
                Xs.append(Xs[-1] + g)
            XX = torch.stack(Xs, 2); D, H = XX[..., 0], XX[..., 1]
        elif s.growth == 'cfcx':                                                      # D92 am. 5: the cell over s dt on the previous visit's state, then over (1 - s) dt on this visit's
            dt = B['cov'][..., COV.index('dt')].clamp(min=0.0); x = torch.zeros(K, n, CFC_M, device=z.device); inc = []
            sf = torch.sigmoid(s.evs(hh)[..., 0])                                            # [K, n, T]
            def cell(x_, h_, d_):
                bb = torch.tanh(s.cf_b(torch.cat([x_, h_], -1))); gate = torch.sigmoid(-s.cf_f(bb) * d_[..., None])
                return gate * torch.tanh(s.cf_g(bb)) + (1 - gate) * torch.tanh(s.cf_h(bb))
            for t in range(T_MAX):
                if t == 0: xn = cell(x, hh[:, :, 0], dt[None, :, 0]); it = F.softplus(s.cf_o(xn))    # the first slot: one step, as cfc
                else:
                    xm = cell(x, hh[:, :, t - 1], sf[:, :, t] * dt[None, :, t]); xn = cell(xm, hh[:, :, t], (1 - sf[:, :, t]) * dt[None, :, t])
                    it = sf[:, :, t, None] * F.softplus(s.cf_o(xm)) + (1 - sf[:, :, t, None]) * F.softplus(s.cf_o(xn))   # the first term: growth up to the split
                x = torch.where(B['v'][None, :, t, None] > 0, xn, x); inc.append(it)
            inc = torch.stack(inc, 2); D, H = torch.cumsum(inc[..., 0] * B['v'], -1), torch.cumsum(inc[..., 1] * B['v'], -1)
        elif s.growth == 'flex':
            dD, dH = F.softplus(o[..., 0]), F.softplus(o[..., 1])
            if mu_ is not None: dD, dH = dD * mu_[..., 0], dH * mu_[..., 1]
            D, H = torch.cumsum(dD * B['v'], -1), torch.cumsum(dH * B['v'], -1)
        else:
            D, H = s.struct_paths(z, B, tok, mu_)
        fl, dm, bk = o[..., 2:5], o[..., 11:11 + nd], o[..., 11 + nd]
        if s.dist:                                                                    # D96: a disturbed tree is more likely to die or be cut in the interval, and to show damage or a broken top at its end
            fx = F.softplus(s.g_fx); fl = fl + torch.stack([torch.zeros_like(g), fx[0] * g, fx[1] * g], -1); dm = dm + fx[2:2 + nd] * g[..., None]; bk = bk + fx[2 + nd] * g
        return D, H, torch.log_softmax(fl, -1), torch.sigmoid(o[..., 5]), o[..., 6:11], dm, bk, o[..., 12 + nd:15 + nd]
    def struct_paths(s, z, B, tok, mu_=None):
        """D_0 = softplus(g0(z, tree)); D_t = D_{t-1} + Δt_t · exp(vigour(z) + g(log D_{t-1}, log H_{t-1}, species) + c(context_t)); HT likewise."""
        K, n = z.shape[:2]
        dt = (B['cov'][..., COV.index('dt')] * 10.0).clamp(min=0.5)                                   # years
        cxt = s.gc(torch.cat([B['cov'], tok[:, None].expand(-1, T_MAX, -1)], -1))                       # [n, T, 2] shared context response
        vg = s.gv(z)                                                                                    # [K, n, 2]
        sp = s.gsp(B['spc'])[None].expand(K, -1, -1)
        d0 = F.softplus(s.g0(torch.cat([z, tok[None].expand(K, -1, -1)], -1)))                          # [K, n, 2]
        Ds, Hs = [d0[..., 0]], [d0[..., 1] + 1.0]
        for t in range(1, T_MAX):
            g = s.gs(torch.cat([torch.log(Ds[-1].clamp(min=1e-3))[..., None], torch.log(Hs[-1].clamp(min=1.0))[..., None], sp], -1))
            rate = torch.exp((vg + g + cxt[None, :, t]).clamp(-8, 3))
            if mu_ is not None: rate = rate * mu_[:, :, t]
            Ds.append(Ds[-1] + dt[None, :, t] * rate[..., 0] * B['v'][None, :, t]); Hs.append(Hs[-1] + dt[None, :, t] * rate[..., 1] * B['v'][None, :, t])
        return torch.stack(Ds, -1), torch.stack(Hs, -1)
    def joint(s, B, K, dreg=False, z=None, lqz=None):
        """-> log weights lw [K, n], log posterior over (e, f) [K, n, E, 2], latent paths D, H [K, n, T], existence step p1."""
        mq, lq = s.q(B); hs = s._hs; mp, lp = s.p_z(B)
        if z is None: z, lqz = s.sample_z(mq, lq, K)                                              # D73 hook: Gaussian or flow q
        elif lqz is None: lqz = s.log_qz(z, mq, lq)                                                 # z given: score those draws (D70 age grid); lqz given: their exact log q
        c2 = 0.5 * math.log(2 * math.pi)
        u, lpu, lqu = None, 0.0, 0.0
        if s.noise:
            muu, lvu = s.qu(hs, z)
            u = muu + torch.exp(0.5 * lvu) * torch.randn_like(muu)
            vv = B['v'][None, :, :, None]
            lpu = ((-0.5 * u ** 2 - c2) * vv).sum((-1, -2))
            lqu = ((-0.5 * (u - muu) ** 2 / torch.exp(lvu) - 0.5 * lvu - c2) * vv).sum((-1, -2))
        g, a, lpa, lqa = None, None, 0.0, 0.0
        if s.dist:                                                                                  # D96: a_t ~ q, scored against N(G_M0 + w . e_t, 1); g = clip(a, 0, 1)
            iv = s.g_iv(B)[None]; ch = getattr(s, '_cache', None)
            if ch and 'ga' in ch: a, mua, lva = ch['ga']                                               # the age grid: one draw set for every grid value
            else: mua, lva = s.qg(hs, z, B); a = mua + torch.exp(0.5 * lva) * torch.randn_like(mua)
            lpa = ((-0.5 * (a - s.g_prior(B)[None]) ** 2 - c2) * iv).sum(-1); lqa = ((-0.5 * (a - mua) ** 2 / torch.exp(lva) - 0.5 * lva - c2) * iv).sum(-1)
            g = a.clamp(0.0, 1.0) * iv
        r, lpr, lqr = None, 0.0, 0.0
        if s.lat:                                                                                   # D97 / D98: the tree effects (latents), r ~ q against N(0, 1)
            ch = getattr(s, '_cache', None)
            if ch and 'ra' in ch: r, mur, lvr = ch['ra']                                               # the age grid: one draw set
            else: mur, lvr = s.qr(s._hq); r = mur[None] + torch.exp(0.5 * lvr)[None] * torch.randn(K, *mur.shape, device=mur.device)
            lpr = (-0.5 * r ** 2 - c2).sum(-1); lqr = (-0.5 * (r - mur[None]) ** 2 / torch.exp(lvr)[None] - 0.5 * lvr[None] - c2).sum(-1)
        D, H, lend, crm, ccl, dml, brl, cll = s.decode(z, B, u, g, r) if (s.dist or s.lat) else s.decode(z, B, u)
        T = T_MAX; ar = torch.arange(T, device=z.device)
        lDp, lHp = torch.log(D.clamp(min=1e-3)), torch.log(H.clamp(min=1.0))
        xe = KAPPA * (lDp - B['lex'][None])                                                             # qualifies at the smallest level
        lp1, lp0 = F.logsigmoid(xe), F.logsigmoid(-xe)
        lp1, lp0, born = s.born_gate(lp1, lp0, z, B)                                                    # D70 hook; base model: no gate
        nl = lambda x, mu, ls: -0.5 * ((x - mu) / torch.exp(ls)) ** 2 - ls - c2
        rho = RHO_MAX * torch.sigmoid(s.lrho); lr, l1r = torch.log(rho), torch.log(1 - rho)
        v, real, ev, mode = B['v'][None], B['real'][None], B['ev'][None], B['mode'][None]
        sdD = 0.5 * torch.log(torch.exp(2 * ls_dia(B['lD'])) + torch.exp(2 * s.lsdisc))
        meas = (nl(B['lD'][None], lDp, sdD[None]) * B['mD'][None] + s.height_ll(lHp, B) * B['mH'][None])             # D74 hook: height noise model
        lse = torch.logaddexp
        ev_alive = torch.where(ev == EV['true_hard'], lp1,
                   torch.where(ev == EV['false_hard'], lp0,
                   torch.where(ev == EV['true_soft'], lse(lp1 + l1r, lp0 + lr),
                   torch.where(ev == EV['false_soft'], lse(lp0 + l1r, lp1 + lr), torch.zeros_like(lp1)))))
        ev_gone = torch.where(ev == EV['true_hard'], torch.full_like(lp1, NEG),
                  torch.where(ev == EV['true_soft'], lr + torch.zeros_like(lp1),
                  torch.where(ev == EV['false_soft'], l1r + torch.zeros_like(lp1), torch.zeros_like(lp1))))
        ev_gone = ev_gone + real * NEG
        cens = torch.zeros_like(lp1)
        if s.censor == 'known':                                                                         # FIA design rule, no learned parameter
            xt = KAPPA * (lDp - B['llim'][None])                                                        # at / above the tally limit
            post_ = (ar[None] > B['l'][:, None])                                                        # after the last visible record
            above_ex = ((B['llim'] > B['lex'] + 1e-6) | post_)[None]   # pre-debut microplot level: the soft FALSE label carries it
            unrec = (1 - real) * B['sampled'][None]
            ps = (B['psamp'] * B['miss_keep'] if 'miss_keep' in B else B['psamp'])[None].expand_as(xt)   # am. 6: P(sampled); D76: x (1 - eps) where an unlisted tree can be missed
            lcut = s.cutoff_term(xt, ps, z, B)                                                         # log P(no record | sampled with p_s)
            cens = (real * F.logsigmoid(xt)                                                             # tallied: at or above the limit
                    + unrec * torch.where((mode == MODE['cutoff']) & above_ex, lcut, torch.zeros_like(xt))   # not tallied: below (if the spot was sampled)
                    + unrec * torch.where(mode == MODE['missed'], F.logsigmoid(xt), torch.zeros_like(xt))                  # missed: at / above
                    + unrec * torch.where(mode == MODE['interval'], F.logsigmoid(-xt), torch.zeros_like(xt)))             # benchmark interval
        la = (meas + ev_alive + cens) * v; lg = ev_gone * v
        Ca = torch.cat([torch.zeros_like(la[..., :1]), torch.cumsum(la, -1)], -1)
        Cg = torch.cat([torch.zeros_like(lg[..., :1]), torch.cumsum(lg, -1)], -1); Cg = Cg[..., -1:] - Cg
        lle = Ca + Cg                                                                                    # [K, n, E = T+1]
        l, nv = B['l'][None, :, None], B['v'].sum(1).long()[None, :, None]
        with torch.no_grad():
            exists = (xe > 0) & (v > 0) & born
            a_ = torch.where(exists.any(-1), torch.argmax(exists.float(), -1), B['f'][None].expand(K, -1))
            a_ = torch.minimum(a_, B['f'][None].expand(K, -1))[..., None]
        lsv, ldie, lcut = lend[..., 0], lend[..., 1], lend[..., 2]
        risk = (ar[None, None] > a_).float() * B['v'][None]
        csum = torch.cumsum(lsv * risk, -1); cprev = torch.cat([torch.zeros_like(csum[..., :1]), csum[..., :-1]], -1)
        j = ar[None, None]; valid = (j > l) & (j < nv)
        mv = (B['moved'] == 1)[None, :, None]
        lpe_die = torch.where(valid, cprev + torch.where(mv, torch.zeros_like(ldie), ldie), torch.full_like(ldie, NEG))
        lpe_cut = torch.where(valid & ~mv, cprev + lcut, torch.full_like(lcut, NEG))
        alive = csum.gather(-1, (nv - 1).clamp(min=0).expand(K, -1, 1))
        lpe = torch.stack([torch.cat([lpe_die, alive], -1), torch.cat([lpe_cut, torch.full_like(alive, NEG)], -1)], -1)
        known = (B['ndef'] == 1) & (B['moved'] == 0)
        cmask = torch.zeros(1, B['v'].shape[0], 1, 2, device=z.device); cmask[0, known, 0, 1 - B['cause'][known]] = NEG
        lpe = lpe + cmask * (torch.arange(T_MAX + 1, device=z.device)[None, None] < T_MAX)[..., None].float()
        lj = lpe + lle[..., None]
        lpx = torch.logsumexp(lj.reshape(K, lj.shape[1], -1), -1)
        lcr = (nl(B['cr'][None], crm, s.lscr) * B['mcr'][None]).sum(-1)
        lcc = (torch.log_softmax(ccl, -1).gather(-1, (B['cc'].long().clamp(1, 5) - 1)[None, ..., None].expand(K, -1, -1, 1))[..., 0] * B['mcc'][None]).sum(-1)
        ldm = (-F.binary_cross_entropy_with_logits(dml, B['dmg'][None].expand_as(dml), reduction='none').sum(-1) * B['m_dmg'][None]).sum(-1)
        lbk = (-F.binary_cross_entropy_with_logits(brl, B['brk'][None].expand_as(brl), reduction='none') * B['m_brk'][None]).sum(-1)
        lcl = (torch.log_softmax(cll, -1).gather(-1, B['cl'][None, ..., None].expand(K, -1, -1, 1))[..., 0] * B['m_cl'][None]).sum(-1)
        lrec = lcr + lcc + ldm + lbk + lcl
        lpz = (-0.5 * (z - mp) ** 2 / torch.exp(lp) - 0.5 * lp - c2).sum(-1)
        lxt = s.extra_lw(lDp, z, B, mp, lp)                                                             # D70 hook; base model: 0
        lw = lpx + lrec + lpz - lqz + lpu - lqu + lxt + lpa - lqa + lpr - lqr
        out = dict(lw=lw, lpost=lj - lpx[..., None, None], D=D, H=H, p1=torch.exp(lp1), lsdisc=s.lsdisc, z=z, u=u, born=born)
        if s.dist: out.update(g=g, a=a)
        if s.lat: out.update(r=r)
        if dreg:
            lqu_d = 0.0
            if s.noise:                                                                               # stop-gradient on encoder-2 weights and slot states; z keeps its path
                muu_d, lvu_d = s.qu(hs.detach(), z, params={k: v.detach() for k, v in s.u_net.named_parameters()})
                lqu_d = ((-0.5 * (u - muu_d) ** 2 / torch.exp(lvu_d) - 0.5 * lvu_d - c2) * B['v'][None, :, :, None]).sum((-1, -2))
            lqa_d = 0.0
            if s.dist:                                                                                # stop-gradient on the posterior's weights and slot states; a and z keep their paths
                mua_d, lva_d = s.qg(hs.detach(), z, B, params={k: v.detach() for k, v in s.g_net.named_parameters()})
                lqa_d = ((-0.5 * (a - mua_d) ** 2 / torch.exp(lva_d) - 0.5 * lva_d - c2) * s.g_iv(B)[None]).sum(-1)
            lqr_d = 0.0
            if s.lat:                                                                                 # stop-gradient on the posterior's weights and the tree state; r keeps its path
                mur_d, lvr_d = s.qr(s._hq.detach(), params={k: v.detach() for k, v in s.c_net.named_parameters()})
                lqr_d = (-0.5 * (r - mur_d[None]) ** 2 / torch.exp(lvr_d)[None] - 0.5 * lvr_d[None] - c2).sum(-1)
            out['lw_dreg'] = lpx + lrec + lpz - s.log_qz(z, mq, lq, detach=True) + lpu - lqu_d + lxt + lpa - lqa_d + lpr - lqr_d
        return out

def make_model(vocab, censor='known', growth='flex', noise=True, prior_ctx=False):
    m = NIMIWAE56(len(vocab['spgrpcd']), len(vocab['epa_l3']), len(vocab['major_spgrpcd']), len(vocab['fortypcd']) + 1, len(vocab['spcd']),
                  censor=censor, growth=growth, noise=noise, prior_ctx=prior_ctx, nbfate=frame_rules(vocab)[1], pool=pool_rules(vocab)[0], evyr=ev_rules(vocab), plot=plot_rules(vocab))
    m.vocab = vocab; m.cfg = dict(censor=censor, growth=growth, noise=noise, prior_ctx=prior_ctx); return m

def wmedian(X, w):
    Xs, ix = torch.sort(X, 0); cw = torch.cumsum(w[..., None].expand_as(X).gather(0, ix), 0)
    return Xs.gather(0, (cw < 0.5).sum(0, keepdim=True).clamp(max=X.shape[0] - 1))[0]

def alive_mask(v):
    """[1, n, E, T]: slot t lies before end e (or the tree is alive through the span) and inside the frame"""
    nv = v.sum(1).long(); eI = torch.arange(T_MAX + 1, device=v.device)[None, None, :, None]; tI = torch.arange(T_MAX, device=v.device)[None, None, None, :]
    return ((tI < eI) | (eI == T_MAX)).float() * (tI < nv[None, :, None, None]).float()

def posterior_draws(model, b, K):
    """The posterior summaries impute needs, from K importance draws of z: W [K, n, E, 2] (weight of draw k with end e and cause f), WaP1 [K, n, T]
    (weight of draw k being alive and existing at slot t), the size paths D, H [K, n, T] and the measurement discrepancy."""
    o = model.joint(b, K)
    W = torch.softmax(o['lw'], 0)[..., None, None] * torch.exp(o['lpost'])
    return dict(W=W, WaP1=(W.sum(-1)[..., None] * alive_mask(b['v'])).sum(2) * o['p1'], D=o['D'], H=o['H'], lsdisc=o['lsdisc'])

@torch.no_grad()
def impute(model, B, K=100, bs=512, nsamp=200, w_int=None, age='draws'):
    """Per slot: P(exists), P(gone by death / cut); unconditional latent DIA median (P1, monotone); size given existence (median log DIA /
    HT; undefined where no sample exists), 10 / 90 % of the measured log DIA (per slot-type widths), expected basal area; bounded by the
    tree's own measurements (am. 7); in_span.
    age: 'draws' integrates every latent by importance draws (as the CV scored it); 'grid' (age models, D70) integrates the age latent z0 on the
    exact grid and the rest by draws (nimiwae70.posterior_grid).
    D81: per-tree point summaries shrink old trees toward the middle (80+ yr: median bias about -18 yr); never build age distributions or cohort
    birth dates from them, use sample_lineages (docs/NIMIWAE_AGE_LIMITS.md)."""
    keys = ('pE', 'pDie', 'pCut', 'lD_u', 'lD_raw', 'BA_raw', 'lD', 'lH', 'q10', 'q90', 'BA', 'in_span')
    out = {k: [] for k in keys}
    dev = next(model.parameters()).device
    for i in range(0, B['v'].shape[0], bs):
        b = sub(B, slice(i, i + bs)); bd = {k: v.to(dev) for k, v in b.items()}                        # the network may sit on a GPU; the arithmetic below stays on the CPU
        if age == 'grid': o = model.posterior_grid(bd, K)
        else: assert age == 'draws', age; o = posterior_draws(model, bd, K)
        o = {k: v.cpu() if torch.is_tensor(v) else v for k, v in o.items()}
        for k_, v_ in impute_from(o, b, nsamp, w_int).items(): out[k_].append(v_)
    return {k: torch.cat(v) for k, v in out.items()}

def impute_from(o, b, nsamp=200, w_int=None):
    """impute's per-slot summaries of one batch from its posterior o (posterior_draws, nimiwae70.posterior_grid or nimiwae70.products_batch, on the
    CPU) and the batch b (CPU). D90: split out of impute so the products can take the summaries and the lineage draws from one draw set."""
    w_int = w_int or {'pre': (1.0, 1.0), 'post': (1.0, 1.0)}
    ar = torch.arange(T_MAX)
    W, WaP1 = o['W'], o['WaP1']                                                                    # [K, n, E, 2], [K, n, T]
    Kk, n = W.shape[:2]
    eI = torch.arange(T_MAX + 1)[None, None, :, None]; tI = ar[None, None, None, :]
    We = W.sum(-1)                                                                                 # [K, n, E]
    pE = WaP1.sum(0)
    gone = ((tI >= eI) & (eI < T_MAX)).float()
    pDie = (W[..., 0][..., None] * gone).sum((0, 2)); pCut = (W[..., 1][..., None] * gone).sum((0, 2))
    Wk = We.sum(-1)                                                                                # [K, n]
    D, H = o['D'], o['H']
    lD_u = torch.log(wmedian(D, Wk).clamp(min=1e-3))
    Wc = WaP1; wsum = Wc.sum(0); Wc = Wc / wsum[None].clamp(min=1e-12); defined = wsum > 1e-9
    def cmed(X):
        Xs, ix = torch.sort(X, 0); cw = torch.cumsum(Wc.gather(0, ix), 0)
        return Xs.gather(0, (cw < 0.5).sum(0, keepdim=True).clamp(max=X.shape[0] - 1))[0]
    lDf, lHf = torch.log(D.clamp(min=1e-3)), torch.log(H.clamp(min=1.0))
    lD, lH = cmed(lDf), cmed(lHf)
    BA = (Wc * BA_K * D ** 2).sum(0)
    sdm = torch.sqrt(torch.exp(2 * ls_dia(lDf)) + torch.exp(2 * o['lsdisc']))
    q10, q90 = [], []
    typ_pre = (ar[None] < b['f'][:, None]); typ_post = (ar[None] > b['l'][:, None])
    for tt in range(T_MAX):
        ks = torch.multinomial(Wc[:, :, tt].T + 1e-12, nsamp, replacement=True); arn = torch.arange(n)[:, None]
        draw = lDf[:, :, tt].T[arn, ks] + sdm[:, :, tt].T[arn, ks] * torch.randn(n, nsamp)
        small = lD[:, tt] < math.log(2.0)
        wpre = torch.where(small, torch.tensor(float(w_int['pre'][0])), torch.tensor(float(w_int['pre'][1])))
        wpost = torch.where(small, torch.tensor(float(w_int['post'][0])), torch.tensor(float(w_int['post'][1])))
        wt = torch.where(typ_pre[:, tt], wpre, torch.where(typ_post[:, tt], wpost, torch.ones_like(wpre)))
        draw = lD[:, tt, None] + wt[:, None] * (draw - lD[:, tt, None])
        q = torch.quantile(draw, torch.tensor([0.1, 0.9]), dim=1); q10.append(q[0]); q90.append(q[1])
    lD_b = obs_bounds(lD, b['lD'], b['mD'], monotone=True); lH_b = obs_bounds(lH, b['lH'], b['mH'], monotone=True)
    lD_ub = obs_bounds(lD_u, b['lD'], b['mD'], lower=False)
    sh = lD_b - lD; BAb = BA * torch.exp(2 * sh)
    q10_, q90_ = torch.stack(q10, 1) + sh, torch.stack(q90, 1) + sh
    undef = lambda X: torch.where(defined | (b['mD'] > 0), X, torch.full_like(X, float('nan')))
    return {k_: v_ for k_, v_ in (('pE', pE), ('pDie', pDie), ('pCut', pCut), ('lD_u', lD_ub), ('lD_raw', undef(lD)), ('BA_raw', undef(BA)), ('lD', undef(lD_b)), ('lH', undef(lH_b)), ('q10', undef(q10_)), ('q90', undef(q90_)), ('BA', undef(BAb)), ('in_span', b['in_span']))}

def obs_bounds(X, obs, m, monotone=False, lower=True):
    """Observation-consistent bounds (D54 am. 7) for imputed slots: lower = largest measurement at or before t, upper = smallest at or
    after t (running max / min, so a monotone path stays monotone). Where a tree's own records decrease the bounds cross; the slot is then
    clamped between them. Observed slots keep their measured value."""
    NEGI, POSI = -1e9, 1e9
    lo = torch.cummax(torch.where(m > 0, obs, torch.full_like(obs, NEGI)), 1).values
    hi = torch.flip(torch.cummin(torch.flip(torch.where(m > 0, obs, torch.full_like(obs, POSI)), [1]), 1).values, [1])
    a, b = torch.minimum(lo, hi), torch.maximum(lo, hi)
    a = torch.where(lo <= NEGI / 2, torch.full_like(a, NEGI), a); b = torch.where(hi >= POSI / 2, torch.full_like(b, POSI), b)
    a = torch.where((lo > NEGI / 2) & (hi >= POSI / 2), lo, a); b = torch.where((hi < POSI / 2) & (lo <= NEGI / 2), hi, b)
    if not lower: a = torch.full_like(a, NEGI)
    out = torch.minimum(torch.maximum(X, a), b)
    if monotone:                                                     # per-slot medians can dip as the mix of existing samples changes
        out = torch.cummax(out, 1).values                            # running max stays within the (non-decreasing) upper bound
    return torch.where(m > 0, obs, out)

def lineage_draws(model, b, K, n_draws):
    """n_draws posterior draws per tree of (z, end e, cause f) from K importance draws: the draw's size paths Dp, Hp [n, d, T], e, f [n, d],
    its birth gate born [n, d, T] and, for age models, its ages [n, d, T]"""
    o = model.joint(b, K)
    W = torch.softmax(o['lw'], 0)[..., None, None] * torch.exp(o['lpost'])                            # [K, n, E, 2]
    Kk, n = W.shape[:2]
    flat = W.permute(1, 0, 2, 3).reshape(n, -1)
    idx = torch.multinomial(flat + 1e-30, n_draws, replacement=True)
    k_, rem = idx // ((T_MAX + 1) * 2), idx % ((T_MAX + 1) * 2)
    e_, f_ = rem // 2, rem % 2
    nidx = torch.arange(n)[:, None].expand(-1, n_draws)
    out = dict(Dp=o['D'][k_, nidx], Hp=o['H'][k_, nidx], e=e_, f=f_, born=o['born'][k_, nidx])
    if hasattr(model, 'ages') and getattr(model, 'age', False): out['age'] = model.ages(o['z'], b)[k_, nidx]
    return out

@torch.no_grad()
def sample_lineages(model, B, n_draws=10, K=100, bs=512, age=None):
    """Coherent lineage draws (the cohort product): (z_k, end e, cause f) from the posterior; existence = (latent DIA >= the smallest
    tally level) and t < e — one appearance, at most one end; DIA / HT bounded by the tree's own measurements; NaN outside the span.
    age: 'grid' (the default for age models, D70) draws the age latent from its exact grid posterior jointly with the rest, so each lineage's
    existence and its ages (output 'age', years at every slot) come from one coherent draw; 'draws' uses importance draws for every latent.
    D81: these draws are what age products must use: they reproduce the old tail (trees > 80 yr observed 1,482 vs 1,496 expected), where per-tree
    medians keep half; age_known_bias (D79) marks trees whose prior is a known exception (docs/NIMIWAE_AGE_LIMITS.md)."""
    age = age or ('grid' if getattr(model, 'age', False) else 'draws')
    outs = {k: [] for k in ('exists', 'dia', 'ht', 'start', 'end', 'cause')}
    ar = torch.arange(T_MAX)
    dev = next(model.parameters()).device
    for i in range(0, B['v'].shape[0], bs):
        b = sub(B, slice(i, i + bs)); bd = {k: v.to(dev) for k, v in b.items()} if dev.type != 'cpu' else b   # the network may sit on a GPU (as impute); the rest stays on the CPU
        if age == 'grid': d = model.lineage_draws_grid(bd, K, n_draws)
        else: assert age == 'draws', age; d = lineage_draws(model, bd, K, n_draws)
        if dev.type != 'cpu': d = {k: v.cpu() if torch.is_tensor(v) else v for k, v in d.items()}
        for k_, v_ in lineages_from(d, b, n_draws).items(): outs.setdefault(k_, []).append(v_)
    return {k: torch.cat(v).numpy() for k, v in outs.items()}

def lineages_from(d, b, n_draws):
    """sample_lineages' coherent draws of one batch from its lineage draws d (lineage_draws, nimiwae70.lineage_draws_grid or nimiwae70.products_batch,
    on the CPU) and the batch b (CPU): tensors per key. D90: split out so the products take them from the same draw set as the summaries."""
    ar = torch.arange(T_MAX); r = {}
    e_, f_, n = d['e'], d['f'], b['v'].shape[0]
    Dp, Hp = d['Dp'], d['Hp']                                                                      # [n, d, T]
    nv = b['v'].sum(1).long()[:, None, None]
    thr = torch.exp(b['lex'][:, :1])[:, None]                                                      # smallest-level threshold (- 0.05)
    # one contiguous existence interval: from the first slot at the level OR with a visible record, until the end
    cand = ((Dp >= thr) & d['born']) | ((b['real'] > 0)[:, None].expand(-1, n_draws, -1))          # D70: not before birth
    first = torch.where(cand.any(-1), torch.argmax(cand.float(), -1), torch.full_like(e_, T_MAX))
    ex = (ar[None, None] >= first[..., None]) & ((ar[None, None] < e_[..., None]) | (e_[..., None] == T_MAX)) & (ar[None, None] < nv)
    lDp = torch.log(Dp.clamp(min=1e-3)); lHp = torch.log(Hp.clamp(min=1.0))
    rs = lambda X: X.reshape(n * n_draws, T_MAX)
    rep_ = lambda X: X[:, None].expand(-1, n_draws, -1).reshape(n * n_draws, T_MAX)
    lDb = obs_bounds(rs(lDp), rep_(b['lD']), rep_(b['mD'])).reshape(n, n_draws, T_MAX)
    lHb = obs_bounds(rs(lHp), rep_(b['lH']), rep_(b['mH'])).reshape(n, n_draws, T_MAX)
    lDb = torch.maximum(lDb, torch.where(ex, torch.log(thr.expand_as(lDb) + HALF_UNIT), torch.full_like(lDb, -50.0)))   # >= level while existing
    span = (b['in_span'] > 0)[:, None].expand(-1, n_draws, -1)
    nan = torch.full_like(lDb, float('nan'))
    r['exists'] = torch.where(span, ex.float(), nan)
    r['dia'] = torch.where(span & ex, torch.exp(lDb), torch.where(span, torch.zeros_like(lDb), nan))
    r['ht'] = torch.where(span & ex, torch.exp(lHb), torch.where(span, torch.zeros_like(lHb), nan))
    start = torch.where(ex.any(-1), torch.argmax(ex.float(), -1), torch.full_like(e_, T_MAX))
    r['start'] = start; r['end'] = e_; r['cause'] = torch.where(e_ < T_MAX, f_, torch.full_like(f_, -1))
    if 'age' in d: r['age'] = torch.where(span, d['age'], nan)              # years at every slot of the draw
    if 'age_known_bias' in b: r['age_known_bias'] = b['age_known_bias'] > 0   # D79: per tree, the age prior is a known exception
    return r

def expansion(exists, tpa_tree):
    """Per-acre expansion of one tree at one visit (D54 am. 9; nothing hard-coded): the TPA_UNADJ of the tree's record on the LARGEST
    nested plot it was ever tallied on = its smallest observed TPA_UNADJ, at every visit where it exists, else 0. FIA plots are nested
    (microplot within subplot within macroplot), so the trees that reach a larger plot's tally level are enumerated over that whole plot
    (observed or completed), and the rest are represented by the smaller plot they stand on: every tree-visit is counted in exactly one
    group (no double count), for any design whose TPA_UNADJ encodes the nested plot areas."""
    return np.where(np.asarray(exists, bool), np.asarray(tpa_tree, float), 0.0)

@torch.no_grad()
def stand_totals(model, seq, n_draws=50, K=100, by=('statecd', 'unitcd', 'countycd', 'plot', 'subp', 'invyr'), group_cols=()):
    """Stand totals per visit from completed lineages (export step, not part of the model). For each posterior draw (sample_lineages)
    every tree-visit gets its expansion (see `expansion`); TPA and basal area (ft2/ac = 0.005454 DIA^2 x expansion) are summed per
    `by` (+ `group_cols`) and summarised over draws (mean, 10 / 90 %). Saplings (DIA below the design's subplot-level threshold, thr_subp)
    and larger trees are reported separately. Slots outside a tree's sampled span contribute nothing (not completed)."""
    B, _, sq = getattr(model, 'build', build)(seq, model.vocab)
    L = sample_lineages(model, B, n_draws=n_draws, K=K)
    ti, po = sq._tid.to_numpy(), sq._pos.to_numpy()
    real = (sq.slot_kind == 'real').to_numpy() & ~(sq.hidden.fillna(False).to_numpy(bool) if 'hidden' in sq else np.zeros(len(sq), bool))
    tpa_tree = pd.Series(np.where(real, sq.tpa.to_numpy(float), np.nan), index=ti).groupby(level=0).min().reindex(range(B['v'].shape[0])).to_numpy()[ti]
    ex = np.nan_to_num(L['exists'][ti, :, po], nan=0) > 0; dia = np.nan_to_num(L['dia'][ti, :, po], nan=0)    # [rows, draws]
    w = expansion(ex, tpa_tree[:, None])
    if 'old_list' in B: w = w * (1.0 - B['old_list'].numpy()[ti, po])[:, None]                   # D90 item 3: one sapling list per visit (the moved microplot's)
    ba = BA_K * dia ** 2 * w
    sap = dia < sq.thr_subp.to_numpy(float)[:, None]
    keys = sq[list(by) + list(group_cols)].reset_index(drop=True)
    parts = {'tpa_sapling': w * sap, 'tpa_tree': w * ~sap, 'ba_sapling': ba * sap, 'ba_tree': ba * ~sap}
    out = keys.drop_duplicates().reset_index(drop=True)
    gid = keys.merge(out.reset_index(), on=list(keys.columns), how='left')['index'].to_numpy()
    for name, M_ in parts.items():
        agg = np.zeros((len(out), M_.shape[1])); np.add.at(agg, gid, M_)
        out[f'{name}_mean'] = agg.mean(1); out[f'{name}_q10'] = np.quantile(agg, 0.1, 1); out[f'{name}_q90'] = np.quantile(agg, 0.9, 1)
    return out

def monotone_violations(X, B, tol=1e-6):
    v, f = B['v'], B['f']; t = torch.arange(T_MAX)[None]; pre = (t <= f[:, None]) & (v > 0)
    d = X[:, 1:] - X[:, :-1]; pair = pre[:, 1:] & pre[:, :-1]
    return int(((d < -tol) & pair).any(1).sum())

# -------------------------------------------------------------------------------------------------------------------------- benchmarks
def _real_rank(seq):
    r = seq[seq.slot_kind == 'real'].sort_values(K_ + ['measdate'])
    return r

def bench_sizes(seq: pd.DataFrame, limit=None, interval: bool = True) -> pd.DataFrame:
    """(i)/(ii) Clean microplot lineages turned into subplot-like trees (limit `limit`): microplot debut < limit, >= 3 real visits, a real
    visit < limit and a later one >= limit. Hidden = real visits before the first >= limit one. RECONCILECD set to 1 (what a subplot tree
    would show); the pre-debut FALSE labels hidden; truth for establishment: hidden real visits TRUE, originally-clean pre slots FALSE."""
    r = _real_rank(seq)
    lim_r = r.thr_subp.to_numpy(float) if limit is None else np.full(len(r), float(limit))         # the design's subplot level (am. 9)
    nv = pd.Series((r.dia.to_numpy() >= lim_r).astype(int), index=r.index).groupby([r[c] for c in K_], sort=False).cumsum()
    r = r.assign(_h=(nv == 0).astype(int).to_numpy())
    g = r.groupby(K_, sort=False)
    t = pd.DataFrame({'thr': g.thr_in.first(), 'tmi': g.thr_micro.first(), 'tsu': g.thr_subp.first(), 'dia0': g.dia.first(), 'n': g.size(), 'nh': g._h.sum()})
    t['nvis'] = t.n - t.nh; t['lim'] = t.tsu if limit is None else float(limit)
    ok = t[(t.thr <= t.tmi + 1e-9) & (t.dia0 < t.lim) & (t.n >= 3) & (t.nh >= 1) & (t.nvis >= 1)].reset_index()[K_]
    b = seq.merge(ok, on=K_, how='inner').merge(r[K_ + ['invyr', '_h']], on=K_ + ['invyr'], how='left')
    b['hidden'] = b._h == 1
    # originally clean FALSE pre slots (truth FALSE for establishment scoring), computed with the ORIGINAL microplot semantics
    first = b[b.slot_kind == 'real'].groupby(K_).measdate.min().rename('_d0')
    b = b.join(first, on=K_)
    b['truth_E'] = np.where(b.hidden, 1.0, np.nan)
    clean = (b.slot_kind == 'pre') & b.rcd0.isin([1, 2]) & (b.forest_micrcond_prop.fillna(0) >= 1.0)   # microplot debut (selected above); D55 am. 7 left cond_status null, which removed every FALSE truth
    b.loc[clean, 'truth_E'] = 0.0
    b['limit_in'] = b.thr_subp if limit is None else float(limit)
    b['lo_in'] = np.where(b.hidden & interval, b.thr_micro, np.nan); b['e_known'] = b.hidden & interval
    b['drop_false'] = True; b['rcd_override'] = 1.0
    return b.drop(columns=['_h', '_d0'])

def bench_end(seq: pd.DataFrame) -> pd.DataFrame:
    """(iii)+(iv) censored-end benchmark (D54 amendments 1-2; D55 amendment 3): EVERY at-risk interval (j-1, j] with a known outcome is one
    instance — a real record at j (alive) or a definitive death / cut at j (gone) — provided the tree has >= 2 visible real records before j.
    Each instance is a copy of the lineage with the FULL frame kept (as for a censored tree in production: the subplot's later visits and
    their context exist) and the tree's own information hidden from j on: its records, end evidence and codes (absence uninformative).
    So the benchmark's gone share equals the population's per-interval rate. Instance trees get tree = tree * 16 + instance."""
    s = seq.sort_values(K_ + ['measdate']).copy()
    real = s[s.slot_kind == 'real']
    rk = real.groupby(K_).cumcount().rename('_rk')
    s = s.join(rk)
    dead_j = (s.invyr == s.dead_invyr) & (s.terminal_fate != 'censored_moved')
    nreal = real.groupby(K_).size().rename('_nr'); s = s.join(nreal, on=K_)
    alive_j = (s.slot_kind == 'real') & (s._rk >= 2)
    gone_j = dead_j & (s._nr >= 2)
    inst = s[alive_j | gone_j][K_ + ['invyr']].copy(); inst['_truth'] = np.where(alive_j[alive_j | gone_j], 1.0, 0.0)
    inst['_i'] = inst.groupby(K_).cumcount()
    out = []
    for i, part in inst.groupby('_i'):
        b = s.merge(part.rename(columns={'invyr': '_j'}), on=K_, how='inner')
        at = b.invyr == b._j
        b['hidden'] = (b.invyr >= b._j) & (b.slot_kind == 'real')                                 # the tree's own records from j on
        b['truth_cut'] = (np.where(b.end_cause.to_numpy(object) == 'cut', 1.0, 0.0) if 'end_cause' in b      # D72 am. 1: the one cause definition
                          else np.where(np.isin(b.terminal_fate, CUT_FATES) | (b.dead_agent == 80), 1.0, 0.0))
        b['end_hidden'] = True; b['terminal_fate'] = 'censored_procedural'; b['dead_invyr'] = np.nan; b['dead_md'] = pd.NaT; b['dead_agent'] = np.nan; b['s0_md'] = pd.NaT
        b['truth_E'] = np.where(at, b._truth, np.nan); b['truth_cut'] = np.where(at & (b._truth == 0), b.truth_cut, np.nan)
        for c_ in ('d90_meas', 'd90_cut'):                                                        # D90 review: a later closure measurement / cutoff is the tree's own information too
            if c_ in b: b[c_] = b[c_].fillna(False).astype(bool) & (b.invyr < b._j)
        b['_orig_tree'] = b.tree; b['tree'] = b.tree * 16 + int(i)                                 # D91: a copy reads its original's neighbours
        out.append(b.drop(columns=['_rk', '_nr', '_truth', '_i']))
    return pd.concat(out, ignore_index=True)

def predictions(model, bb, K=100, w_int=None, age='draws'):
    B, _, sq = getattr(model, 'build', build)(bb, model.vocab)
    R = impute(model, B, K, w_int=w_int, age=age)
    ti, po = sq._tid.to_numpy().copy(), sq._pos.to_numpy().copy()
    for k in ('pE', 'pDie', 'pCut', 'lD', 'lH', 'q10', 'q90', 'BA', 'lD_u'): sq[f'nim_{k}'] = R[k][ti, po].numpy()
    viol = (monotone_violations(R['lD_u'], B),)
    return sq, viol

def fit_width(model, b_pre, b_post, lo=0.5, hi=8.0, iters=10):
    """Width factors per slot type and imputed size class (< 2 in, >= 2 in): 80 % coverage of the measured log DIA on the validation
    benchmarks (pre: hidden visits of the 5-in interval benchmark; post: alive instances of the censored-end benchmark), by bisection."""
    def cov(typ, cls, w):
        torch.manual_seed(7)
        wi = {'pre': (1.0, 1.0), 'post': (1.0, 1.0)}; wi[typ] = (w, 1.0) if cls == 0 else (1.0, w)
        sq, _ = predictions(model, b_pre if typ == 'pre' else b_post, w_int=wi)
        h = sq[sq.hidden] if typ == 'pre' else sq[sq.truth_E == 1]
        h = h[h.dia.notna() & h.nim_lD.notna()]
        sel = (np.exp(h.nim_lD) < 2) if cls == 0 else (np.exp(h.nim_lD) >= 2)
        ld = np.log(h.dia); inside = ((ld >= h.nim_q10) & (ld <= h.nim_q90))[sel]
        return None if inside.sum() + (~inside).sum() < 50 else float(inside.mean())
    tk = b_post[b_post.truth_E == 1][K_].drop_duplicates()                                          # alive instances only (sizes)
    if len(tk) > 8000: tk = tk.sample(8000, random_state=0)
    b_post = b_post.merge(tk, on=K_)
    out = {}
    for typ in ('pre', 'post'):
        ws = []
        for cls in (0, 1):
            c_lo = cov(typ, cls, lo)
            if c_lo is None: ws.append(1.0); continue
            if c_lo >= 0.80: ws.append(lo); continue
            a_, b_ = lo, hi
            for _ in range(iters):
                mid = 0.5 * (a_ + b_)
                if cov(typ, cls, mid) >= 0.80: b_ = mid
                else: a_ = mid
            ws.append(round(b_, 3))
        out[typ] = tuple(ws)
    return out

# ---------------------------------------------------------------------------------------------------------------------------- training
def train(tr, epochs=4, k=32, bs=512, max_trees=0, seed=0, threads=7, lr=1e-3, log=print, censor='known', growth='flex', noise=True, prior_ctx=False):
    torch.manual_seed(seed); torch.set_num_threads(threads); rng = np.random.default_rng(seed)
    B, vocab, _ = build(tr); n = B['v'].shape[0]
    if max_trees and max_trees < n: B = sub(B, torch.tensor(rng.permutation(n)[:max_trees])); n = max_trees
    model = make_model(vocab, censor=censor, growth=growth, noise=noise, prior_ctx=prior_ctx)
    phi = model.enc_params(); phi_ids = {id(p) for p in phi}; theta = [p for p in model.parameters() if id(p) not in phi_ids]
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-5)
    nb_ep = (n + bs - 1) // bs
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, max_lr=lr, total_steps=epochs * nb_ep, pct_start=0.05, anneal_strategy='cos')
    log(f'train trees {n:,}; slots {int(B["v"].sum()):,}; visible real {int(B["real"].sum()):,}; K {k} (DReG)')
    hist = []
    for ep in range(epochs):
        t0, tot, nb = time.time(), 0.0, 0
        for ix in torch.split(torch.tensor(rng.permutation(n)), bs):
            b = sub(B, ix); o = model.joint(b, k, dreg=True)
            loss_t = -(torch.logsumexp(o['lw'], 0) - math.log(k)).mean()
            wt = torch.softmax(o['lw'], 0).detach()
            loss_p = -(wt ** 2 * o['lw_dreg']).sum(0).mean()                                          # DReG surrogate (encoder)
            gt = torch.autograd.grad(loss_t, theta, retain_graph=True, allow_unused=True)
            gp = torch.autograd.grad(loss_p, phi, allow_unused=True)
            opt.zero_grad()
            for p_, g_ in list(zip(theta, gt)) + list(zip(phi, gp)): p_.grad = g_
            nn.utils.clip_grad_norm_(model.parameters(), 5.0); opt.step(); sched.step()
            tot += loss_t.item(); nb += 1
        ess = float((1 / (torch.softmax(o['lw'].detach(), 0) ** 2).sum(0)).median())
        hist.append(dict(epoch=ep, loss=tot / nb, ess_last_batch=ess, sd_disc=torch.exp(model.lsdisc).item(), sd_H=torch.exp(model.lsH).item(),
                         rho=(RHO_MAX * torch.sigmoid(model.lrho)).item(),
                         **({'sd_uD': torch.exp(model.lsu[0]).item(), 'sd_uH': torch.exp(model.lsu[1]).item()} if model.noise else {}), **model.cfg))
        log(json.dumps(hist[-1]) + f' {time.time() - t0:.0f}s')
    return model, hist
