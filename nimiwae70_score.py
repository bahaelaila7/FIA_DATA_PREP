"""D70 scoring shared by the dev eval and the cross-validation. Needs no database, so it runs on a GPU machine from the bundle."""
import sys, os, math
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A
F = M.F

def reliability(p, y, nmin=200):
    p, y = np.asarray(p, float), np.asarray(y, float); ok = ~np.isnan(p) & ~np.isnan(y); p, y = p[ok], y[ok]
    bins = np.clip((p * 10).astype(int), 0, 9); cells = []
    for b in range(10):
        m = bins == b
        if m.sum() >= nmin: cells.append(dict(decile=b, n=int(m.sum()), mean_pred=float(p[m].mean()), observed=float(y[m].mean())))
    passed = all(abs(c['mean_pred'] - c['observed']) <= 0.05 for c in cells)
    return dict(n=int(len(p)), brier=float(np.mean((p - y) ** 2)), base_rate=float(y.mean()) if len(y) else None, cells=cells, pass_=passed)

def load(d, name='model.pt'):
    ck = torch.load(f'{d}/{name}', weights_only=False, map_location='cpu'); m = A.model_from_cfg(ck['vocab'], ck['cfg']); m.load_state_dict(ck['state']); m.eval(); return m, ck

def med(x): return float(np.median(x)) if len(x) else None

END_COLS = ['dst_s30'] + M.NF_RAW   # D90: the end benchmark's subsets (fire on the subplot, neighbours recorded dead or cut), where the frame has them

def end_subsets(x):
    """D90 bars' subsets of end-benchmark instances (rows at the instance slot): fire = the subplot carries a fire code at the end slot
    (dst_s30 >= 0.5); nbgone = at least half the counted neighbours were recorded dead or cut there (counts leave the tree out)"""
    fire = x.dst_s30.fillna(0).to_numpy(float) >= 0.5 if 'dst_s30' in x else np.zeros(len(x), bool)
    if set(M.NF_RAW) <= set(x.columns):
        n = (x.nf_n_s + x.nf_n_t).to_numpy(float); g = sum(x[f'nf_{g}_{l}'].to_numpy(float) for g in M.NF_GROUPS for l in ('s', 't'))
        nbgone = (n > 0) & (g >= 0.5 * n)
    else: nbgone = np.zeros(len(x), bool)
    return fire, nbgone

def completion(m, val, seed=0, age='draws', inst=None):
    """size error on the hidden visits, E1 on the same lineages under '< limit only', E2 and E3 on censored ends.
    age: 'draws' (every latent by importance draws, the scoring of every bar registered up to D76) or 'grid' (z0 on the exact product grid, the rest
    by draws: what the products use, nimiwae56.impute(age='grid'); age models only).
    inst (D90): a list that receives the end-benchmark instance rows (keys, truths, predictions, END_COLS) for the paired bootstrap; with it the
    fire and neighbour-gone subsets' E2 / E3 are reported too (E2_fire, E3_fire, E2_nbgone, E3_nbgone and their n)."""
    torch.manual_seed(seed); out = {}
    P = lambda b: M.predictions(m, b, age=age)
    h, _ = P(M.bench_sizes(val)); hh = h[h.hidden & h.dia.notna() & h.nim_lD.notna()]; out['mae_lD'] = float((hh.nim_lD - np.log(hh.dia)).abs().mean())
    x1, _ = P(M.bench_sizes(val, interval=False)); x1 = x1[x1.truth_E.notna()]; r1 = reliability(x1.nim_pE, x1.truth_E); out['E1'] = r1['brier']; out['E1_n'] = r1['n']; out['E1_base'] = r1['base_rate']
    assert 0 < r1['base_rate'] < 1, 'E1 benchmark needs both TRUE and FALSE labels'
    b = M.bench_end(val); e, _ = P(b); x = e[e.truth_E.notna()]; out['E2'] = reliability(x.nim_pE, x.truth_E)['brier']
    g = x[x.truth_E == 0]; g = g[g.truth_cut.notna()]; out['E3'] = reliability(g.nim_pCut / (g.nim_pCut + g.nim_pDie).clip(lower=1e-9), g.truth_cut)['brier']
    if inst is not None:                                                                     # D90: subsets and the instance rows
        fire, nbg = end_subsets(x)
        for nm, msk in (('fire', fire), ('nbgone', nbg)):
            xs = x[msk]; gs = xs[(xs.truth_E == 0) & xs.truth_cut.notna()]
            out[f'E2_{nm}'] = reliability(xs.nim_pE, xs.truth_E)['brier'] if len(xs) else None; out[f'E2_{nm}_n'] = int(len(xs))
            out[f'E3_{nm}'] = reliability(gs.nim_pCut / (gs.nim_pCut + gs.nim_pDie).clip(lower=1e-9), gs.truth_cut)['brier'] if len(gs) else None; out[f'E3_{nm}_n'] = int(len(gs))
        inst.append(x[[c for c in M.K_ + ['invyr', 'plot_key', 'truth_E', 'truth_cut', 'nim_pE', 'nim_pDie', 'nim_pCut'] + END_COLS if c in x]].assign(fire=fire, nbgone=nbg))
    return out

def e1_rows(m, val, seed=0):
    """D90 am. 3: the E1 benchmark's instance rows (existence at hidden visits, '< limit only'), for a paired plot bootstrap between runs"""
    torch.manual_seed(seed); x1, _ = M.predictions(m, M.bench_sizes(val, interval=False)); x1 = x1[x1.truth_E.notna()]
    return x1[M.K_ + ['invyr', 'plot_key', 'truth_E', 'nim_pE']].assign(seed=seed)

def rows91(m, val, seed=0):
    """D91: instance rows of every completion benchmark with a per-instance loss (for paired plot bootstraps): size (|log DIA error| on hidden
    visits), E1, E2 (squared error of P(exists)), E3 (squared error of the cut share on gone instances; fire / nbgone flags as end_subsets)"""
    torch.manual_seed(seed); P = lambda b: M.predictions(m, b); K = M.K_ + ['invyr', 'plot_key']; out = []
    h, _ = P(M.bench_sizes(val)); assert h.index.is_unique; h = h.assign(_md=pd.to_datetime(h.measdate)); real = h[h.slot_kind == 'real'].sort_values(M.K_ + ['_md'])
    # D92 readings: years from the hidden visit to the tree's first visible record, and to the tree's next record
    fv = real[~real.hidden].groupby(M.K_)._md.min().rename('_fv'); nx = real.groupby(M.K_)._md.shift(-1).rename('_nx')
    h = h.join(fv, on=M.K_).join(nx); yr = lambda d: (d - h._md).dt.days / 365.25
    h = h.assign(yrs_back=yr(h._fv), yrs_next=yr(h._nx)); h = h[h.hidden & h.dia.notna() & h.nim_lD.notna()]
    out.append(h[K + ['yrs_back', 'yrs_next']].assign(bench='size', loss=(h.nim_lD - np.log(h.dia)).abs().to_numpy()))
    x1, _ = P(M.bench_sizes(val, interval=False)); x1 = x1[x1.truth_E.notna()]; out.append(x1[K].assign(bench='E1', loss=((x1.nim_pE - x1.truth_E) ** 2).to_numpy()))
    e, _ = P(M.bench_end(val)); x = e[e.truth_E.notna()]; fire, nbg = end_subsets(x)
    out.append(x[K].assign(bench='E2', loss=((x.nim_pE - x.truth_E) ** 2).to_numpy(), fire=fire.astype(float), nbgone=nbg.astype(float)))
    g = (x.truth_E == 0) & x.truth_cut.notna(); sh = (x.nim_pCut / (x.nim_pCut + x.nim_pDie).clip(lower=1e-9))
    out.append(x[K][g].assign(bench='E3', loss=((sh - x.truth_cut) ** 2).to_numpy()[g.to_numpy()], fire=fire[g.to_numpy()].astype(float), nbgone=nbg[g.to_numpy()].astype(float)))
    return pd.concat(out, ignore_index=True).assign(seed=seed)

BINS92 = dict(yrs_back=[0, 6, 11, 16, 99], yrs_next=[0, 4.5, 6.5, 9, 99])
LAG93 = [0, 6.5, 12, 18, 99]                # D93: years before the debut (subplot-level trees) or before reaching the subplot level (microplot lineages)
AREA93 = (24.0 ** 2 - 6.8 ** 2) / 6.8 ** 2  # the subplot outside the microplot over the microplot (national design radii, ft): 11.46

@torch.no_grad()
def design_rows(m, rows, K=100, seed=0):
    """D93 ruler, no labels needed. FIA's microplot is a random part of the subplot, so the microplot lineages that reach the subplot level
    show what subplot-level trees were before their debut.
    -> (slots, table). slots: one row per pre-debut slot without existence evidence of an ordinary new tree (RECONCILECD 1 / 2) first recorded
    at or above the subplot level: years before the debut, the model's P(exists), sharpness p (1 - p), the width of the 80 % size interval.
    table: per distance, the model's mean P(exists) there against the microplot lineages at the same distance before reaching the subplot
    level: the share recorded (they exist), the share with a FALSE label, the rest unknown; `inside`: the model's mean within
    [recorded, recorded + unknown] widened by 2 binomial standard errors."""
    torch.manual_seed(seed); K_ = M.K_
    md = pd.to_datetime(rows.measdate); real = rows[rows.slot_kind == 'real'].assign(_md=md[rows.slot_kind == 'real']).sort_values(K_ + ['_md'])
    first = real.groupby(K_, sort=False).head(1).set_index(K_)[['_md', 'dia']].rename(columns={'_md': '_debut', 'dia': '_d1'})
    grad = real[real.dia >= real.thr_subp].groupby(K_)._md.min().rename('_grad')
    t = rows.assign(_md=md).join(first, on=K_).join(grad, on=K_)
    sub_trees = t[(t._d1 >= t.thr_subp) & t.rcd0.isin([1, 2])][K_].drop_duplicates()
    mic = t[(t._d1 < t.thr_subp) & t._grad.notna() & (t._md < t._grad) & t.slot_kind.isin(['real', 'pre'])]
    B, _, sq = m.build(rows.merge(sub_trees.assign(_s=1), on=K_).drop(columns='_s'), m.vocab); R = M.impute(m, B, K); ti, po = sq._tid.to_numpy(), sq._pos.to_numpy()
    inv = {v: k for k, v in M.EV.items()}; sq = sq.assign(_ev=[inv[int(e)] for e in B['ev'][ti, po].numpy()], pE=R['pE'][ti, po].numpy(), q10=R['q10'][ti, po].numpy(), q90=R['q90'][ti, po].numpy())
    sq = sq.assign(_md=pd.to_datetime(sq.measdate)).join(first, on=K_); s = sq[(sq.slot_kind == 'pre') & (sq._ev == 'none')]
    strat = lambda d: np.where(d.stdorgcd.fillna(0).to_numpy(float) == 1, 'planted', 'natural') + np.where(d.sftwd_hrdwd.to_numpy(object) == 'S', '_softwood', '_hardwood')
    slots = s[K_ + ['invyr', 'plot_key']].assign(yb=((s._debut - s._md).dt.days / 365.25).to_numpy(), pE=s.pE.to_numpy(), sharp=(s.pE * (1 - s.pE)).to_numpy(), width=(s.q90 - s.q10).to_numpy(), stratum=strat(s))
    # the microplot side: the same build gives their evidence (model-free: evidence codes only)
    Bm, _, sm = m.build(rows.merge(mic[K_].drop_duplicates().assign(_s=1), on=K_).drop(columns='_s'), m.vocab); tm, pm = sm._tid.to_numpy(), sm._pos.to_numpy()
    sm = sm.assign(_ev=[inv[int(e)] for e in Bm['ev'][tm, pm].numpy()], _md=pd.to_datetime(sm.measdate)).join(grad, on=K_); sm = sm[(sm._md < sm._grad) & sm.slot_kind.isin(['real', 'pre'])]
    sm = sm.assign(yb=(sm._grad - sm._md).dt.days / 365.25, stratum=strat(sm)); cut = lambda x: pd.cut(x, LAG93, right=False)
    a = slots.groupby(cut(slots.yb), observed=True).agg(slots=('pE', 'size'), model=('pE', 'mean'), sharp=('sharp', 'mean'), width=('width', 'mean'))
    b = sm.groupby(cut(sm.yb), observed=True).agg(mic_slots=('_ev', 'size'), recorded=('slot_kind', lambda x: float((x == 'real').mean())), false=('_ev', lambda x: float((x == 'false_soft').mean())))
    tab = a.join(b, how='outer'); tab['unknown'] = (1 - tab.recorded - tab.false).clip(lower=0)
    se = lambda p, n: np.sqrt(np.clip(p * (1 - p), 1e-9, None) / n.clip(lower=1))
    tab['lo'] = tab.recorded - 2 * se(tab.recorded, tab.mic_slots); tab['hi'] = (tab.recorded + tab.unknown) + 2 * se(tab.recorded + tab.unknown, tab.mic_slots)
    tab['inside'] = (tab.model >= tab.lo) & (tab.model <= tab.hi)
    # the same at the visit before the debut by stand origin and wood group (a reading: where a shortfall sits)
    s1, m1 = slots[slots.yb < LAG93[1]], sm[sm.yb < LAG93[1]]
    st = s1.groupby('stratum').agg(slots=('pE', 'size'), model=('pE', 'mean')).join(m1.groupby('stratum').agg(mic_slots=('_ev', 'size'), recorded=('slot_kind', lambda x: float((x == 'real').mean()))), how='outer')
    out = dict(area_ratio=AREA93, subplot_trees=int(len(sub_trees)), microplot_lineages=int(mic[K_].drop_duplicates().shape[0]), count_ratio=float(len(sub_trees) / max(mic[K_].drop_duplicates().shape[0], 1)),
               sharp=float(slots.sharp.mean()), width=float(slots.width.mean()), slots=int(len(slots)),
               by_lag={str(k): {c: (None if pd.isna(v) else (bool(v) if c == 'inside' else float(v))) for c, v in r.items()} for k, r in tab.iterrows()},
               first_lag_by_stratum={str(k): {c: (None if pd.isna(v) else float(v)) for c, v in r.items()} for k, r in st.iterrows()})
    return slots, out


def size_by_distance(x, cols=('loss',)):
    """D92 reading: mean size error by years back to the first visible record and by the interval to the next record (x: size instance rows)"""
    out = {}
    for c, e in BINS92.items():
        if c not in x or x[c].notna().sum() == 0: continue
        g = x.groupby(pd.cut(x[c], e, right=False), observed=True)
        out[c] = {str(k): dict(n=int(len(v)), **{q: float(v[q].mean()) for q in cols}) for k, v in g}
    return out

@torch.no_grad()
def readings95(m, val, n_trees=20000, K=4, seed=0):
    """D95 readings of crp / cfp / cre / cfe on a sample of trees, latents from the model's prior p(z | statics) (prior_z). The share of intervals with a recorded event; for the
    event forms, at flagged intervals: the split's quantiles, how far the regime moves there (cre: |change of the log rate|; cfe: the mean
    |change of the target|) and, where the data date a disturbance or a treatment in that interval (never an input), the split against the
    recorded year's position. crp / cre: the regime's rate and ceiling excess at the first slot."""
    torch.manual_seed(seed); keys = val[M.K_].drop_duplicates(); keys = keys.sample(min(n_trees, len(keys)), random_state=seed)
    B, _, sq = A.build(val.merge(keys, on=M.K_), m.vocab); dev = next(m.parameters()).device; cap = {}; ev_ = m.growth in ('cre', 'cfe'); n = B['v'].shape[0]
    evt = B['evt'] if 'evt' in B else torch.zeros_like(B['v']); valid = B['v'].clone(); valid[:, 0] = 0
    out = dict(growth=m.growth, intervals=int(valid.sum()), flagged_share=float((evt * valid).sum() / valid.sum()) if 'evt' in B else None)
    pos = None
    if ev_ and set(M.EV_RAW) <= set(sq.columns):                                                 # the recorded years, from the data: disturbance first, else treatment
        t = (pd.to_datetime(sq.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=1) / 365.25; ch = M.ev_channels(sq, t)
        p_ = np.where(ch[0] > 0, ch[1], np.where(ch[3] > 0, ch[4], np.nan)); pos = np.full((n, M.T_MAX), np.nan, np.float32); pos[sq._tid.to_numpy(), sq._pos.to_numpy()] = p_; pos = torch.tensor(pos)
    hk = m.dout.register_forward_hook(lambda mod, i, o: cap.update(hh=i[0])); S_, C_, P_, T_, G_, K_ = [], [], [], [], [], []
    try:
        for i in range(0, n, 512):
            sl = slice(i, i + 512); s = {k: v.to(dev) for k, v in M.sub(B, sl).items()}; z = prior_z(m, s, K); m.decode(z, s); hh = cap['hh']
            if m.growth in ('cfp', 'cfe', 'cfd', 'cfa', 'cfk'):                                                       # the first regime: relaxation per decade, the DIA rate at the initial state and at the target
                x0, h0 = torch.tanh(m.ct_x(hh[:, :, 0])), torch.tanh(m.ct_h(hh[:, :, 0])); r_ = lambda x_: F.softplus(m.ct_o(x_))[..., 0]
                G_.append(torch.stack([F.softplus(m.ct_f(hh[:, :, 0])).mean(-1), r_(x0), r_(h0)], -1).reshape(-1, 3).cpu())
            if m.growth in ('cra', 'crk', 'csa', 'csk'): K_.append(torch.exp(m.grk(hh[:, :, 0]).clamp(-9.0, 0.7)).reshape(-1, 2).cpu())   # D97: the clock rate (no ceiling excess: the ceiling is the tree's own)
            if m.growth in ('crp', 'cre', 'crd'): T_.append(torch.cat([torch.exp(m.grk(hh[:, :, 0]).clamp(-9.0, 0.7)), torch.exp(m.gra(hh[:, :, 0]).clamp(-5.0, 6.0))], -1).reshape(-1, 4).cpu())
            if not ev_: continue
            fl = ((evt[sl] * valid[sl]) > 0).to(dev)[None].expand(K, -1, -1); sf = torch.sigmoid(m.evs(hh)[..., 0])
            if m.growth == 'cre': par = m.grk(hh)[..., 0]                                         # the DIA log rate each visit's state would set
            else: par = torch.tanh(m.ct_h(hh))                                                    # the target each visit's state would set
            # the regime in force before a flagged slot: the last flagged slot's (or the first slot's)
            idx = torch.zeros(K, s['v'].shape[0], dtype=torch.long, device=dev); ch = torch.zeros(K, s['v'].shape[0], M.T_MAX, device=dev)
            for t in range(1, M.T_MAX):
                prev = par[torch.arange(K, device=dev)[:, None], torch.arange(s['v'].shape[0], device=dev)[None], idx]
                d_ = (par[:, :, t] - prev).abs(); ch[:, :, t] = d_ if d_.dim() == 2 else d_.mean(-1); idx = torch.where(fl[:, :, t], torch.full_like(idx, t), idx)
            S_.append(sf[fl].cpu()); C_.append(ch[fl].cpu())
            if pos is not None: pp = pos[sl].to(dev)[None].expand(K, -1, -1); ok = fl & ~torch.isnan(pp); P_.append(torch.stack([sf[ok], pp[ok]], 1).cpu())
    finally: hk.remove()
    qq = lambda x: {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)} if len(x) else None
    if T_: t_ = torch.cat(T_).numpy(); out.update(rate_per_year=dict(dia=qq(t_[:, 0]), ht=qq(t_[:, 1])), ceiling_excess=dict(dia_in=qq(t_[:, 2]), ht_ft=qq(t_[:, 3])))
    if K_: k_ = torch.cat(K_).numpy(); out.update(rate_per_year=dict(dia=qq(k_[:, 0]), ht=qq(k_[:, 1])))
    if G_:
        g_ = torch.cat(G_).numpy(); lr_ = np.abs(np.log(np.maximum(g_[:, 2], 1e-9) / np.maximum(g_[:, 1], 1e-9)))
        out.update(relaxation_per_decade=qq(g_[:, 0]), dia_rate_in_per_decade=dict(initial=qq(g_[:, 1]), target=qq(g_[:, 2])), abs_log_target_over_initial_rate=qq(lr_))
    if ev_:
        s_ = torch.cat(S_).numpy(); c_ = torch.cat(C_).numpy(); out.update(split_at_events=qq(s_), regime_move_at_events=qq(c_), share_moves_above_0p1=float((c_ > 0.1).mean()) if len(c_) else None)
        if P_ and len(torch.cat(P_)) > 1:
            p2 = torch.cat(P_).numpy(); out['split_vs_recorded_year'] = dict(n=int(len(p2)), mean_abs_diff=float(np.abs(p2[:, 0] - p2[:, 1]).mean()), corr=float(np.corrcoef(p2[:, 0], p2[:, 1])[0, 1]) if p2[:, 0].std() > 0 and p2[:, 1].std() > 0 else None)
    return out

READ_LATENTS = 'p(z | statics)'      # what the growth readings draw their latents from; readings92 files carry it, and files without it are redone

def prior_z(m, s, K):
    """K draws of z from the model's own prior p(z | statics) for the trees of batch s -> [K, n, DZ]. NOT N(0, 1): the learned prior has its own
    means and scales (on a trained D90 model one dimension has mean 7 and sd 4, others means of 2 to 4 with sd 0.6), so standard normal draws
    are latents the model never uses. The D92 and D95 readings were first taken with those (D92 am. 13)."""
    mp, lp = m.p_z(s); return mp[None] + torch.exp(0.5 * lp)[None] * torch.randn(K, *mp.shape, device=mp.device)

ABRUPT96 = [0, 2, 3, 4, 6]        # columns of the damage tensor (M.DMG_GROUPS order): insect, fire, animal, abiotic, human
HANDLE_BAR = 0.05                 # D96: at most this posterior share of g > 0 on intervals with no recorded event (three times the background)

@torch.no_grad()
def readings96(m, val, n_trees=20000, K=100, seed=0, bs=256):
    """D96 readings of crd / cfd on a sample of held trees with their production evidence; every share is a posterior share (K draws from q,
    self-normalised weights). `quiet_on_share` is the handle bar's quantity: the share with g > 0 over intervals with no recorded event.
    by_context: the same and the mean g, with the prior's P(a > 0), where the subplot records a treatment code, a disturbance code, or
    neighbours lost by cause. damage: g on intervals whose two ends carry a damage record, where an abrupt agent is newly recorded against
    where none is, once as is and once with the tree's damage records hidden from the encoder (does growth alone find it). prior_weights: the
    per-tree weights on each event feature. moves: the split and how far the regime moved, at draws with g > 0. induce: g set to 1 against 0
    in the last recorded interval, on the posterior draws: P(die), P(cut), P(abrupt damage) there and the DIA growth of the next interval."""
    assert m.dist; torch.manual_seed(seed); keys = val[M.K_].drop_duplicates(); keys = keys.sample(min(n_trees, len(keys)), random_state=seed)
    B, _, sq = A.build(val.merge(keys, on=M.K_), m.vocab); dev = next(m.parameters()).device; n = B['v'].shape[0]; nd = len(M.DMG_GROUPS); cap = {}
    nt, ns = len(M.TRT), len(M.DST) - 1; G5 = len(M.NF_GROUPS)
    hk = m.dout.register_forward_hook(lambda mod, i, o: cap.update(hh=i[0])); acc = {k: [] for k in ('iv', 'pg', 'mg', 'pr', 'pgm', 'evf', 'dnew', 'dboth', 'w8', 'sp', 'mv', 'ind')}
    try:
        for i in range(0, n, bs):
            b = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + bs)).items()}; iv = m.g_iv(b)
            o = m.joint(b, K); w = torch.softmax(o['lw'], 0); g = o['g']; hh = cap['hh']                       # [K, n], [K, n, T], [K, n, T, d]
            pg = (w[..., None] * (g > 0)).sum(0); mg = (w[..., None] * g).sum(0)
            pr = 0.5 * torch.erfc(-m.g_prior(b) / math.sqrt(2.0))                                             # the prior's P(a > 0)
            bm = dict(b); bm['dmg'] = torch.zeros_like(b['dmg']); bm['m_dmg'] = torch.zeros_like(b['m_dmg'])    # the tree's damage records hidden,
            bm['summ'] = b['summ'].clone(); bm['summ'][:, 1:7] = 0.0                                          # and their per-tree summaries (columns 1-6 of nimiwae56.build's summ)
            om = m.joint(bm, K); pgm = (torch.softmax(om['lw'], 0)[..., None] * (om['g'] > 0)).sum(0)
            ab = b['dmg'][..., ABRUPT96].amax(-1) * b['m_dmg']; both = b['m_dmg'][:, 1:] * b['m_dmg'][:, :-1]
            dnew = torch.cat([torch.zeros_like(ab[:, :1]), ((ab[:, 1:] > 0) & (ab[:, :-1] == 0)).float() * both], 1); dboth = torch.cat([torch.zeros_like(ab[:, :1]), both], 1)
            # the split and the regime's move at draws with g > 0 (the DIA log rate for crd, the mean |target| for cfd)
            cr_ = m.growth in ('crd', 'crk', 'csk'); sf = torch.sigmoid(m.evs(hh)[..., 0]); par = m.grk(hh)[..., :1] if cr_ else torch.tanh(m.ct_h(hh)); reg = par[:, :, 0]; mv = torch.zeros_like(g)
            eff = (lambda x: x.clamp(-9.0, 0.7)) if cr_ else (lambda x: x)                      # the rate the Chapman-Richards step uses
            for t in range(1, M.T_MAX):
                new = reg + g[:, :, t, None] * (par[:, :, t] - reg); mv[:, :, t] = (eff(new) - eff(reg)).abs().mean(-1); reg = new
            on = (g > 0) & (iv[None] > 0); wt = w[..., None].expand_as(g)[on]
            acc['sp'].append(torch.stack([sf[on], wt], 1).cpu()); acc['mv'].append(torch.stack([mv[on], g[on], wt], 1).cpu())
            # induce: the last recorded interval (the one ending at the tree's last visible record), g = 1 against 0 on the same draws
            l = b['l']; ar = torch.arange(b['v'].shape[0], device=dev); ok = (l >= 1) & (l + 1 < M.T_MAX) & (b['v'].gather(1, (l + 1).clamp(max=M.T_MAX - 1)[:, None])[:, 0] > 0)
            g1 = torch.zeros_like(g); g1[:, ar, l] = 1.0; o0, o1 = m.decode(o['z'], b, g=torch.zeros_like(g), r=o.get('r')), m.decode(o['z'], b, g=g1, r=o.get('r'))   # the same draws, the ceilings included
            pick = lambda x, j: (w * x[:, ar, j]).sum(0)                                                       # posterior mean at slot j
            l1 = (l + 1).clamp(max=M.T_MAX - 1); ind = []
            for oo in (o0, o1):
                lend, dml, D = oo[2], oo[5], oo[0]
                ind += [pick(lend[..., 1].exp(), l), pick(lend[..., 2].exp(), l), pick(1 - torch.prod(1 - torch.sigmoid(dml[..., ABRUPT96]), -1), l), (w * (D[:, ar, l1] - D[:, ar, l])).sum(0)]
            quiet_l = (b['evf'][ar, l].sum(-1) == 0).float()
            acc['ind'].append(torch.stack(ind + [quiet_l, ok.float()], 1).cpu())
            for k_, v_ in (('iv', iv), ('pg', pg), ('mg', mg), ('pr', pr), ('pgm', pgm), ('evf', b['evf']), ('dnew', dnew), ('dboth', dboth)): acc[k_].append(v_.cpu())
            acc['w8'].append(F.softplus(m.g_w(m.st_p(b))).cpu())
    finally: hk.remove()
    C = {k: torch.cat(v).numpy() for k, v in acc.items()}; iv = C['iv'] > 0; e = C['evf']; qq = lambda x: {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)} if len(x) else None
    def row(mask): mk = iv & mask; return dict(n=int(mk.sum()), on_share=float(C['pg'][mk].mean()), mean_g=float(C['mg'][mk].mean()), prior_on=float(C['pr'][mk].mean())) if mk.any() else dict(n=0)
    quiet = e.sum(-1) == 0; ctx = dict(none=quiet, treatment_code=e[..., :nt].sum(-1) > 0, disturbance_code=e[..., nt:nt + ns].sum(-1) > 0)
    for j, gname in enumerate(M.NF_GROUPS): ctx[f'neighbours_lost_{gname}'] = (e[..., nt + ns + j] + e[..., nt + ns + G5 + j]) > 0
    out = dict(growth=m.growth, trees=int(n), draws=K, background=float(0.5 * math.erfc(-M.G_M0 / math.sqrt(2.0))), handle_bar=HANDLE_BAR,
               quiet_on_share=row(quiet).get('on_share'), handle_ok=bool(row(quiet).get('on_share', 1.0) <= HANDLE_BAR), all_intervals=row(np.ones_like(quiet)), by_context={k: row(v) for k, v in ctx.items()})
    db = iv & (C['dboth'] > 0); dn = db & (C['dnew'] > 0); do = db & ~(C['dnew'] > 0)
    out['damage'] = dict(intervals_with_records_at_both_ends=int(db.sum()), newly_abrupt=int(dn.sum()),
                         on_share=dict(newly_abrupt=float(C['pg'][dn].mean()) if dn.any() else None, not_new=float(C['pg'][do].mean()) if do.any() else None),
                         on_share_damage_hidden=dict(newly_abrupt=float(C['pgm'][dn].mean()) if dn.any() else None, not_new=float(C['pgm'][do].mean()) if do.any() else None))
    names = [f'trt{c}' for c in M.TRT] + [f'dst{c}' for c in M.DST if c != 60] + [f'nb_{g_}_{l_}' for l_ in ('below', 'at') for g_ in M.NF_GROUPS]
    out['prior_weights'] = {nm: dict(mean=float(C['w8'][:, j].mean()), q10=float(np.quantile(C['w8'][:, j], 0.1)), q90=float(np.quantile(C['w8'][:, j], 0.9))) for j, nm in enumerate(names)}
    wq = lambda x, w_, p: float(x[np.argsort(x)][min(np.searchsorted(np.cumsum(w_[np.argsort(x)]) / w_.sum(), p), len(x) - 1)]) if len(x) else None      # weighted quantile
    sp_, mv_ = C['sp'], C['mv']
    out['moves'] = dict(draws_on=int(len(sp_)), split={f'q{p}': wq(sp_[:, 0], sp_[:, 1], p / 100) for p in (10, 50, 90)}, regime_move={f'q{p}': wq(mv_[:, 0], mv_[:, 2], p / 100) for p in (10, 50, 90)},
                        severity={f'q{p}': wq(mv_[:, 1], mv_[:, 2], p / 100) for p in (10, 50, 90)}, share_full=float((mv_[:, 2] * (mv_[:, 1] >= 1)).sum() / mv_[:, 2].sum()) if len(mv_) else None)
    I = C['ind']; okI = I[:, 9] > 0
    def ind_row(mask):
        mk = okI & mask
        if not mk.any(): return dict(n=0)
        x = I[mk]; return dict(n=int(mk.sum()), p_die=[float(x[:, 0].mean()), float(x[:, 4].mean())], p_cut=[float(x[:, 1].mean()), float(x[:, 5].mean())], p_abrupt_damage=[float(x[:, 2].mean()), float(x[:, 6].mean())],
                               next_dia_growth_in=[float(x[:, 3].mean()), float(x[:, 7].mean())], next_growth_ratio_median=float(np.median(x[:, 7] / np.maximum(x[:, 3], 1e-6))))
    out['induce'] = dict(note='each pair: g = 0, then g = 1 in the last recorded interval', all=ind_row(np.ones(len(I), bool)), no_recorded_event=ind_row(I[:, 8] > 0), recorded_event=ind_row(I[:, 8] == 0))
    return out

@torch.no_grad()
def readings97(m, val, n_trees=20000, K=100, seed=0, bs=256, top=12):
    """D97 readings of the forms with one ceiling per tree, on a sample of held trees with their production evidence (K posterior draws,
    self-normalised weights). prior: the ceiling the non-tree inputs give (the median over trees of exp(mean), and of the spread in log).
    tree_effect: its posterior sd (prior: 1) and the sd across trees of its posterior mean (0: the ceiling is the prior's; near 1: the trees
    spread as the prior allows), per dimension. posterior_ceiling: quantiles over trees. at_ceiling: the share of valid slots whose size is
    within 0.1 % of the ceiling or above it. by_species: for the most frequent species, the prior and posterior median ceilings against the
    99th percentile of the recorded sizes of that species among the sampled trees."""
    assert m.ceil; torch.manual_seed(seed); keys = val[M.K_].drop_duplicates(); keys = keys.sample(min(n_trees, len(keys)), random_state=seed)
    B, _, sq = A.build(val.merge(keys, on=M.K_), m.vocab); dev = next(m.parameters()).device; n = B['v'].shape[0]; acc = {k: [] for k in ('pm', 'ps', 'rm', 'rs', 'la', 'atc', 'nv', 'cref')}
    for i in range(0, n, bs):
        b = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + bs)).items()}; o = m.joint(b, K); w = torch.softmax(o['lw'], 0)[..., None]; r = o['r']
        pm, ps = m.ceil_prior(b); rm = (w * r).sum(0); Ac = m.ceil_A(b, r); v = b['v'][None]
        atc = ((w * ((o['D'] >= Ac[..., :1] * (1 - 1e-3)).float() * v)).sum(0)).sum(1)                           # slots at the DIA ceiling, per tree
        for k_, v_ in (('pm', pm), ('ps', ps), ('rm', rm), ('rs', (w * (r - rm[None]) ** 2).sum(0).sqrt()), ('la', (w * torch.log(Ac)).sum(0)), ('atc', atc), ('nv', b['v'].sum(1)), ('cref', b['cref'])): acc[k_].append(v_.cpu())
    C = {k: torch.cat(v).numpy() for k, v in acc.items()}; qq = lambda x: {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)}; dims = ('dia_in', 'ht_ft')
    out = dict(growth=m.growth, trees=int(n), draws=K,
               prior=dict(ceiling={d: qq(np.exp(C['pm'][:, j])) for j, d in enumerate(dims)}, spread_log={d: qq(C['ps'][:, j]) for j, d in enumerate(dims)}),
               tree_effect={d: dict(posterior_sd_mean=float(C['rs'][:, j].mean()), sd_of_posterior_means=float(C['rm'][:, j].std()), mean=float(C['rm'][:, j].mean())) for j, d in enumerate(dims)},
               posterior_ceiling={d: qq(np.exp(C['la'][:, j])) for j, d in enumerate(dims)}, at_ceiling_share=float(C['atc'].sum() / C['nv'].sum()))
    adj = np.exp(C['pm'] - C['cref'])                                                           # am. 5: the ceiling's mean over the species' reference size, bounded to [CEIL_LO, CEIL_HI]
    out['anchor'] = dict(bounds=dict(adjustment=[M.CEIL_LO, M.CEIL_HI], spread=M.CEIL_S), reference={d: qq(np.exp(C['cref'][:, j])) for j, d in enumerate(dims)},
                         adjustment={d: dict(**qq(adj[:, j]), at_lower_bound=float((adj[:, j] <= M.CEIL_LO * 1.02).mean()), at_upper_bound=float((adj[:, j] >= M.CEIL_HI / 1.02).mean())) for j, d in enumerate(dims)},
                         spread_at_bound={d: float((C['ps'][:, j] >= M.CEIL_S - 0.01).mean()) for j, d in enumerate(dims)})
    first = sq.drop_duplicates('_tid').sort_values('_tid'); sp = first.spcd.to_numpy(); rec = sq[sq.slot_kind == 'real'] if 'slot_kind' in sq else sq
    p99 = rec.groupby('spcd').agg(dia=('dia', lambda x: x.quantile(0.99)), ht=('ht', lambda x: x.quantile(0.99)))
    rows = []
    for code, cnt in pd.Series(sp).value_counts().head(top).items():
        k = sp == code
        rows.append(dict(spcd=int(code), trees=int(cnt), reference=[float(np.exp(C['cref'][k, j][0])) for j in (0, 1)], prior_ceiling=[float(np.median(np.exp(C['pm'][k, j]))) for j in (0, 1)], posterior_ceiling=[float(np.median(np.exp(C['la'][k, j]))) for j in (0, 1)],
                         spread_log=[float(np.median(C['ps'][k, j])) for j in (0, 1)], recorded_p99=[float(p99.dia.get(code, np.nan)), float(p99.ht.get(code, np.nan))]))
    out['by_species'] = rows
    return out

@torch.no_grad()
def readings98(m, val, n_trees=20000, K=100, seed=0, bs=256):
    """D98 readings of hir / hic on a sample of held trees with their production evidence. population: what the conditions give (the rate, the
    slowdown or the cell's start-to-target change and relaxation, the fade, the height curve). caps: the share of trees whose tree-effect
    spread, response-strength spread or height-offset spread is within 1 % of its cap. tree_effects: the posterior sd (prior 1) and the sd
    across trees of the posterior mean, for the rate effect, the response strength and the height offset (K posterior draws, self-normalised
    weights). response: for four recorded events set at the second slot, by the crown class before that visit: the step and the factor (hir),
    or the change of the population rate at the target (hic). induce: the DIA growth of the interval after the last recorded visit with half
    of the neighbours at the tally level cut there against no event there, on the posterior draws."""
    assert m.hier; torch.manual_seed(seed); keys = val[M.K_].drop_duplicates(); keys = keys.sample(min(n_trees, len(keys)), random_state=seed)
    B, _, _ = A.build(val.merge(keys, on=M.K_), m.vocab); dev = next(m.parameters()).device; n = B['v'].shape[0]; nt, ns = len(M.TRT), len(M.DST) - 1; hir = m.growth == 'hir'
    EVS = {'cutting on the whole subplot (treatment 10)': (0, 1.0), 'fire on the whole subplot (disturbance 30)': (nt + 2, 1.0), 'weather on the whole subplot (disturbance 50)': (nt + 4, 1.0), 'half of the neighbours at the tally level cut': (nt + ns + 9, 0.5)}
    pop = lambda x_: F.softplus(m.h_o(x_))[..., 0]; acc = {k: [] for k in ('P', 'rm', 'rs', 'cc', 'resp', 'ind')}
    for i in range(0, n, bs):
        b = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + bs)).items()}; P = m.hier_pop(b); o = m.joint(b, K); w = torch.softmax(o['lw'], 0)[..., None]; r = o['r']; rm = (w * r).sum(0)
        cols = [P['sf'], P['ph'], P['sig'], P['sh'], P['alpha'], P['beta']] + ([P['b'], P['lam']] if hir else [pop(P['x0']), pop(P['h']), P['f'].mean(-1)])
        acc['P'].append(torch.stack(cols, 1).cpu()); acc['rm'].append(rm.cpu()); acc['rs'].append((w * (r - rm[None]) ** 2).sum(0).sqrt().cpu()); acc['cc'].append(P['ccev'][:, 1].cpu())
        rows = []
        for j, sh_ in EVS.values():                                                              # the event alone, at the second slot
            b2 = dict(b); e2 = torch.zeros_like(b['evf']); e2[:, 1, j] = sh_; b2['evf'] = e2; P2 = m.hier_pop(b2)
            rows += [P2['a'][:, 1], P2['mm1'][:, 1] + 1] if hir else [pop((P2['h'] + P2['dl'][:, 1]).clamp(-1, 1)) - pop(P2['h']), pop((P2['h'] + P2['dl'][:, 1]).clamp(-1, 1)) / pop(P2['h']).clamp(min=1e-6)]
        acc['resp'].append(torch.stack(rows, 1).cpu())
        l = b['l']; ar = torch.arange(b['v'].shape[0], device=dev); l1 = (l + 1).clamp(max=M.T_MAX - 1); ok = (l >= 1) & (l + 1 < M.T_MAX) & (b['v'].gather(1, l1[:, None])[:, 0] > 0)
        e0 = b['evf'].clone(); e0[ar, l] = 0.0; e1 = e0.clone(); e1[ar, l, nt + ns + 9] = 0.5; b0, b1 = dict(b), dict(b); b0['evf'], b1['evf'] = e0, e1
        D0, D1 = m.decode(o['z'], b0, r=r)[0], m.decode(o['z'], b1, r=r)[0]; gr = lambda D_: (w[..., 0] * (D_[:, ar, l1] - D_[:, ar, l])).sum(0)
        acc['ind'].append(torch.stack([gr(D0), gr(D1), ok.float(), P['ccev'][ar, l].float()], 1).cpu())
    C = {k: torch.cat(v).numpy() for k, v in acc.items()}; qq = lambda x: {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)}; Pm = C['P']
    out = dict(growth=m.growth, trees=int(n), draws=K, caps=dict(tree_effect_spread=float((Pm[:, 0] >= 0.99 * M.H_S).mean()), response_spread=float((Pm[:, 2] >= 0.99 * M.H_SIG).mean()), height_offset_spread=float((Pm[:, 3] >= 0.99 * M.H_SH).mean())),
               population=dict(tree_effect_spread_share=qq(Pm[:, 0]), fade_per_year=qq(Pm[:, 1]), response_spread=qq(Pm[:, 2]), height_offset_spread=qq(Pm[:, 3]), height_ft_at_7in=qq(np.exp(Pm[:, 4] + Pm[:, 5] * np.log(7.0))), height_slope=qq(Pm[:, 5])))
    if hir: out['population'].update(rate_in_per_year=qq(Pm[:, 6]), slowdown_per_year=qq(Pm[:, 7]), change_over_5p7_years=qq(np.exp(-5.7 * Pm[:, 7]) - 1))
    else: out['population'].update(rate_at_start=qq(Pm[:, 6]), rate_at_target=qq(Pm[:, 7]), target_over_start=qq(Pm[:, 7] / np.maximum(Pm[:, 6], 1e-6)), relaxation_per_year=qq(Pm[:, 8]))
    names = ('rate', 'response_strength', 'height_offset'); out['tree_effects'] = {nm: dict(posterior_sd_mean=float(C['rs'][:, j].mean()), sd_of_posterior_means=float(C['rm'][:, j].std()), mean=float(C['rm'][:, j].mean())) for j, nm in enumerate(names)}
    resp = {}
    for e_, nm in enumerate(EVS):
        resp[nm] = {f'crown class {c}': dict(n=int((C['cc'] == c).sum()), step_in_per_year=float(C['resp'][C['cc'] == c, 2 * e_].mean()), factor=float(C['resp'][C['cc'] == c, 2 * e_ + 1].mean())) for c in (2, 3, 4, 5) if (C['cc'] == c).sum() >= 20}
    out['response'] = resp; I = C['ind']; okI = I[:, 2] > 0
    out['induce'] = {f'crown class {c}': dict(n=int((okI & (I[:, 3] == c)).sum()), next_growth_no_event=float(I[okI & (I[:, 3] == c), 0].mean()), next_growth_neighbours_cut=float(I[okI & (I[:, 3] == c), 1].mean())) for c in (2, 3, 4, 5) if (okI & (I[:, 3] == c)).sum() >= 20}
    return out

@torch.no_grad()
def growth_readings(m, val, n_trees=20000, K=4, seed=0):
    """D92 readings of a cr / cfc model on a sample of trees, latents from the model's prior p(z | statics) (prior_z; z0 is not read by the decoder).
    cr: the fitted shapes p by species; per step with a real interval, the share of the gap to the ceiling that the step closes
        (its quantiles, and the share of steps closing more than 95 %: the tree sits at its ceiling and the law does not bind).
    cfc: one step over the interval against two half steps from the same state and input (relative difference of the DIA increment).
    crx (am. 3): the split's quantiles; the size of the change in the DIA log rate in intervals with a recorded disturbance or treatment code
        against those without (the change is free: does the model spend it on recorded events?); the tree's rate and ceiling excess; with
        the event-year inputs, the predicted split against the recorded disturbance year's position."""
    if m.growth in ('crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd') + M.CEIL: return readings95(m, val, n_trees, K, seed)
    if m.growth not in ('cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx'): return {}
    torch.manual_seed(seed); keys = val[M.K_].drop_duplicates(); keys = keys.sample(min(n_trees, len(keys)), random_state=seed)
    B, _, _ = A.build(val.merge(keys, on=M.K_), m.vocab); dev = next(m.parameters()).device; cap = {}
    hk = m.dout.register_forward_hook(lambda mod, i, o: cap.update(hh=i[0], o=o)); acc, tree = [], []
    try:
        for i in range(0, B['v'].shape[0], 512):
            s = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + 512)).items()}; z = prior_z(m, s, K)
            D = m.decode(z, s)[0]; hh, o = cap['hh'], cap['o']; v = s['v'][None].expand(K, -1, -1) > 0
            dt = s['cov'][..., M.COV.index('dt')].clamp(min=0.0)[None].expand(K, -1, -1)                    # decades
            if m.growth == 'cft':                                                            # am. 8: one step against two half steps of the DIA increment; rate and relaxation
                f_, h_ = F.softplus(m.ct_f(hh)), torch.tanh(m.ct_h(hh)); rt = lambda x_: F.softplus(m.ct_o(x_))[..., 0]; x = h_[:, :, 0]
                def inc(x_, t, d):
                    xm = h_[:, :, t] + (x_ - h_[:, :, t]) * torch.exp(-f_[:, :, t] * d[..., None] / 2); xn = h_[:, :, t] + (x_ - h_[:, :, t]) * torch.exp(-f_[:, :, t] * d[..., None])
                    return d * (rt(x_) + 4 * rt(xm) + rt(xn)) / 6, xn
                for t in range(1, M.T_MAX):
                    d = dt[..., t] * v[..., t]; i1, xn = inc(x, t, d); ia, xa = inc(x, t, d / 2); ib, xb = inc(xa, t, d / 2); ok = v[..., t] & (dt[..., t] > 0)
                    acc.append(torch.stack([((i1 - ia - ib).abs() / i1.clamp(min=1e-6))[ok], (xn - xb).abs().amax(-1)[ok], (i1 / d.clamp(min=1e-6))[ok], f_[:, :, t].mean(-1)[ok]], 1).cpu()); x = xn
            elif m.growth in ('crx', 'cfcx', 'cftx'):                                        # cfcx (am. 5), cftx (am. 10): the split only (no persistent parameters, no change)
                ok = v[..., 1:] & (dt[..., 1:] > 0); sf = torch.sigmoid(m.evs(hh)[..., 0])[..., 1:]; dk = m.evc(hh)[..., 0][..., 1:].abs() if m.growth == 'crx' else torch.zeros_like(sf)
                cd = (s['cov'][..., M.COV.index('dt') + 1:M.NCOV].sum(-1) > 0)[None].expand(K, -1, -1)[..., 1:]       # any treatment or disturbance code at the visit
                e0 = M.NCOV + (M.NNF if m.nbfate else 0)
                dh, dp = ((s['cov'][..., e0 + j][None].expand(K, -1, -1)[..., 1:] for j in (0, 1)) if m.evyr else (torch.zeros_like(sf), torch.zeros_like(sf)))
                acc.append(torch.stack([sf[ok], dk[ok], cd[ok].float(), dh[ok], dp[ok]], 1).cpu())
                if m.growth == 'crx': tree.append(torch.cat([torch.exp(m.grk(hh[:, :, 0]).clamp(-9.0, 0.7)), torch.exp(m.gra(hh[:, :, 0]).clamp(-5.0, 6.0))], -1).reshape(-1, 4).cpu())
            elif m.growth == 'cr':
                gap = F.softplus(o[..., 0]) + 1e-3; fr = (D[..., 1:] - D[..., :-1]) / gap[..., 1:]; ok = v[..., 1:] & (dt[..., 1:] > 0)
                acc.append(fr[ok].cpu())
            else:
                x = torch.zeros(K, s['v'].shape[0], M.CFC_M, device=dev)
                def step(x, t, d):
                    bb = torch.tanh(m.cf_b(torch.cat([x, hh[:, :, t]], -1))); g = torch.sigmoid(-m.cf_f(bb) * d[..., None])
                    return g * torch.tanh(m.cf_g(bb)) + (1 - g) * torch.tanh(m.cf_h(bb))
                for t in range(M.T_MAX):
                    one = step(x, t, dt[..., t]); two = step(step(x, t, dt[..., t] / 2), t, dt[..., t] / 2); ok = v[..., t] & (dt[..., t] > 0)
                    i1, i2 = F.softplus(m.cf_o(one))[..., 0], F.softplus(m.cf_o(two))[..., 0]
                    acc.append(((i1 - i2).abs() / i1.clamp(min=1e-6))[ok].cpu()); x = torch.where(v[..., t, None], one, x)
    finally: hk.remove()
    a = torch.cat(acc).numpy(); qq = lambda x: {f'q{p}': float(np.quantile(x, p / 100)) for p in (10, 50, 90)} if len(x) else None
    if m.growth == 'cft':
        return dict(growth='cft', steps=int(len(a)), one_vs_two_half_steps_rel_diff=qq(a[:, 0]), state_max_abs_diff=float(a[:, 1].max()), dia_rate_in_per_decade=qq(a[:, 2]), relaxation_per_decade=qq(a[:, 3]))
    if m.growth in ('cfcx', 'cftx'):
        c1, c0 = a[a[:, 2] > 0], a[a[:, 2] == 0]; dy = a[a[:, 3] > 0]
        R = dict(growth=m.growth, steps=int(len(a)), split=qq(a[:, 0]), split_coded=dict(n=int(len(c1)), **(qq(c1[:, 0]) or {})), split_uncoded=dict(n=int(len(c0)), **(qq(c0[:, 0]) or {})))
        if m.evyr and len(dy) > 1:
            R['split_vs_recorded_year'] = dict(n=int(len(dy)), mean_abs_diff=float(np.abs(dy[:, 0] - dy[:, 4]).mean()), corr=float(np.corrcoef(dy[:, 0], dy[:, 4])[0, 1]) if dy[:, 0].std() > 0 and dy[:, 4].std() > 0 else None)
        return R
    if m.growth == 'crx':
        t_ = torch.cat(tree).numpy(); c1, c0 = a[a[:, 2] > 0], a[a[:, 2] == 0]; dy = a[a[:, 3] > 0]
        R = dict(growth='crx', steps=int(len(a)), split=qq(a[:, 0]),
                 abs_change_log_rate=dict(coded=dict(n=int(len(c1)), **(qq(c1[:, 1]) or {}), share_above_0p1=float((c1[:, 1] > 0.1).mean()) if len(c1) else None),
                                          uncoded=dict(n=int(len(c0)), **(qq(c0[:, 1]) or {}), share_above_0p1=float((c0[:, 1] > 0.1).mean()) if len(c0) else None)),
                 rate_per_year=dict(dia=qq(t_[:, 0]), ht=qq(t_[:, 1])), ceiling_excess=dict(dia_in=qq(t_[:, 2]), ht_ft=qq(t_[:, 3])))
        if m.evyr and len(dy) > 1:
            R['split_vs_recorded_year'] = dict(n=int(len(dy)), mean_abs_diff=float(np.abs(dy[:, 0] - dy[:, 4]).mean()), corr=float(np.corrcoef(dy[:, 0], dy[:, 4])[0, 1]) if dy[:, 0].std() > 0 and dy[:, 4].std() > 0 else None)
        return R
    q = qq(a)
    if m.growth == 'cfc': return dict(growth='cfc', steps=int(len(a)), one_vs_two_half_steps_rel_diff=q)
    p = torch.exp(m.grp.weight.clamp(-1.0, 1.5)).cpu().numpy(); inv = {i: k for k, i in m.vocab['spcd'].items()}
    cnt = pd.Series(B['spc'].numpy()).value_counts()
    return dict(growth='cr', steps=int(len(a)), gap_share_closed=q, share_at_ceiling=float((a > 0.95).mean()),
                shape_p={str(inv.get(int(i), int(i))): dict(n=int(c), dia=float(p[int(i), 0]), ht=float(p[int(i), 1])) for i, c in cnt.head(15).items()})

@torch.no_grad()
def lineage_age(m, val, keys, K=100):
    """age at the linked visits: 10, 50, 90 % of the exact grid posterior of z0 (am. 14)"""
    trees = keys[M.K_].drop_duplicates(); b = val.merge(trees, on=M.K_); B, _, sq = A.build(b, m.vocab); dev = next(m.parameters()).device
    out = []
    for i in range(0, B['v'].shape[0], 512):
        s = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + 512)).items()}; g, p = A.age_posterior(m, s, K=K)
        zq = A.z_quantiles(g.cpu(), p.cpu(), [0.1, 0.5, 0.9]); z = torch.zeros(3, zq.shape[1], M.DZ, device=dev); z[..., 0] = zq.to(dev)
        out.append(m.ages(z, s).cpu())                                                     # [3, n, T]
    q = torch.cat(out, 1).numpy(); ti, po = sq._tid.to_numpy(), sq._pos.to_numpy()
    tr_ = {x: B[x].numpy()[ti] for x in ('lrate', 'af_shift', 'cc_la', 'has_rate')}                     # D74: the tree's observed rate and coupling shift (the residual check)
    return sq.assign(q10=q[0, ti, po], q50=q[1, ti, po], q90=q[2, ti, po], **tr_)[M.K_ + ['invyr', 'q10', 'q50', 'q90', 'lrate', 'af_shift', 'cc_la', 'has_rate']]

def prior_first(held):
    """the direct model alone, read at the first record: the joint must not be worse than this"""
    r = held[(held.slot_kind == 'real') & held.af_mu.notna()].assign(yr=lambda d: (pd.to_datetime(d.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=365.25))
    f = r.sort_values(M.K_ + ['invyr']).groupby(M.K_).first()[['yr', 'af_mu']].rename(columns=dict(yr='y0', af_mu='mu0')).reset_index()
    return r[M.K_ + ['invyr', 'yr']].merge(f, on=M.K_).assign(prior=lambda d: np.exp(d.mu0) + d.yr - d.y0)[M.K_ + ['invyr', 'prior']]

def age_scores(m, held, site, planted, seed=0, planted_frac=0.25, site_old=None, rows=None):
    """G1, G5 and the planted diagnostic on one held-out set. site: linked site trees (D70 am. 17 rule); site_old: the earlier G1 set, scored on the
    same posterior draws for continuity (G1_d70); planted: field age, a diagnostic only. rows: a list that receives the scored G1 rows (D74 guard)."""
    torch.manual_seed(seed); k = M.K_ + ['invyr']
    hk = held[held.slot_kind == 'real'][k].drop_duplicates()
    sets = {'G1': site} | ({'G1_d70': site_old} if site_old is not None else {})
    js = {nm: x.merge(hk, on=k).pipe(lambda d: d[d.estimated_age.notna()]) for nm, x in sets.items()}
    L = lineage_age(m, held, pd.concat([j[k] for j in js.values()]).drop_duplicates())                  # one exact-grid pass for both sets
    L = L.merge(prior_first(held), on=k).merge(held[held.slot_kind == 'real'][k + ['af_mu']], on=k)
    o = {}
    for nm, j in js.items():
        j = j.merge(L, on=k); t = j.truth; direct = np.exp(j.af_mu)                                    # f+p at the scored record, as am. 12 registered it
        o[nm] = dict(n=len(j), mae_joint=float((j.q50 - t).abs().mean()), bias_joint=med(j.q50 - t), mae_direct=float((direct - t).abs().mean()), bias_direct=med(direct - t),
                     mae_prior=float((j.prior - t).abs().mean()), bias_prior=med(j.prior - t), mae_current=float((j.estimated_age - t).abs().mean()), bias_current=med(j.estimated_age - t))
        o[nm.replace('G1', 'G5')] = dict(cover80=float(((t >= j.q10) & (t <= j.q90)).mean()), width=float((j.q90 / j.q10.clip(lower=0.1)).median()))
        if nm == 'G1' and rows is not None: rows.append(j)
    p = planted.merge(held[held.slot_kind == 'real'][k + ['dia', 'plot_key']], on=k); p = p[p.plot_key.isin(p.plot_key.drop_duplicates().sample(frac=planted_frac, random_state=3))]
    q = lineage_age(m, held[held.plot_key.isin(p.plot_key)], p).merge(p, on=k); q['cls'] = pd.cut(q.dia, [0, 3, 5, 7, 9, 15, 99], right=False).astype(str)
    o['planted_field'] = {c: dict(n=len(g), field=med(g.fld), bias=med(g.q50 - g.fld), cover80=float(((g.fld >= g.q10) & (g.fld <= g.q90)).mean())) for c, g in q.groupby('cls')}
    return o

BASE_DIA_CLASSES = [0, 7, 9, 11, 13, 15, 18, 22, 99]           # in; site trees are >= 5 in (right-closed classes, as first computed for D74)

def baselines(data, folds, nf):
    """G1 lookup baselines every age model must beat, on the CV's own folds: each fitted on the linked site trees of the OTHER folds' TRAIN plots and
    scored on the fold's held plots (the trees the CV's G1 scores). Lookups: training mean, training median, species median, species x DIA class median
    (falls back to the species median, then the training median); also the direct prior (exp af_mu at the scored record) and the current curated
    ages, as scored by age_scores. -> {set: {fold: {name: MAE, 'n': trees}}} for the am. 17 set (G1) and the D70 set (G1_d70)."""
    import nimiwae70_cv_legacy as C
    k = M.K_ + ['invyr']
    fr = pd.read_parquet(f'{data}/seq.parquet', columns=k + ['plot_key', 'slot_kind', 'spcd', 'dia', 'af_mu'], filters=[('split', '==', 'train')])
    keys = sorted(fr.plot_key.unique()); fr = fr[fr.slot_kind == 'real'].drop(columns='slot_kind')
    out = {}
    for nm, fn in (('G1', 'site_refs'), ('G1_d70', 'site_refs_d70')):
        s = pd.read_parquet(f'{data}/{fn}.parquet'); s = s[s.estimated_age.notna()].merge(fr, on=k); s['dcls'] = pd.cut(s.dia, BASE_DIA_CLASSES)
        out[nm] = {}
        for f in folds:
            held, _, _ = C.split_plots(keys, f); hs = set(held); h = s[s.plot_key.isin(hs)].reset_index(drop=True); o = s[~s.plot_key.isin(hs)]; t = h.truth.to_numpy()
            sp = h.spcd.map(o.groupby('spcd').truth.median()).fillna(o.truth.median())
            sd = o.groupby(['spcd', 'dcls'], observed=True).truth.median().to_dict()
            spd = pd.Series([sd.get((a_, b_), np.nan) for a_, b_ in zip(h.spcd, h.dcls)]).fillna(sp)
            mae = lambda p: float(np.abs(np.asarray(p, float) - t).mean())
            out[nm][str(f)] = dict(n=len(h), training_mean=mae(np.full(len(t), o.truth.mean())), training_median=mae(np.full(len(t), o.truth.median())),
                                   species_median=mae(sp), species_dia_median=mae(spd), direct_prior=mae(np.exp(h.af_mu)), current_ages=mae(h.estimated_age))
    return out

AGE_CLASSES = [0, 20, 40, 60, 80, 1000]                         # true age (yr), for the old-tree limitation (D81)
SP_GROUPS = {'loblolly': (131,), 'slash': (111,), 'shortleaf + Virginia pine': (110, 132), 'longleaf': (121,), 'yellow-poplar': (621,), 'sweetgum': (611,),
             'white oak': (802,), 'other oaks': tuple(c for c in range(800, 900) if c != 802)}
OLD = 60.0

def _p_above(a, q10, q50, q90):
    """P(age > a) under a two-piece lognormal through the posterior's 10 / 50 / 90 % points (torch's normal CDF: the bundle has no scipy)"""
    cdf = lambda v: torch.special.ndtr(torch.as_tensor(np.asarray(v, np.float64))).numpy()
    mu, x = np.log(np.asarray(q50, float)), np.log(a); sl = (mu - np.log(np.clip(np.asarray(q10, float), 0.5, None))) / 1.2816; su = (np.log(np.asarray(q90, float)) - mu) / 1.2816
    return np.where(x >= mu, 1 - cdf((x - mu) / su), 1 - cdf((x - mu) / sl))

def age_limits(rows, data):
    """D81: the documented old-tree limitation, re-measured on a run's scored G1 rows (truth, q10 / q50 / q90; the frame gives the species).
    -> by true-age class (MAE, median bias, share above the 90 % limit), old trees (>= OLD) by species group, and the population tail: trees older
    than A observed vs expected from the posteriors vs counted from the medians"""
    k = M.K_ + ['invyr']
    sp = pd.read_parquet(f'{data}/seq.parquet', columns=k + ['spcd', 'slot_kind'], filters=[('split', '==', 'train')])
    g = rows.merge(sp[sp.slot_kind == 'real'][k + ['spcd']].drop_duplicates(k), on=k, how='left'); e = g.q50 - g.truth
    cls = pd.cut(g.truth, AGE_CLASSES, right=False)
    by_age = {str(c): dict(n=int(len(x)), mae=float(e[x.index].abs().mean()), bias=med(e[x.index]), above_q90=float((x.truth > x.q90).mean()), below_q10=float((x.truth < x.q10).mean()))
              for c, x in g.groupby(cls, observed=True)}
    o = g.truth >= OLD
    by_sp = {nm: dict(n=int((o & g.spcd.isin(s)).sum()), mae=float(e[o & g.spcd.isin(s)].abs().mean()) if (o & g.spcd.isin(s)).any() else None,
                      bias=med(e[o & g.spcd.isin(s)]), median_truth=med(g.truth[o & g.spcd.isin(s)])) for nm, s in SP_GROUPS.items()}
    tail = {str(A): dict(observed=int((g.truth > A).sum()), expected_from_posteriors=float(_p_above(A, g.q10, g.q50, g.q90).sum()), from_medians=int((g.q50 > A).sum()))
            for A in (40, 60, 80, 100)}
    return dict(n=int(len(g)), by_true_age=by_age, old_by_species=by_sp, tail=tail, calibration_by_prediction_decile=[med((x.truth - x.q50)) for _, x in g.groupby(pd.qcut(g.q50, 10, labels=False))])
