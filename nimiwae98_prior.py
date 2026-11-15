"""nimiwae98_prior.py — what the D98 design rests on, measured on the training rows outside the model (DECISIONS.md D98)

  python -I nimiwae98_prior.py FRAME_DIR [--out prior.json]
  python -I nimiwae98_prior.py --selftest

Interval growth rates between two measured records of a tree (DIA in / yr, HT ft / yr; intervals over 2 years). Every quantity that predicts is
fitted on one half of the plots and read on the other. Sections:
  variance   how much of the variation of interval rates the conditions explain (cell means; boosted trees with the stand inputs)
  shrink     an earlier diameter from the later records: the tree's own later rate, a prior from the conditions, and mixtures of the two
  slowdown   the mean change of a tree's rate from one interval to the next where nothing is recorded
  release    the extra rate after neighbours were cut, by quartile of the tree's earlier rate (a factor or a step?)
  crown      whether a crown class is there at the first measured record, and how often it changes between visits
  height     an earlier height: the tree's own height rate against the species' height-diameter curve through the tree's later height
  form       the D98 constant-rate form in the open: prior (boosted, stand inputs) + shrunken tree effect, then the population-level step and
             factor that take the later rate back to the earlier interval (by what the subplot recorded and by crown class)"""
import sys, os, json, argparse; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd
import nimiwae56 as M

STAND = ['planted', 'sicond', 'siteclcd', 'physclcd', 'slope', 'canopy_pct']                       # not specific to the tree, already model inputs
DENS = ['sub_ba', 'sub_tpa']                                                                       # the subplot's basal area and density (hand-built columns)
half = lambda plot_key: pd.util.hash_pandas_object(plot_key, index=False).to_numpy() % 2 == 0     # the fitting half of the plots


def affine(x, y):
    """least-squares y = a + m x -> (a, m)"""
    x, y = np.asarray(x, float), np.asarray(y, float); m = ((x - x.mean()) * (y - y.mean())).sum() / max(((x - x.mean()) ** 2).sum(), 1e-12); return float(y.mean() - m * x.mean()), float(m)


def best_weight(own, prior, truth, grid=(0.0, 0.25, 0.5, 0.75, 1.0)):
    """the weight on `own` (against `prior`) with the smallest mean absolute error of the mixture against truth -> (weight, {weight: error})"""
    e = {w: float(np.abs(prior + w * (own - prior) - truth).mean()) for w in grid}; return min(e, key=e.get), e


def load(frame):
    cols = M.K_ + ['measdate', 'slot_kind', 'dia', 'ht', 'spcd', 'spgrpcd', 'epa_l3', 'cclcd', 'split', 'plot_key'] + STAND + DENS + [f'trt_s{k}' for k in M.TRT] + [f'dst_s{k}' for k in M.DST] + list(M.NF_RAW)
    sq = pd.read_parquet(f'{frame}/seq.parquet', columns=sorted(set(cols))); sq = sq[sq.split == 'train'].sort_values(M.K_ + ['measdate']).reset_index(drop=True)
    sq['epa_l3'] = sq.epa_l3.astype('category').cat.codes; sq['planted'] = sq.planted.astype(float)
    ef = np.stack(M.evf_features(sq), 1); nt, ns = len(M.TRT), len(M.DST) - 1
    sq['anyev'] = ef.sum(1) > 0; sq['cut_nb'] = (ef[:, nt + ns + 4] + ef[:, nt + ns + 9]) > 0
    r = sq[(sq.slot_kind == 'real') & sq.dia.notna()].copy(); r['t'] = (pd.to_datetime(r.measdate) - pd.Timestamp('2000-01-01')).dt.days / 365.25; r['fit'] = half(r.plot_key)
    return r


def intervals(r):
    g = r.groupby(M.K_, sort=False); x = r.copy()
    for c in ('dia', 'ht', 't', 'cclcd', 'sub_ba', 'canopy_pct'): x['p_' + c] = g[c].shift(1)
    iv = x[x.p_dia.notna() & (x.t - x.p_t > 2)].copy(); iv['dt'] = iv.t - iv.p_t; iv['rd'] = (iv.dia - iv.p_dia) / iv.dt; iv['rh'] = (iv.ht - iv.p_ht) / iv.dt
    iv = iv[(iv.rd > -0.1) & (iv.rd < 1.5)]; iv['cc'] = iv.p_cclcd.fillna(0).astype(int); g2 = iv.groupby(M.K_, sort=False)
    iv['p_rd'] = g2.rd.shift(1); iv['p_cut'] = g2.cut_nb.shift(1).fillna(False).astype(bool); iv['p_any'] = g2.anyev.shift(1).fillna(False).astype(bool); return iv


def sec_variance(iv, n=400000, seed=0):
    from sklearn.ensemble import HistGradientBoostingRegressor
    def r2c(keys, y, d):
        d = d.dropna(subset=[y]); m = d.groupby(keys)[y].transform('mean'); return float(1 - ((d[y] - m) ** 2).sum() / ((d[y] - d[y].mean()) ** 2).sum())
    hh = iv[(iv.rh > -2) & (iv.rh < 8)]; out = dict(cell_means={k: dict(dia=r2c(v, 'rd', iv), ht=r2c(v, 'rh', hh)) for k, v in
                                                     (('species', ['spcd']), ('species x L3', ['spcd', 'epa_l3']), ('species x L3 x crown class', ['spcd', 'epa_l3', 'cc']), ('the tree itself', M.K_))})
    cell = iv.groupby(['spcd', 'epa_l3']).rd.transform('mean'); tm = iv.groupby(M.K_).rd.transform('mean'); tot = iv.rd.var()
    out['components'] = dict(between_cells=float(((cell - iv.rd.mean()) ** 2).mean() / tot), between_trees_within_cell=float(((tm - cell) ** 2).mean() / tot), within_tree=float(((iv.rd - tm) ** 2).mean() / tot))
    tt = iv.assign(cell=cell).groupby(M.K_).agg(rm=('rd', 'mean'), cell=('cell', 'first'), n=('rd', 'size')); tt = tt[tt.n >= 2]
    out['tree_effect'] = dict(sd=float((tt.rm - tt.cell).std()), cell_mean=float(tt.cell.mean()), ratio_q10=float(np.quantile(tt.rm / tt.cell, .1)), ratio_q50=float(np.quantile(tt.rm / tt.cell, .5)), ratio_q90=float(np.quantile(tt.rm / tt.cell, .9)), near_zero=float((tt.rm < 0.02).mean()))
    s = iv.sample(min(n, len(iv)), random_state=seed); s = s.rename(columns={'p_cclcd': 'cc0', 'p_sub_ba': 'ba0', 'p_canopy_pct': 'can0'}); base = ['spcd', 'spgrpcd', 'epa_l3']
    def gb(f, y):
        ok = s[y].notna().to_numpy() & (np.abs(s[y].to_numpy()) < 8); fit = s.fit.to_numpy(); m = HistGradientBoostingRegressor(max_iter=150, learning_rate=0.1, random_state=0).fit(s[f].astype(float)[fit & ok], s[y][fit & ok])
        p, yy = m.predict(s[f].astype(float)[~fit & ok]), s[y][~fit & ok]; return float(1 - ((yy - p) ** 2).sum() / ((yy - yy.mean()) ** 2).sum())
    st = [c for c in STAND if c != 'canopy_pct'] + ['can0']
    out['boosted'] = {k: dict(dia=gb(f, 'rd'), ht=gb(f, 'rh')) for k, f in (('species, group, L3', base), ('+ crown class', base + ['cc0']), ('+ stand inputs without density', base + ['cc0'] + st), ('+ basal area and density', base + ['cc0'] + st + ['ba0', 'sub_tpa']))}
    return out


def later(r, col='dia'):
    """one row per tree with at least 3 measured `col`: the first record (1), the second (2), the last (n), and what the conditions were at the second"""
    x = r[r[col].notna() & (r[col] > 0)].copy(); g = x.groupby(M.K_, sort=False); x['k'] = g.cumcount(); x['n'] = g[col].transform('size'); x = x[x.n >= 3]
    keep = ['spcd', 'spgrpcd', 'epa_l3', 'cclcd', 'plot_key', 'fit', 'anyev', 'cut_nb'] + STAND + DENS
    a = x[x.k == 0].set_index(M.K_)[[col, 't']].rename(columns={col: 'y1', 't': 't1'}); b = x[x.k == 1].set_index(M.K_)[[col, 't', 'dia'] + keep].rename(columns={col: 'y2', 't': 't2', 'dia': 'd2'}) if col != 'dia' else x[x.k == 1].set_index(M.K_)[[col, 't'] + keep].rename(columns={col: 'y2', 't': 't2'})
    c = x.groupby(M.K_).agg(yn=(col, 'last'), tn=('t', 'last'), n=(col, 'size')); o = a.join(b).join(c); o = o[(o.tn - o.t2 > 2) & (o.t2 - o.t1 > 2)]; o['back'] = o.t2 - o.t1; o['cc'] = o.cclcd.fillna(0).astype(int); return o


def sec_shrink(x):
    x = x.copy(); x['rate'] = (x.yn - x.y2) / (x.tn - x.t2); x = x[(x.rate > -0.1) & (x.rate < 1.5)]; fit, test = x[x.fit], x[~x.fit].copy(); out = dict(test_trees=int(len(test)), years_back_median=float(test.back.median()))
    err = lambda t_, rate: np.abs(np.log(np.maximum(t_.y2 - rate * t_.back, 0.1)) - np.log(t_.y1))
    for name, keys in (('species x L3', ['spcd', 'epa_l3']), ('species x L3 x crown class', ['spcd', 'epa_l3', 'cc'])):
        cm = fit.groupby(keys).rate.agg(['mean', 'size']); cm = cm[cm['size'] >= 30]['mean'].rename('cell'); t_ = test.join(cm, on=keys); t_['cell'] = t_.cell.fillna(fit.rate.mean()); one = t_.n == 3
        out[name] = {f'{w:g}': dict(all=float(err(t_, t_.cell + w * (t_.rate - t_.cell)).mean()), one_later_interval=float(err(t_, t_.cell + w * (t_.rate - t_.cell))[one].mean()), first_below_5in=float(err(t_, t_.cell + w * (t_.rate - t_.cell))[t_.y1 < 5].mean())) for w in (0.0, 0.25, 0.5, 0.75, 1.0)}
    out['no_growth'] = float(np.abs(np.log(test.y2) - np.log(test.y1)).mean()); return out


def sec_slowdown_release(iv):
    ch = iv[iv.p_rd.notna()].copy(); quiet = ~ch.anyev & ~ch.p_any; ch['q'] = pd.qcut(ch.p_rd, 4, labels=False, duplicates='drop')
    slow = dict(n=int(quiet.sum()), mean_change=float((ch.rd - ch.p_rd)[quiet].mean()), mean_earlier_rate=float(ch.p_rd[quiet].mean()), relative=float((ch.rd - ch.p_rd)[quiet].mean() / ch.p_rd[quiet].mean()), years=float(ch.dt[quiet].mean()))
    rel = []
    for q_ in sorted(ch.q.dropna().unique()):
        a, b = ch[(ch.q == q_) & quiet], ch[(ch.q == q_) & ch.p_cut]; d0, d1, mu = float((a.rd - a.p_rd).mean()), float((b.rd - b.p_rd).mean()), float(ch[ch.q == q_].p_rd.mean())
        rel.append(dict(quartile=int(q_) + 1, earlier_rate=mu, no_event=d0, neighbours_cut_before=d1, extra=d1 - d0, factor=1 + (d1 - d0) / max(mu, 1e-6), n=int(len(b))))
    a_, m_ = affine([x['earlier_rate'] for x in rel], [x['extra'] for x in rel]); return slow, dict(by_quartile=rel, step=a_, factor=1 + m_)


def sec_crown(r):
    g = r.groupby(M.K_, sort=False); first = g.head(1); x = r.assign(p=g.cclcd.shift(1)); x = x[x.p.notna() & x.cclcd.notna()]
    return dict(recorded_at_first=float(first.cclcd.notna().mean()), same=float((x.cclcd == x.p).mean()), better=float((x.cclcd < x.p).mean()), worse=float((x.cclcd > x.p).mean()))


def sec_height(r):
    x = r[r.ht.notna() & (r.ht > 0) & (r.dia > 0)].copy(); x['lx'], x['ly'] = np.log(x.dia), np.log(x.ht); f = x[x.fit]; gs = f.groupby('spcd'); n = gs.size(); mx, my = gs.lx.transform('mean'), gs.ly.transform('mean')
    beta = (((f.lx - mx) * (f.ly - my)).groupby(f.spcd).sum() / ((f.lx - mx) ** 2).groupby(f.spcd).sum())[n >= 200].rename('beta'); ball = affine(f.lx, f.ly)[1]
    t_ = x[~x.fit].join(beta, on='spcd'); t_['beta'] = t_.beta.fillna(ball); res = t_.ly - t_.beta * t_.lx; r2 = float(1 - (res - res.groupby(t_.spcd).transform('mean')).var() / t_.ly.var())
    h = later(t_, 'ht'); d = later(t_, 'dia')[['y1', 'y2', 'yn', 'tn', 't2']].rename(columns={'y1': 'd1', 'y2': 'dd2', 'yn': 'dn', 'tn': 'dtn', 't2': 'dt2'}); h = h.join(d, how='inner').join(beta, on='spcd'); h['beta'] = h.beta.fillna(ball)
    rd = ((h.dn - h.dd2) / (h.dtn - h.dt2)).clip(-0.1, 1.5); rh = ((h.yn - h.y2) / (h.tn - h.t2)).clip(-1, 6); d1p = np.maximum(h.dd2 - rd * h.back, 0.1); e = lambda pr: float(np.abs(np.log(np.maximum(pr, 1.0)) - np.log(h.y1)).mean())
    return dict(species_with_slope=int(len(beta)), median_slope=float(beta.median()), variance_explained=r2, trees=int(len(h)), years_back_median=float(h.back.median()), fell_between_later_records=float((h.yn < h.y2).mean()),
                no_growth=e(h.y2), own_height_rate=e(h.y2 - rh * h.back), species_curve_at_predicted_dia=e(h.y2 * (d1p / h.dd2) ** h.beta), species_curve_at_true_dia=e(h.y2 * (h.d1 / h.dd2) ** h.beta))


def sec_form(x, with_density=False):
    """the constant-rate D98 form in the open. On the fitting half: a boosted prior of a tree's later rate from the conditions at its second
    record; the weight on the tree's own later rate; per group (what the subplot recorded at the second record's visit x crown class) the step
    and factor that take a tree's later rate back to its rate in the earlier interval. On the other half: the first record from the second."""
    from sklearn.ensemble import HistGradientBoostingRegressor
    x = x.copy(); x['rate'] = (x.yn - x.y2) / (x.tn - x.t2); x['early'] = (x.y2 - x.y1) / x.back; x = x[(x.rate > -0.1) & (x.rate < 1.5) & (x.early > -0.1) & (x.early < 1.5)]
    feats = ['spcd', 'spgrpcd', 'epa_l3', 'cc'] + STAND + (DENS if with_density else []); fit, test = x[x.fit], x[~x.fit].copy()
    m = HistGradientBoostingRegressor(max_iter=200, learning_rate=0.1, random_state=0).fit(fit[feats].astype(float), fit.rate); fp, tp = m.predict(fit[feats].astype(float)), m.predict(test[feats].astype(float))
    truth_f = fit.early.to_numpy(); w, _ = best_weight(fit.rate.to_numpy(), fp, truth_f)                       # the weight is chosen on the fitting half
    grp = lambda d: d.cut_nb.astype(int).astype(str) + '_' + d.anyev.astype(int).astype(str) + '_' + d.cc.astype(str)
    fs = fp + w * (fit.rate.to_numpy() - fp); G = {k: affine(fs[(grp(fit) == k).to_numpy()], truth_f[(grp(fit) == k).to_numpy()]) for k, c in grp(fit).value_counts().items() if c >= 200}; allg = affine(fs, truth_f)
    ts = tp + w * (test.rate.to_numpy() - tp); am = np.array([G.get(k, allg) for k in grp(test)]); back_rate = am[:, 0] + am[:, 1] * ts
    e = lambda rate: float(np.abs(np.log(np.maximum(test.y2 - rate * test.back, 0.1)) - np.log(test.y1)).mean()); small = (test.y1 < 5).to_numpy()
    es = lambda rate: float(np.abs(np.log(np.maximum(test.y2 - rate * test.back, 0.1)) - np.log(test.y1))[small].mean())
    return dict(test_trees=int(len(test)), weight_on_own_rate=float(w), groups=len(G), overall_step_factor=list(allg),
                no_growth=[float(np.abs(np.log(test.y2) - np.log(test.y1)).mean()), float(np.abs(np.log(test.y2) - np.log(test.y1))[small].mean())],
                own_later_rate=[e(test.rate.to_numpy()), es(test.rate.to_numpy())], prior_alone=[e(tp), es(tp)], prior_and_tree_effect=[e(ts), es(ts)], with_step_and_factor=[e(back_rate), es(back_rate)],
                step_factor_examples={k: [round(v[0], 4), round(v[1], 3)] for k, v in sorted(G.items())[:12]})


def selftest():
    ok = True
    def check(name, cond, detail=''):
        nonlocal ok; ok &= bool(cond); print(('PASS  ' if cond else 'FAIL  ') + name + (f'  {detail}' if detail else ''))
    rng = np.random.default_rng(0); x = rng.uniform(0, 1, 5000); a, m = affine(x, 0.03 + 1.2 * x + 0.001 * rng.normal(size=5000))
    check('affine recovers a step and a factor', abs(a - 0.03) < 1e-3 and abs(m - 1.2) < 1e-2, f'{a:.4f}, {m:.3f}')
    n = 20000; prior = rng.uniform(0.05, 0.3, n); truth = prior + 0.05 * rng.normal(size=n); own = truth + 0.05 * rng.normal(size=n)       # equal variances: the best weight is one half
    w, e = best_weight(own, prior, truth); check('equal noise in the prior and in the tree\'s own rate: the best weight is one half', w == 0.5 and e[0.5] < e[0.0] and e[0.5] < e[1.0], str({k: round(v, 4) for k, v in e.items()}))
    w, _ = best_weight(truth + 0.001 * rng.normal(size=n), prior, truth); check('a nearly exact own rate: all the weight on it', w == 1.0)
    k = pd.Series([f'p{i % 50}' for i in range(1000)]); h = half(k); check('the plot halves are fixed by the plot key and both non-empty', h.mean() > 0.2 and h.mean() < 0.8 and (half(k) == h).all() and pd.Series(h).groupby(k.to_numpy()).nunique().max() == 1)
    print('selftest', 'PASS' if ok else 'FAIL'); sys.exit(0 if ok else 1)


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('frame', nargs='?'); ap.add_argument('--out'); ap.add_argument('--selftest', action='store_true'); a = ap.parse_args()
    if a.selftest: selftest()
    r = load(a.frame); iv = intervals(r); x = later(r, 'dia'); slow, rel = sec_slowdown_release(iv)
    R = dict(intervals=int(len(iv)), trees=int(iv.groupby(M.K_).ngroups), rate_mean=float(iv.rd.mean()), rate_sd=float(iv.rd.std()), variance=sec_variance(iv), shrink=sec_shrink(x), slowdown=slow, release=rel, crown=sec_crown(r), height=sec_height(r),
             form=sec_form(x), form_with_density=sec_form(x, with_density=True))
    print(json.dumps(R, indent=1, default=float))
    if a.out: os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True); json.dump(R, open(a.out, 'w'), indent=1, default=float)
