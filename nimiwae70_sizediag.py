"""nimiwae70_sizediag.py — why does the hidden-size error grow with training? (DECISIONS.md D86 reading at 60, user "yes")

  python -I nimiwae70_sizediag.py --data DATA --runs out/d86_alltrees,out/d86_deep --epochs 24,36,48,60 --out out/sizediag [--sub 1.0]

The CV's size benchmark exactly (nimiwae70_score.completion: the fold's score plots, frac 0.5, random_state 2; torch seed 0 before the first
prediction; nimiwae56.bench_sizes): microplot saplings that later pass the subplot limit, their records below it hidden, sizes reconstructed
from the later records. With --sub 1.0 the MAE equals scores.json's mae_lD (checked and printed). Every hidden record is kept with:
  err = predicted - true log DIA (signed), the visits and years before the first visible record, the true DIA class, the first visible DIA,
  the observed growth rate after it, wood type, species, planted, P(exists), the 10-90 % interval and whether it covers the truth.
Writes rows_<arm>_e<epoch>.parquet and summary.json (MAE and mean signed error per checkpoint, overall and by group)."""
import sys, os, json, argparse, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, torch, pyarrow.parquet as pq
import nimiwae56 as M, nimiwae70 as A, nimiwae70_cv_legacy as C, nimiwae70_score as S

GROUPS = ('steps_before', 'years_before_cls', 'dia_cls', 'sftwd_hrdwd', 'planted', 'rate_cls')
RATES = {}                                                                                 # sapling growth rates (in / yr) of the fold's fit plots: species, wood group
RATE_MIN = 30                                                                              # growth pairs a species needs for its own rate


def sapling_rates(a):
    """median DIA growth (in / yr) of visible saplings on the fold's FIT plots (what the model trained on): consecutive real records of one tree,
    both 1 <= DIA < 5 in, at least 2 yr apart; per species (>= RATE_MIN pairs), else per wood group"""
    class F: pass
    f = F(); f.__dict__.update(vars(a)); f.plots = 'fit'
    r, _ = score_rows(f); r = r[(r.slot_kind == 'real') & r.dia.notna()].sort_values(M.K_ + ['measdate'])
    g = r.groupby(M.K_); d0, t0 = g.dia.shift(), g.measdate.shift()
    dt = (pd.to_datetime(r.measdate) - pd.to_datetime(t0)).dt.days / 365.25
    p = r.assign(rate=(r.dia - d0) / dt, dt=dt, d0=d0)
    p = p[(p.d0 >= 1) & (p.d0 < 5) & (p.dia >= 1) & (p.dia < 5) & (p.dt >= 2)]
    sp = p.groupby('species_symbol').rate.agg(['median', 'size']); wood = p.groupby('sftwd_hrdwd').rate.median()
    return dict(species={k: float(v['median']) for k, v in sp.iterrows() if v['size'] >= RATE_MIN}, wood={k: float(v) for k, v in wood.items()}, pairs=int(len(p)))


def score_rows(a):
    """the CV's score plots of the fold (and an optional paired subsample), read on demand. --plots fit: as many of the fold's FIT plots (the model
    trained on their full records, so their hidden saplings were seen in training: memorisation shows as fit << held)"""
    kc = pq.read_table(f'{a.data}/seq.parquet', columns=['plot_key', 'split']).to_pandas()
    keys = sorted(kc[kc.split == 'train'].plot_key.unique()); del kc
    held_k, _, fit_k = C.split_plots(keys, a.fold)
    sk = pd.Series(held_k).sample(frac=a.score_frac, random_state=2)                      # nimiwae70_cv.run: score_plots
    if getattr(a, 'plots', 'held') == 'fit': sk = pd.Series(fit_k).sample(n=len(sk), random_state=3)
    if a.sub < 1: sk = sk.sample(frac=a.sub, random_state=7)                              # the same subsample for every checkpoint (paired)
    return pd.read_parquet(f'{a.data}/seq.parquet', filters=[('plot_key', 'in', sorted(sk))]), len(sk)


def records(m, val, seed=0):
    torch.manual_seed(seed)                                                                # nimiwae70_score.completion's seed (0), before the size benchmark
    h, _ = M.predictions(m, M.bench_sizes(val), age='draws')
    hh = h[h.hidden & h.dia.notna() & h.nim_lD.notna()].copy()
    vis = h[(h.slot_kind == 'real') & ~h.hidden.fillna(False)].sort_values(M.K_ + ['measdate'])
    fv = vis.groupby(M.K_).agg(d_first=('dia', 'first'), t_first=('measdate', 'first'), d_second=('dia', lambda x: x.iloc[1] if len(x) > 1 else np.nan),
                               t_second=('measdate', lambda x: x.iloc[1] if len(x) > 1 else pd.NaT)).reset_index()
    hh = hh.merge(fv, on=M.K_, how='left')
    md, tf = pd.to_datetime(hh.measdate), pd.to_datetime(hh.t_first)
    hh['years_before'] = (tf - md).dt.days / 365.25
    hh['steps_before'] = hh.sort_values(M.K_ + ['measdate'], ascending=[True] * len(M.K_) + [False]).groupby(M.K_).cumcount().reindex(hh.index) + 1
    rate = (hh.d_second - hh.d_first) / ((pd.to_datetime(hh.t_second) - tf).dt.days / 365.25)
    hh['rate'] = rate
    # baselines (D86 size diagnosis): linear back-casts from the first visible record, clamped to the hidden range [1, limit)
    lo, hi = 1.0, hh.limit_in.astype(float) - 0.05 if 'limit_in' in hh else 4.95
    hh['b_own'] = np.clip(hh.d_first - rate.clip(lower=0) * hh.years_before, lo, hi)                    # the tree's own rate after the first visible record
    if RATES:                                                                              # its species' sapling rate (training plots)
        rs = hh.species_symbol.map(RATES['species']).fillna(hh.sftwd_hrdwd.map(RATES['wood']))
        hh['b_sp'] = np.clip(hh.d_first - rs.clip(lower=0) * hh.years_before, lo, hi)
    hh['err'] = hh.nim_lD - np.log(hh.dia); hh['abs_err'] = hh.err.abs()                # log scale: a share of the diameter
    hh['err_in'] = np.exp(hh.nim_lD) - hh.dia                                              # the same in inches
    hh['covered'] = (np.log(hh.dia) >= hh.nim_q10) & (np.log(hh.dia) <= hh.nim_q90)
    hh['dia_cls'] = pd.cut(hh.dia, [0, 2, 3, 4, 5, 99], right=False, labels=['1-2', '2-3', '3-4', '4-5', '5+']).astype(str)
    hh['years_before_cls'] = pd.cut(hh.years_before, [-1, 4, 7, 11, 16, 99], labels=['<4', '4-7', '7-11', '11-16', '16+']).astype(str)
    hh['rate_cls'] = pd.cut(hh.rate, [-99, 0.1, 0.2, 0.3, 0.5, 99], labels=['<0.1', '0.1-0.2', '0.2-0.3', '0.3-0.5', '0.5+']).astype(str)
    hh['planted'] = hh.planted.fillna(0).astype(int) if 'planted' in hh else 0
    keep = M.K_ + ['invyr', 'measdate', 'dia', 'nim_lD', 'nim_q10', 'nim_q90', 'nim_pE', 'err', 'abs_err', 'err_in', 'b_own'] + (['b_sp'] if RATES else []) + ['t_first', 'covered', 'years_before', 'steps_before',
                   'd_first', 'rate'] + [c for c in ('species_symbol', 'sftwd_hrdwd', 'planted', 'dia_cls', 'years_before_cls', 'rate_cls') if c in hh]
    return hh[keep]


BENCH_COLS = M.K_ + ['invyr', 'measdate', 'slot_kind', 'dia', 'thr_in', 'thr_micro', 'thr_subp', 'rcd0', 'forest_micrcond_prop', 'species_symbol',
                     'sftwd_hrdwd', 'planted', 'plot_key']


def bench_truth(data, fold, which='fit'):
    """the size benchmark's hidden records with their truth and the same features as records(), WITHOUT a model: every plot of the fold's
    `which` set (fit: the information-ceiling learner's training data), read with the benchmark's columns only"""
    kc = pq.read_table(f'{data}/seq.parquet', columns=['plot_key', 'split']).to_pandas()
    held_k, _, fit_k = C.split_plots(sorted(kc[kc.split == 'train'].plot_key.unique()), fold); del kc
    ks = fit_k if which == 'fit' else held_k
    seq = pd.read_parquet(f'{data}/seq.parquet', columns=BENCH_COLS, filters=[('plot_key', 'in', sorted(ks))])
    b = M.bench_sizes(seq); vis = b[(b.slot_kind == 'real') & ~b.hidden.fillna(False)].sort_values(M.K_ + ['measdate'])
    fv = vis.groupby(M.K_).agg(d_first=('dia', 'first'), t_first=('measdate', 'first'), d_second=('dia', lambda x: x.iloc[1] if len(x) > 1 else np.nan),
                               t_second=('measdate', lambda x: x.iloc[1] if len(x) > 1 else pd.NaT)).reset_index()
    hh = b[b.hidden & b.dia.notna()].merge(fv, on=M.K_, how='left')
    tf = pd.to_datetime(hh.t_first); hh['years_before'] = (tf - pd.to_datetime(hh.measdate)).dt.days / 365.25
    hh['steps_before'] = hh.sort_values(M.K_ + ['measdate'], ascending=[True] * len(M.K_) + [False]).groupby(M.K_).cumcount().reindex(hh.index) + 1
    hh['rate'] = (hh.d_second - hh.d_first) / ((pd.to_datetime(hh.t_second) - tf).dt.days / 365.25)
    hh['dia_cls'] = pd.cut(hh.dia, [0, 2, 3, 4, 5, 99], right=False, labels=['1-2', '2-3', '3-4', '4-5', '5+']).astype(str)
    return hh[M.K_ + ['invyr', 'measdate', 'dia', 'd_first', 'years_before', 'steps_before', 'rate', 'species_symbol', 'sftwd_hrdwd', 'planted', 'dia_cls']]


@torch.no_grad()
def reconstruction(m, val, dev='cpu'):
    """user: does the decoder output 1-2 in saplings as 1-2 in? Trees with a VISIBLE real record of 1 <= DIA < 5 in (complete lineages, nothing
    hidden). At every visible real record: (a) the posterior median of the latent DIA path given existence BEFORE it is bounded by the
    measurements (impute's lD_raw, importance-weighted, K = 100); (b) one plain decoder pass at the encoder's mean (flow: the base mean pushed
    through the flow), no weighting: the reconstruction a VAE would show. -> rows with dia, recon_post, recon_mean"""
    r = val[(val.slot_kind == 'real') & (val.dia >= 1) & (val.dia < 5)][M.K_].drop_duplicates()
    v = val.merge(r, on=M.K_); B, _, sq = A.build(v, m.vocab); torch.manual_seed(0)
    R = M.impute(m, B, K=100, age='draws')
    out = []
    for i in range(0, B['v'].shape[0], 512):
        b = {k: x.to(dev) for k, x in M.sub(B, slice(i, i + 512)).items()}; mq, lq = m.q(b)
        if getattr(m, 'qfam', 'gauss') == 'flow': zr, _ = m.flow(mq[..., m.f0:], m._hq); z = torch.cat([mq[..., :m.f0], zr], -1)
        else: z = mq
        D = m.decode(z[None], b)[0][0]; out.append(D.cpu())
    Dm = torch.cat(out); ti, po = sq._tid.to_numpy(), sq._pos.to_numpy()
    o = sq[M.K_ + ['invyr', 'slot_kind', 'dia']].assign(real=B['real'].numpy()[ti, po], mD=B['mD'].numpy()[ti, po],
                                                      recon_post=np.exp(R['lD_raw'].numpy()[ti, po]), recon_mean=Dm.numpy()[ti, po])
    return o[(o.real > 0) & (o.mD > 0) & o.dia.notna()]


CLS = [0, 2, 3, 4, 5, 99]; CLS_LAB = ['<2', '2-3', '3-4', '4-5', '5+']


@torch.no_grad()
def draw_scores(m, val, n_draws=50, K=300, seed=0):
    """user (D89): are the imputed sizes distributed like the real ones? The size benchmark's withheld records scored on posterior DRAWS
    (sample_lineages: coherent lineages, the age on its exact grid), not medians. Per record: PIT = share of draws below the truth (ties split),
    CRPS on log DIA = E|X - y| - E|X - X'| / 2; overall: the share of draws in each DIA class against the truth's share, and the PIT deciles
    (uniform = indistinguishable). Draws in which the tree does not exist at the slot count as their own class ('none')."""
    torch.manual_seed(seed); bs = M.bench_sizes(val); B, _, sq = m.build(bs, m.vocab)
    L = M.sample_lineages(m, B, n_draws=n_draws, K=K)
    ti, po = sq._tid.to_numpy(), sq._pos.to_numpy(); hid = (sq.hidden.fillna(False) & sq.dia.notna()).to_numpy()
    X = L['dia'][ti[hid], :, po[hid]]; y = sq.dia.to_numpy(float)[hid]                          # [r, draws], [r]
    ok = X > 0; lx = np.log(np.where(ok, X, np.nan)); ly = np.log(y)
    pit = (np.nansum(lx < ly[:, None], 1) + 0.5 * np.nansum(lx == ly[:, None], 1)) / ok.sum(1).clip(min=1)
    e1 = np.nanmean(np.abs(lx - ly[:, None]), 1)
    e2 = np.array([np.nanmean(np.abs(r[:, None] - r[None, :])) for r in lx])                    # E|X - X'| per record
    crps = e1 - 0.5 * e2
    cls = lambda v: pd.cut(pd.Series(v), CLS, right=False, labels=CLS_LAB).astype(str)
    share_true = cls(y).value_counts(normalize=True).reindex(CLS_LAB).fillna(0)
    dv = X[ok]; share_draw = cls(dv).value_counts().reindex(CLS_LAB).fillna(0) / X.size; share_draw['none'] = 1 - ok.mean()
    dec = np.histogram(pit[ok.any(1)], bins=np.linspace(0, 1, 11))[0] / ok.any(1).sum()
    rows = sq[hid][M.K_ + ['invyr', 'dia']].assign(pit=pit, crps=crps, n_ok=ok.sum(1))
    return dict(n=int(hid.sum()), crps=float(np.nanmean(crps)), pit_deciles=[round(float(x), 4) for x in dec],
                pit_ks=float(np.abs(np.cumsum(dec) - np.linspace(0.1, 1, 10)).max()),
                share_true={k: round(float(v), 4) for k, v in share_true.items()}, share_draws={k: round(float(v), 4) for k, v in share_draw.items()}), rows


def summarise(rows):
    s = dict(n=len(rows), mae=float(rows.abs_err.mean()), bias=float(rows.err.mean()), cover80=float(rows.covered.mean()),
             mae_in=float(rows.err_in.abs().mean()), bias_in=float(rows.err_in.mean()))
    for g in GROUPS:
        if g in rows: s[g] = {str(k): dict(n=int(len(d)), mae=float(d.abs_err.mean()), bias=float(d.err.mean()), mae_in=float(d.err_in.abs().mean()),
                                           bias_in=float(d.err_in.mean())) for k, d in rows.groupby(g)}
    return s


def main(a):
    os.makedirs(a.out, exist_ok=True); val, nplots = score_rows(a); R = json.load(open(f'{a.out}/summary.json')) if os.path.exists(f'{a.out}/summary.json') else {}
    RATES.update(sapling_rates(a)); json.dump(RATES, open(f'{a.out}/sapling_rates.json', 'w'), indent=1)
    print(f"sapling rates from {RATES['pairs']:,} growth pairs on fit plots: {len(RATES['species'])} species, wood {RATES['wood']}", flush=True)
    print(f'fold {a.fold}: {nplots:,} score plots ({a.sub:g} of the CV set), {len(val):,} rows', flush=True)
    for run in a.runs.split(','):
        arm = os.path.basename(run.rstrip('/'))
        for e in map(int, a.epochs.split(',')):
            tag = f'{arm}_e{e}'
            if tag in R: print(tag, 'done'); continue
            t0 = time.time(); m, _ = S.load(f'{run}/f{a.fold}_age1', f'model_e{e}.pt'); m.to(a.device)
            v = val.merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=M.K_ + ['invyr'], how='left') if m.height == 't' else val
            rows = records(m, v); rows.to_parquet(f'{a.out}/rows_{tag}.parquet'); s = summarise(rows)
            if a.sub >= 1:                                                                 # the full benchmark must reproduce the CV's number
                ref = json.load(open(f'{run}/f{a.fold}_age1/scores.json')).get(str(e), {}).get('completion', {}).get('mae_lD')
                s['cv_mae_lD'] = ref; s['matches_cv'] = ref is not None and abs(ref - s['mae']) < 1e-6
            s['seconds'] = round(time.time() - t0); R[tag] = s; json.dump(R, open(f'{a.out}/summary.json', 'w'), indent=1)
            print(f"{tag}: n {s['n']}, MAE {s['mae']:.4f}, bias {s['bias']:+.4f}, cover80 {s['cover80']:.3f}" + (f", CV {s['cv_mae_lD']:.4f} match {s['matches_cv']}" if 'cv_mae_lD' in s else '') + f" in {s['seconds']} s", flush=True)
    report(R)


def report(R):
    tags = list(R); arms = sorted({t.rsplit('_e', 1)[0] for t in tags})
    for arm in arms:
        ts = sorted([t for t in tags if t.startswith(arm + '_e')], key=lambda t: int(t.rsplit('_e', 1)[1]))
        print(f'\n== {arm}: ' + '  '.join(f"{t.rsplit('_e', 1)[1]}: MAE {R[t]['mae']:.4f} ({R[t].get('mae_in', float('nan')):.3f} in) bias {R[t]['bias']:+.4f} ({R[t].get('bias_in', float('nan')):+.3f} in) cov {R[t]['cover80']:.3f}" for t in ts))
        for g in GROUPS:
            if g not in R[ts[0]]: continue
            print(f'  by {g}:')
            for k in sorted(R[ts[0]][g]):
                cells = [R[t][g].get(k) for t in ts]
                print(f'    {k:>8} n {cells[0]["n"]:>5}: ' + '  '.join(f"MAE {c['mae']:.3f} bias {c['bias']:+.3f} ({c.get('bias_in', float('nan')):+.2f} in)" if c else '-' for c in cells))


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--data', required=True); ap.add_argument('--runs', required=True); ap.add_argument('--epochs', default='24,36,48,60')
    ap.add_argument('--fold', type=int, default=0); ap.add_argument('--score-frac', type=float, default=0.5); ap.add_argument('--sub', type=float, default=1.0)
    ap.add_argument('--out', default='out/sizediag'); ap.add_argument('--device', default='cpu'); ap.add_argument('--threads', type=int, default=8)
    ap.add_argument('--plots', choices=('held', 'fit'), default='held', help='fit: the fold\'s fit plots (memorisation check)')
    ap.add_argument('--report', help='print the summary of an earlier run'); a = ap.parse_args(); torch.set_num_threads(a.threads)
    report(json.load(open(f'{a.report}/summary.json'))) if a.report else main(a)
