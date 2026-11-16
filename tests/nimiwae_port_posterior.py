"""old products against nimiwae.posterior / nimiwae.benchmarks: benchmark copies, the age posterior, imputation (draws and grid), lineage
draws (draws and grid), the one-draw-set products, predictions and stand totals, with the same parameters and the same seed.
  python -I tests/nimiwae_port_posterior.py DATA REPO [run names]"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A, nimiwae_golden as G
from nimiwae import tensors, records, legacy, model as NM, posterior as P, benchmarks as BM
torch.set_num_threads(1)
data = sys.argv[1]; k = M.K_ + ['invyr']; only = set(sys.argv[3].split(',')) if len(sys.argv) > 3 else {'d91_pool', 'd92_cft', 'd96_cfd', 'd97_crk', 'd98_hir', 'v_age0_flow_gauss'}
tr = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
ht = pd.read_parquet(f'{data}/ht_refs.parquet')
full = tr[tr.plot_key.isin(set(sorted(tr.plot_key.unique())[::6]))].merge(ht, on=k, how='left')
b = full.merge(full[M.K_].drop_duplicates().sample(n=200, random_state=0), on=M.K_)
M.set_context(full); records.set_record_table(full)
bad = 0
def eq(a, c):
    a, c = np.asarray(a), np.asarray(c)
    return a.shape == c.shape and bool(((a == c) | ((a != a) & (c != c))).all())
def check(tag, ok):
    global bad; bad += not ok; print(('same    ' if ok else 'DIFFERS ') + tag, flush=True)
frames_equal = lambda x, y, ren={}: list(x.rename(columns=ren).columns) == list(y.columns) and all(eq(x.rename(columns=ren)[c].to_numpy(), y[c].to_numpy()) if x.rename(columns=ren)[c].dtype.kind in 'fiub' else x.rename(columns=ren)[c].astype(str).tolist() == y[c].astype(str).tolist() for c in y.columns)
so, sn = M.bench_sizes(b, interval=False), BM.size_benchmark(b, interval=False); eo, en = M.bench_end(b), BM.end_benchmark(b)
check('size benchmark rows', frames_equal(so, sn)); check('size benchmark rows (interval)', frames_equal(M.bench_sizes(b), BM.size_benchmark(b)))
check('end benchmark rows', frames_equal(eo, en, {'_j': '_end'}))
todo = {**{n: (g, f, {}) for n, (g, f) in G.RUNS.items()}, **{n: ('flex', {}, kw) for n, kw in G.VARIANTS.items()}}
for name in sorted(only):
    growth, frame, kw = todo[name]; kw = {'age': True, 'q': 'flow', 'height': 't', **kw}
    _, v, _ = A.build(b, frame=dict(frame) or None); v.update(G.CONST); Bo, _, _ = A.build(b, v); Bn, _, _ = tensors.build_tensors(b, dict(v))
    torch.manual_seed(0); mo = G._perturb(A.make_model(v, growth=growth, **kw)); mo.eval()
    mn = NM.make_model(v, growth=growth, **kw); mn.eval(); mn.load_state_dict(legacy.translate_state(mo.state_dict(), growth))
    ages = ('draws', 'grid') if kw['age'] else ('draws',)
    for age in ages:
        ro, rn = (torch.manual_seed(3), M.impute(mo, Bo, K=20, age=age))[1], (torch.manual_seed(3), P.impute(mn, Bn, K=20, age=age))[1]
        ren = dict(pE='p_exists', pDie='p_dead', pCut='p_cut', lD_u='log_dia_latent', lD_raw='log_dia_raw', BA_raw='basal_area_raw', lD='log_dia', lH='log_ht', q10='q10', q90='q90', BA='basal_area', in_span='in_span')
        check(f'{name}: impute, age by {age}', all(eq(ro[a], rn[c]) for a, c in ren.items()))
        lo, ln = (torch.manual_seed(3), M.sample_lineages(mo, Bo, n_draws=4, K=20, age=age))[1], (torch.manual_seed(3), P.sample_lineages(mn, Bn, n_draws=4, K=20, age=age))[1]
        check(f'{name}: lineages, age by {age}', set(lo) == set(ln) and all(eq(lo[a], ln[a]) for a in lo))
    if kw['age']:
        (go, po), (gn, pn) = (torch.manual_seed(3), A.age_posterior(mo, M.sub(Bo, slice(0, 64)), K=20))[1], (torch.manual_seed(3), P.age_posterior(mn, tensors.subset(Bn, slice(0, 64)), K=20))[1]
        check(f'{name}: age posterior', eq(go, gn) and eq(po, pn))
        xo = (torch.manual_seed(3), A.products_batch(mo, M.sub(Bo, slice(0, 64)), K=20, n_draws=3))[1]; xn = (torch.manual_seed(3), P.grid_products(mn, tensors.subset(Bn, slice(0, 64)), K=20, n_draws=3, quantiles=(0.1, 0.5, 0.9)))[1]
        s_ren = dict(W='end_weight', WaP1='exists_weight', D='dia', H='ht', lsdisc='log_sd_dia'); d_ren = dict(Dp='dia', Hp='ht', e='end', f='cause', born='born', age='age', g='age_latent')
        check(f'{name}: one-draw-set products', all(eq(xo[0][a].detach(), xn[0][c].detach()) for a, c in s_ren.items()) and all(eq(xo[1][a], xn[1][c]) for a, c in d_ren.items()) and all(eq(xo[i], xn[i]) for i in (2, 3, 4)))
    (qo, vo_), (qn, vn_) = (torch.manual_seed(3), M.predictions(mo, so, K=20, age=ages[-1]))[1], (torch.manual_seed(3), P.predictions(mn, sn, K=20, age=ages[-1]))[1]
    check(f'{name}: predictions on the size benchmark', frames_equal(qo, qn, legacy.ROW_COLUMNS) and vo_ == vn_)
    to, tn = (torch.manual_seed(3), M.stand_totals(mo, b, n_draws=4, K=20))[1], (torch.manual_seed(3), P.stand_totals(mn, b, n_draws=4, K=20))[1]
    check(f'{name}: stand totals', frames_equal(to, tn))
print('PORT CHECK posterior:', 'identical' if not bad else f'{bad} differences')
sys.exit(1 if bad else 0)
