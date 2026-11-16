"""old scorer against nimiwae.scoring / readings / age_scoring: benchmark scores, instance rows, the design check, every reading and the
age scores, with the same parameters and the same seed.
  python -I tests/nimiwae_port_scoring.py DATA REPO [run names]"""
import sys, json; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A, nimiwae70_score as S, nimiwae_golden as G
from nimiwae import tensors, records, legacy, model as NM, scoring as NS, readings as NR, age_scoring as NA
torch.set_num_threads(1)
data = sys.argv[1]; k = M.K_ + ['invyr']
only = set(sys.argv[3].split(',')) if len(sys.argv) > 3 else {'d91_pool', 'd92_cr', 'd92_crx_yr', 'd92_cft', 'd92_cfc', 'd92_cftx', 'd95_cre', 'd95_cfe', 'd95_cfp', 'd96_crd', 'd96_cfd', 'd97_crk', 'd97_cfa', 'd97_csk', 'd98_hir', 'd98_hic'}
tr = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
ht = pd.read_parquet(f'{data}/ht_refs.parquet'); site = pd.read_parquet(f'{data}/site_refs.parquet'); site_old = pd.read_parquet(f'{data}/site_refs_d70.parquet'); planted = pd.read_parquet(f'{data}/planted_refs.parquet')
held = tr[tr.plot_key.isin(set(sorted(tr.plot_key.unique())[::4]))].merge(ht, on=k, how='left')
M.set_context(held); records.set_record_table(held)
bad = 0
def same(a, b):
    if isinstance(a, dict): return isinstance(b, dict) and a.keys() == b.keys() and all(same(a[x], b[x]) for x in a)
    if isinstance(a, (list, tuple)): return isinstance(b, (list, tuple)) and len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, float) or isinstance(b, float): return a == b or (a != a and b != b)
    return a == b
def frames(x, y, ren={}):
    x = x.rename(columns=ren)
    return list(x.columns) == list(y.columns) and len(x) == len(y) and all((lambda p, q: bool(((p == q) | ((p != p) & (q != q))).all()) if p.dtype.kind in 'fiub' else p.astype(str).tolist() == q.astype(str).tolist())(x[c].to_numpy(), y[c].to_numpy()) for c in y.columns)
def check(tag, ok):
    global bad; bad += not ok; print(('same    ' if ok else 'DIFFERS ') + tag, flush=True)
run = lambda f: (torch.manual_seed(5), f())[1]
for name in sorted(only):
    growth, frame = G.RUNS[name]; kw = dict(age=True, q='flow', height='t')
    _, v, _ = A.build(held, frame=dict(frame) or None); v.update(G.CONST)
    torch.manual_seed(0); mo = G._perturb(A.make_model(v, growth=growth, **kw)); mo.eval()
    mn = NM.make_model(v, growth=growth, **kw); mn.eval(); mn.load_state_dict(legacy.translate_state(mo.state_dict(), growth))
    io, inn = [], []
    check(f'{name}: completion scores and end instances', same(S.completion(mo, held, inst=io), NS.completion(mn, held, instances=inn)) and frames(io[0], inn[0]))
    check(f'{name}: instance rows', frames(S.rows91(mo, held), NS.instance_rows(mn, held)))
    check(f'{name}: existence rows', frames(S.e1_rows(mo, held), NS.existence_rows(mn, held)))
    (so, to), (sn, tn) = run(lambda: S.design_rows(mo, held, K=20)), run(lambda: NS.design_rows(mn, held, K=20))
    check(f'{name}: design rows', frames(so, sn) and same(to, tn))
    check(f'{name}: growth readings', same(run(lambda: S.growth_readings(mo, held, n_trees=400)), run(lambda: NR.growth_readings(mn, held, n_trees=400))))
    if mo.dist: check(f'{name}: disturbance readings', same(run(lambda: S.readings96(mo, held, n_trees=300, K=20)), run(lambda: NR.disturbance_readings(mn, held, n_trees=300, K=20))))
    if mo.ceil: check(f'{name}: ceiling readings', same(run(lambda: S.readings97(mo, held, n_trees=300, K=20)), run(lambda: NR.ceiling_readings(mn, held, n_trees=300, K=20))))
    if mo.hier: check(f'{name}: tree prior readings', same(run(lambda: S.readings98(mo, held, n_trees=300, K=20)), run(lambda: NR.tree_prior_readings(mn, held, n_trees=300, K=20))))
    if name in ('d92_cft', 'd98_hir'):
        ro, rn = [], []
        check(f'{name}: age scores and G1 rows', same(S.age_scores(mo, held, site, planted, site_old=site_old, rows=ro), NA.age_scores(mn, held, site, planted, site_old=site_old, rows=rn)) and frames(ro[0], rn[0]))
        check(f'{name}: age limits', same(S.age_limits(ro[0], data), NA.age_limits(rn[0], data)))
check('baselines', same(S.baselines(data, range(2), 5), NA.baselines(data, range(2))))
check('reliability', same(S.reliability(np.linspace(0, 1, 2000), (np.arange(2000) % 3 == 0).astype(float)), NS.reliability(np.linspace(0, 1, 2000), (np.arange(2000) % 3 == 0).astype(float))))
print('PORT CHECK scoring:', 'identical' if not bad else f'{bad} differences')
sys.exit(1 if bad else 0)
