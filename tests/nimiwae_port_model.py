"""old model against nimiwae.model on the reference's models: the same (perturbed) parameters through the rename table and the same seed;
every output of joint must be identical, the gradients within float32 round-off (1e-5 relative; D99 am. 4)
  python -I tests/nimiwae_port_model.py DATA REPO [run names]"""
import sys, math; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A, nimiwae_golden as G
from nimiwae import tensors, records, legacy, model as NM
torch.set_num_threads(1)
data = sys.argv[1]; k = M.K_ + ['invyr']; only = set(sys.argv[3].split(',')) if len(sys.argv) > 3 else None
tr = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
site = pd.read_parquet(f'{data}/site_refs.parquet'); ht = pd.read_parquet(f'{data}/ht_refs.parquet')
plots = site.merge(tr[k + ['plot_key']].drop_duplicates(k), on=k).plot_key.drop_duplicates().sample(40, random_state=0)
full = tr[tr.plot_key.isin(set(plots))].merge(ht, on=k, how='left')
b = full.merge(site[k + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=k, how='left')
b = b.merge(b[M.K_].drop_duplicates().sample(n=300, random_state=0), on=M.K_)
M.set_context(full); records.set_record_table(full)
todo = {**{n: (g, f, {}) for n, (g, f) in G.RUNS.items()}, **{n: ('flex', {}, kw) for n, kw in G.VARIANTS.items()}}
bad = 0
def same(a, b_): return a.shape == b_.shape and bool(((a == b_) | (torch.isnan(a) & torch.isnan(b_))).all()) if a.dtype != torch.bool else bool((a == b_).all())
for name, (growth, frame, kw) in todo.items():
    if only and name not in only: continue
    kw = {'age': True, 'q': 'flow', 'height': 't', **kw}
    _, v, _ = A.build(b, frame=dict(frame) or None); v.update(G.CONST); Bo, _, _ = A.build(b, v)
    Bn, _, _ = tensors.build_tensors(b, dict(v))
    torch.manual_seed(0); mo = G._perturb(A.make_model(v, growth=growth, **kw)); mo.eval()
    mn = NM.make_model(v, growth=growth, **kw); mn.eval()
    missing = mn.load_state_dict(legacy.translate_state(mo.state_dict(), growth), strict=True)
    torch.manual_seed(0); oo = mo.joint(Bo, 4, dreg=True); torch.manual_seed(0); on = mn.joint(Bn, 4, dreg=True)
    rel = lambda a_, b_: float(((a_.double() - b_.double()).abs().max() / (a_.double().abs().max() + 1e-30)))
    diff = [(x, f'{rel(t.detach(), on[legacy.JOINT_KEYS[x]].detach()):.1e}') for x, t in oo.items() if torch.is_tensor(t) and not same(t.detach(), on[legacy.JOINT_KEYS[x]].detach())]
    loss = lambda o, w, d: -(torch.logsumexp(o[w], 0) - math.log(4)).mean() - (torch.softmax(o[w], 0).detach() ** 2 * o[d]).sum(0).mean()
    loss(oo, 'lw', 'lw_dreg').backward(); loss(on, 'log_weight', 'log_weight_dreg').backward()
    go = {legacy.parameter_name(n_, growth): p.grad for n_, p in mo.named_parameters()}
    gdiff = [n_ for n_, p in mn.named_parameters() if (p.grad is None) != (go[n_] is None) or (p.grad is not None and not same(p.grad, go[n_]))]
    gworst = max([rel(go[n_], p.grad) for n_, p in mn.named_parameters() if p.grad is not None and go[n_] is not None] + [0.0])
    cfg = mn.config == mo.cfg
    wrong = bool(diff) or gworst > 1e-5 or not cfg            # outputs bit for bit; gradients within float32 round-off (D99 am. 4)
    bad += wrong
    print(('DIFFERS ' if wrong else 'same    ') + f'{name} ({growth}): outputs {diff}, gradients: {len(gdiff)} differ, worst relative {gworst:.1e}' + ('' if cfg else ' config'), flush=True)
print('PORT CHECK model:', 'outputs identical, gradients within 1e-5' if not bad else f'{bad} models differ')
sys.exit(1 if bad else 0)
