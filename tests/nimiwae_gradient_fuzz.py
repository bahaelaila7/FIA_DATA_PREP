"""Whole-model fuzz of one training step (the evidence of D108), on any frame: with parameters pushed to extremes, which of the three
gradients stops being finite? the bound's (-> the generative parameters), DReG's (-> the proposal's) and the predictive score's
(-> the generative parameters; as built, and with the draws' weights held fixed, D93 am. 8). The model is the one that trains
(cft, flow proposal, age), at its initial values, then changed as each line says. Norms are before the clip (5, on the three summed).
PASS / FAIL: with the flow at the identity nothing may be not finite, however far the other parameters are moved. The lines that
move the flow are reported.
  python -I tests/nimiwae_gradient_fuzz.py DATA REPO"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import jax, jax.numpy as jnp
from flax import nnx
from nimiwae import records, calibration
from nimiwae.constants import TREE_KEY, LATENT_DIM, PRACTICE_AREA_RATIO
from nimiwae.jax import train as T, weights
from nimiwae.jax.model import is_proposal
from nimiwae.model import make_model
from nimiwae.tensors import build_tensors, subset
from nimiwae.training import practice_tensors

data, visit = sys.argv[1], TREE_KEY + ['invyr']
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
records.set_record_table(rows)
torch.manual_seed(0); rng = np.random.default_rng(0); quiet = lambda *a, **k: None
batch, vocabulary, _ = build_tensors(rows, frame={'d90': True, 'pool': True, 'nohand': True})
vocabulary['age_coupling'] = calibration.calibrate_coupling(batch, log=quiet, sapling=False); calibration.apply_coupling(batch, vocabulary['age_coupling'])
vocabulary['miss_eps'] = calibration.calibrate_miss(batch, log=quiet); calibration.apply_miss(batch, vocabulary['miss_eps'])
copies = practice_tensors(rows, vocabulary, log=quiet)
n = batch['valid'].shape[0]
lam = PRACTICE_AREA_RATIO * copies['valid'].shape[0] / n
torch_model = make_model(vocabulary, age=True, q='flow', flow=None, height='t', growth='cft', prior_frame=False, soft_limits=False)
model = weights.from_torch(torch_model)
frame, practice, tables = T.to_device(batch), T.to_device(copies), T.record_tables(torch_model)
K, BS, PB = 16, 256, 64
trees = jnp.asarray(rng.permutation(n)[:BS], jnp.int32); ptrees = jnp.asarray(rng.integers(0, copies['valid'].shape[0], PB), jnp.int32)
fit, cop = jax.tree.map(lambda a: a[trees], frame), jax.tree.map(lambda a: a[ptrees], practice)
noise, pnoise = jax.random.normal(jax.random.key(1), (K, BS, model.noise_dim)), jax.random.normal(jax.random.key(2), (K, PB, model.noise_dim))
graph, parameters, rest = nnx.split(model, nnx.Param, ...)
keys_of = lambda path: tuple(getattr(p, 'key', getattr(p, 'name', None)) for p in path)

def gradients(p):
    (lw, lwd), vjp = jax.vjp(lambda p: nnx.merge(graph, p, rest).joint(fit, noise, tables)[:2], p)
    w = jax.nn.softmax(lw, 0)
    (bound,) = vjp((-w / BS, jnp.zeros_like(lwd)))
    (dreg,) = vjp((jnp.zeros_like(lw), -jax.lax.stop_gradient(w) ** 2 / BS))
    score = {name: jax.value_and_grad(lambda p: T.predictive_score(nnx.merge(graph, p, rest), cop, pnoise, tables, weights_gradient=flag).mean())(p) for name, flag in (('as built', True), ('fixed weights', False))}
    return lw, lwd, bound, dreg, score
gradients_jit = jax.jit(gradients)

def count(tree, which):
    bad, norm2, names = 0, 0.0, []
    for path, leaf in jax.tree_util.tree_flatten_with_path(tree)[0]:
        if is_proposal(path) != (which == 'proposal'): continue
        a = np.asarray(leaf); nb = int((~np.isfinite(a)).sum()); bad += nb
        if nb: names.append('.'.join(str(k) for k in keys_of(path)))
        norm2 += float((a[np.isfinite(a)] ** 2).sum())
    return bad, norm2 ** 0.5, names

def report(label, p):
    lw, lwd, bound, dreg, score = gradients_jit(p)
    nb = lambda a: int((~np.isfinite(np.asarray(a))).sum())
    b, d = count(bound, 'generative'), count(dreg, 'proposal')
    s = {k: count(v[1], 'generative') for k, v in score.items()}
    ess = float(np.median(1 / (np.asarray(jax.nn.softmax(lw, 0)) ** 2).sum(0))) if nb(lw) == 0 else float('nan')
    print(f'{label:46s} | log w bad {nb(lw):4d}, dreg twin bad {nb(lwd):4d}, ess {ess:5.2f} | bound grad: bad {b[0]:6d} norm {b[1]:9.3g} | DReG grad: bad {d[0]:6d} norm {d[1]:9.3g} | '
          + ' | '.join(f'score {k}: value {float(v[0]):10.4g} bad {s[k][0]:6d} norm {s[k][1] * lam:9.3g}' for k, v in score.items()), flush=True)
    for name, c in (('bound', b), ('DReG', d), *((f'score {k}', v) for k, v in s.items())):
        if c[2]: print(f'      {name}: not finite in {len(c[2])} parameter arrays, e.g. {c[2][:4]}')
    return b[0] + d[0] + sum(v[0] for v in s.values())

def changed(p, rule):
    return jax.tree_util.tree_map_with_path(lambda path, v: rule(keys_of(path), v), p)
noise_like = lambda v, sd, seed: jnp.asarray(np.random.default_rng(seed).normal(0, sd, v.shape).astype(np.float32))
print(f'{n} trees, {copies["valid"].shape[0]} practice lineages, weight of the score {lam:.3f}; K {K}, {BS} trees and {PB} copies')
flow_last = lambda k: k[0] == 'flow' and 'l2' in k
proposal = ('flow', 'encoder_statics', 'encoder_input', 'encoder', 'encoder_head', 'reconcile_embedding', 'crown_class_embedding')
held = report('as initialised', parameters)
for a in (2.0, 5.0): held += report(f'every array x {a:g} (flow: identity)', changed(parameters, lambda k, v, a=a: v * a))
for sd in (0.3, 1.0, 3.0): held += report(f'generative arrays + noise sd {sd:g} (flow: identity)', changed(parameters, lambda k, v, sd=sd: v if k[0] in proposal else v + noise_like(v, sd, 7)))
print(('PASS  ' if held == 0 else 'FAIL  ') + f'with the flow at the identity every gradient is finite: {held} entries not finite over 6 settings')
for sd in (0.1, 0.3, 1.0, 3.0): report(f'flow, last layers + noise sd {sd:g}', changed(parameters, lambda k, v, sd=sd: v + noise_like(v, sd, 7) if flow_last(k) else v))
for sd in (0.3, 1.0): report(f'every array + noise sd {sd:g}', changed(parameters, lambda k, v, sd=sd: v + noise_like(v, sd, 7)))
print('FUZZ CHECK:', 'PASS' if held == 0 else 'FAIL')
sys.exit(1 if held else 0)
