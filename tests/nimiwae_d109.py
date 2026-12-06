"""D109, the parts that need no data:
  A  DReG's fixed density at the draw's known origin (flow.CondFlow.at_origin) against the analytic inverse: in float64 the same gradient
     to the base Gaussian's parameters and to the flow's, the value of e exactly as drawn, the same log determinant; in float32 it is
     reported beside the analytic inverse's
  B  a clip per side (train.clip_by_side): each side clipped by its own norm, as optax.clip_by_global_norm on that side alone; a side
     under the limit is untouched; a side over it has norm `limit` and its direction
  C  what a stopped training writes (train.describe_report): the norms are taken on the side a gradient trains, entries that are not
     finite are counted and named
  python -I tests/nimiwae_d109.py REPO"""
import sys; sys.path.insert(0, sys.argv[1])
import numpy as np
import jax, jax.numpy as jnp
jax.config.update('jax_enable_x64', True)
import optax
from flax import nnx
from nimiwae.jax import train
from nimiwae.jax.flow import CondFlow

failed = []
def check(name, ok, said):
    print(('PASS  ' if ok else 'FAIL  ') + f'{name}: {said}', flush=True)
    if not ok: failed.append(name)
bad = lambda a: int((~np.isfinite(np.asarray(a))).sum())

# ---- A: the flow
DIM, CTX, TREES, DRAWS = 15, 8, 64, 16
def setup(dtype, last_layer_sd, seed):
    flow = CondFlow(DIM, CTX, layers=6, hidden=64, bins=8, bound=5.0, rngs=nnx.Rngs(seed))
    graph, state = nnx.split(flow)
    r = np.random.default_rng(seed)
    def changed(path, v):
        keys = tuple(getattr(p, 'key', getattr(p, 'name', None)) for p in path)
        v = np.asarray(v, np.float64)
        if 'l2' in keys: v = v + r.normal(0, last_layer_sd, v.shape)           # the last layer starts at 0: away from the identity
        return jnp.asarray(v, dtype)
    state = jax.tree_util.tree_map_with_path(changed, state)
    c = jnp.asarray(r.normal(0, 1, (TREES, CTX)), dtype)
    base = dict(mean=jnp.asarray(r.normal(0, 1.5, (TREES, DIM)), dtype), log_sd=jnp.asarray(r.normal(-0.3, 0.4, (TREES, DIM)), dtype))    # some draws fall outside the box
    noise, weight = jnp.asarray(r.normal(0, 1, (DRAWS, TREES, DIM)), dtype), jnp.asarray(r.dirichlet(np.ones(DRAWS) * 0.3, TREES).T ** 2, dtype)
    return graph, state, c, base, noise, weight

def fixed_density(graph, state, c, base, noise, weight, how):
    """sum of weight x log q(z) with q's parameters held fixed, z = T(e) keeping its path: the DReG term of the proposal (model.log_q_fixed)"""
    stop = jax.lax.stop_gradient
    def value(state, base):
        flow = nnx.merge(graph, state)
        e = base['mean'] + jnp.exp(base['log_sd']) * noise
        z, _ = flow(e, c)
        still = nnx.merge(graph, jax.tree.map(stop, state))
        back, log_det = still(z, c, inverse=True) if how == 'analytic' else still.at_origin(z, c, e)
        mean, log_sd = stop(base['mean']), stop(base['log_sd'])
        log_q = (-0.5 * ((back - mean) / jnp.exp(log_sd)) ** 2 - log_sd).sum(-1) + log_det
        return (weight * log_q).sum(), (back, log_det, e)
    (gradient, (back, log_det, e)) = jax.grad(value, argnums=(0, 1), has_aux=True)(state, base)
    return jax.tree.leaves(gradient), back, log_det, e

worst, exact, det, outside = 0.0, True, 0.0, 0.0
for sd in (0.02, 0.05):                       # a trained flow's last layers average |w| ~ 0.004; from 0.2 the flow itself is ill-conditioned (D108)
    args = setup(jnp.float64, sd, seed=3)
    g_analytic, back_a, det_a, e = fixed_density(*args, how='analytic')
    g_origin, back_o, det_o, _ = fixed_density(*args, how='origin')
    scale = max(float(jnp.abs(a).max()) for a in g_analytic)
    difference = max(float(jnp.abs(a - b).max()) for a, b in zip(g_analytic, g_origin)) / scale
    worst, exact, det, outside = max(worst, difference), exact and bool(jnp.array_equal(back_o, e)), max(det, float(jnp.abs(det_o - det_a).max())), float((jnp.abs(e) > 5).mean())
    print(f'A  float64, last layer sd {sd}: the gradients differ by {difference:.1e} of the largest entry ({scale:.3g}); the analytic inverse returns e within {float(jnp.abs(back_a - e).max()):.1e}; '
          f'{100 * outside:.1f} % of the coordinates start outside the box')
check('A at the known origin = the analytic inverse to first order (float64)', worst < 1e-7, f'largest relative difference of the gradients {worst:.1e} (bar 1e-7)')
check('A the origin keeps its value exactly', exact, 'e is returned bitwise as drawn at both sizes' if exact else 'values differ')
check('A its log determinant is the analytic one (float64)', det < 1e-8, f'largest difference {det:.1e} (bar 1e-8)')
check('A the test covers coordinates outside the box', outside > 0.001, f'{100 * outside:.2f} % of the coordinates start outside (the identity there)')
print('A  float32, last layer sd | at the known origin: entries not finite, largest | analytic inverse: entries not finite | the two differ by (of the largest entry)')
origin_bad = 0
for sd in (0.02, 0.05, 0.1):
    args = setup(jnp.float32, sd, seed=3)
    g_origin, g_analytic = fixed_density(*args, how='origin')[0], fixed_density(*args, how='analytic')[0]
    count_o, count_a = sum(bad(a) for a in g_origin), sum(bad(a) for a in g_analytic)
    origin_bad += count_o
    scale = max(float(jnp.abs(a).max()) for a in g_origin)
    print(f'   {sd:5.2f} | {count_o:6d} {scale:.3g} | {count_a:6d} | {max(float(jnp.abs(a - b).max()) for a, b in zip(g_analytic, g_origin)) / scale:.1e}')
check('A the gradient at the known origin is finite in float32 on a well-conditioned flow', origin_bad == 0, f'{origin_bad} entries not finite over 3 sizes')

# ---- B: a clip per side
r = np.random.default_rng(0)
tree = lambda proposal_size, generative_size: dict(encoder_head=dict(kernel=jnp.asarray(r.normal(0, proposal_size, (16, 8))), bias=jnp.asarray(r.normal(0, proposal_size, 8))),
                                                 flow=dict(l2=jnp.asarray(r.normal(0, proposal_size, (4, 4)))), decoder_head=dict(kernel=jnp.asarray(r.normal(0, generative_size, (16, 8)))),
                                                 prior_head=dict(bias=jnp.asarray(r.normal(0, generative_size, 8))))
PROPOSAL, GENERATIVE = ('encoder_head', 'flow'), ('decoder_head', 'prior_head')
norm = lambda t, keys: float(jnp.sqrt(sum(jnp.sum(a ** 2) for k in keys for a in jax.tree.leaves(t[k]))))
alone = lambda t, keys: optax.clip_by_global_norm(5.0).update({k: t[k] for k in keys}, optax.EmptyState())[0]
equal = lambda a, b: all(bool(jnp.array_equal(x, y)) for x, y in zip(jax.tree.leaves(a), jax.tree.leaves(b)))
ok, said = True, []
for proposal_size, generative_size in ((100.0, 0.01), (0.01, 100.0), (100.0, 100.0), (0.01, 0.01)):
    g = tree(proposal_size, generative_size)
    clipped, compiled = train.clip_by_side(g), jax.jit(train.clip_by_side)(g)                # compiled, the last digit may differ (seen: 2e-16)
    as_optax = equal({k: clipped[k] for k in PROPOSAL}, alone(g, PROPOSAL)) and equal({k: clipped[k] for k in GENERATIVE}, alone(g, GENERATIVE))
    as_optax &= max(float(jnp.abs(x - y).max()) for x, y in zip(jax.tree.leaves(clipped), jax.tree.leaves(compiled))) < 1e-12
    norms = norm(clipped, PROPOSAL), norm(clipped, GENERATIVE)
    expected = min(norm(g, PROPOSAL), 5.0), min(norm(g, GENERATIVE), 5.0)
    untouched = all(equal(clipped[k], g[k]) for keys, size in ((PROPOSAL, proposal_size), (GENERATIVE, generative_size)) if size < 1 for k in keys)
    cosine = sum(float(jnp.sum(a * b)) for a, b in zip(jax.tree.leaves(clipped), jax.tree.leaves(g))) / (norm(clipped, PROPOSAL + GENERATIVE) * norm(g, PROPOSAL + GENERATIVE))
    ok &= as_optax and untouched and abs(norms[0] - expected[0]) < 1e-9 and abs(norms[1] - expected[1]) < 1e-9
    said.append(f'({norm(g, PROPOSAL):.3g}, {norm(g, GENERATIVE):.3g}) -> ({norms[0]:.3g}, {norms[1]:.3g})')
    joint = optax.clip_by_global_norm(5.0).update(g, optax.EmptyState())[0]
    if proposal_size > 1 > generative_size: small_side = norm(joint, GENERATIVE) / norm(g, GENERATIVE), norm(clipped, GENERATIVE) / norm(g, GENERATIVE)
check('B each side clipped by its own norm, as optax on that side alone', ok, 'norms (proposal, generative) before -> after: ' + '; '.join(said))
check('B a large proposal gradient no longer shrinks the generative side', small_side[0] < 0.01 and small_side[1] == 1.0, f'the generative side keeps {small_side[0]:.2e} of its size under the joint clip, {small_side[1]:g} under a clip per side')

# ---- C: the report of a stopped training
names = [('encoder_head.kernel', True), ('flow.layers.0.l2.kernel', True), ('decoder_head.kernel', False), ('prior_head.bias', False)]
rows = lambda *pairs: np.array(pairs, np.float32)
report = dict(loss=np.float32('nan'), mean_score=np.float32(-3.0), log_weight_not_finite=np.int32(4), log_weight_dreg_not_finite=np.int32(7), z_not_finite=np.int32(0),
              z_largest=np.array([1.5, 30.0], np.float32), z_outside=np.array([0.0, 0.25], np.float32), parameters=rows((0, 4.0), (0, 5.0), (0, 16.0), (0, 0.0)),
              bound_gradient=rows((0, 100.0), (0, 100.0), (0, 9.0), (0, 16.0)), dreg_gradient=rows((0, 9.0), (3, 16.0), (0, 400.0), (0, 400.0)),
              score_gradient=rows((0, 1e6), (0, 1e6), (2, 1.0), (0, 3.0)))
d = train.describe_report(report, names, practice_weight=0.16)
ok = (d['loss'] != d['loss'] and d['log_weights_not_finite'] == 4 and d['dreg_log_weights_not_finite'] == 7 and d['latent_largest_by_dimension'] == [1.5, 30.0]
      and d['parameters_before_the_step']['norm'] == 5.0 and d['parameters_before_the_step']['arrays_not_finite'] == 0
      and d['bound_gradient']['norm_of_finite_entries'] == 5.0 and d['bound_gradient']['arrays_not_finite'] == 0                   # the generative arrays only: sqrt(9 + 16)
      and d['dreg_gradient']['norm_of_finite_entries'] == 5.0 and d['dreg_gradient']['first_arrays_not_finite'] == ['flow.layers.0.l2.kernel (3)']
      and d['score_gradient']['norm_of_finite_entries'] == 2.0 and d['score_gradient']['entries_not_finite'] == 2 and d['score_gradient']['weight'] == 0.16)
check('C the report of a stopped training', ok, f'norms on the side each gradient trains (bound {d["bound_gradient"]["norm_of_finite_entries"]:g}, DReG {d["dreg_gradient"]["norm_of_finite_entries"]:g}, score {d["score_gradient"]["norm_of_finite_entries"]:g}); '
      f'not finite: DReG {d["dreg_gradient"]["first_arrays_not_finite"]}, score {d["score_gradient"]["first_arrays_not_finite"]}')
print('D109 CHECK:', 'PASS' if not failed else 'FAIL: ' + '; '.join(failed))
sys.exit(1 if failed else 0)
