"""The flow's numerics in float32 (the evidence of D108), no data needed. The code that trains is used as it is.
  A  one spline at parameters of growing size: the forward pass (value, log slope, gradient) must be finite: PASS / FAIL. The analytic
     inverse is reported: how far inverse(forward(x)) is from x, and how many of its values and gradients are not finite, also at a
     draw of weight 0 (DReG multiplies the gradient of a draw by its weight: 0 x inf = nan).
  B  the flow of the model (15 coordinates, 6 coupling layers) with its last layers away from 0: the size of the spline parameters
     the conditioner then gives, the smallest slope, and how far the inverse pass is from the input in float64 and in float32.
  python -I tests/nimiwae_flow_stress.py REPO"""
import sys; sys.path.insert(0, sys.argv[1])
import numpy as np
import jax, jax.numpy as jnp
jax.config.update('jax_enable_x64', True)
from flax import nnx
from nimiwae.jax.flow import rq_spline, CondFlow, D_ID

bad = lambda a: int((~np.isfinite(np.asarray(a))).sum())
K, B, N = 8, 5.0, 200_000
rng = np.random.default_rng(0)
forward = lambda x, uw, uh, ud: rq_spline(x, uw, uh, ud, False, B)
inverse = lambda y, uw, uh, ud: rq_spline(y, uw, uh, ud, True, B)
both = lambda f: jax.jit(jax.grad(lambda x, uw, uh, ud: f(x, uw, uh, ud)[0].sum() + f(x, uw, uh, ud)[1].sum()))
forward_gradient, inverse_gradient = both(forward), both(inverse)
weightless = jax.jit(jax.grad(lambda y, uw, uh, ud: (0.0 * inverse(y, uw, uh, ud)[0]).sum() + (0.0 * inverse(y, uw, uh, ud)[1]).sum()))
print(f'A  one spline, float32, {N:,} points inside the box; the parameters are normal with the sd given')
print('   sd | forward not finite: value, log slope, gradient | analytic inverse not finite: value, log slope, gradient, gradient at weight 0 | |x - inverse(forward(x))|: p99, largest | the same in float64: largest')
forward_bad = 0
for size in (1, 3, 10, 30, 100, 300):
    wide = [rng.normal(0, size, (N, K)), rng.normal(0, size, (N, K)), rng.normal(0, size, (N, K - 1)) + D_ID]
    x_wide = rng.uniform(-B, B, N)
    parameters, x = [a.astype(np.float32) for a in wide], x_wide.astype(np.float32)
    y, slope = jax.jit(forward)(x, *parameters); back, back_slope = jax.jit(inverse)(y, *parameters)
    counts = bad(y), bad(slope), bad(forward_gradient(x, *parameters))
    forward_bad += sum(counts)
    trip = np.abs(np.asarray(back) - x); trip = trip[np.isfinite(trip)]
    exact = np.abs(np.asarray(jax.jit(inverse)(jax.jit(forward)(x_wide, *wide)[0], *wide)[0]) - x_wide).max()
    print(f'  {size:3d} | {counts[0]:6d} {counts[1]:6d} {counts[2]:6d} | {bad(back):6d} {bad(back_slope):6d} {bad(inverse_gradient(y, *parameters)):6d} {bad(weightless(y, *parameters)):6d} | {np.percentile(trip, 99):.1e} {trip.max():.1e} | {exact:.1e}')
print(('PASS  ' if forward_bad == 0 else 'FAIL  ') + f'A the forward pass is finite in float32: {forward_bad} values or gradients not finite over 6 sizes x {N:,} points')

DIM, CTX, TREES, DRAWS = 15, 8, 64, 16
print(f'B  the model\'s flow ({DIM} coordinates, 6 layers), {DRAWS} x {TREES} draws of sd 2; the last layer of every conditioner is normal with the sd given (it is 0 at the start of a training)')
print('   sd | spline parameters from the conditioner: sd, largest | smallest slope of one coordinate in one layer | |e - inverse(forward(e))| largest: float64, float32 | not finite in float32: inverse value, log determinant')
for sd in (0.02, 0.05, 0.1, 0.2, 0.5, 1.0):
    row = []
    for dtype in (jnp.float64, jnp.float32):
        flow = CondFlow(DIM, CTX, layers=6, hidden=64, bins=8, bound=5.0, rngs=nnx.Rngs(3))
        graph, state = nnx.split(flow)
        r = np.random.default_rng(3)
        def changed(path, v):
            keys = tuple(getattr(p, 'key', getattr(p, 'name', None)) for p in path)
            v = np.asarray(v, np.float64)
            return jnp.asarray(v + r.normal(0, sd, v.shape) if 'l2' in keys else v, dtype)
        flow = nnx.merge(graph, jax.tree_util.tree_map_with_path(changed, state))
        c, e = jnp.asarray(r.normal(0, 1, (TREES, CTX)), dtype), jnp.asarray(r.normal(0, 2, (DRAWS, TREES, DIM)), dtype)
        z, _ = flow(e, c); back, log_det = flow(z, c, inverse=True)
        x, sizes, smallest = e, [], np.inf
        for layer in flow.layers:
            xa, xb = x[..., layer.ia], x[..., layer.ib]
            cond = jnp.concatenate([xa, jnp.broadcast_to(c, xa.shape[:-1] + c.shape[-1:])], -1)
            gelu = lambda v: jax.nn.gelu(v, approximate=False)
            p = layer.l2(gelu(layer.l1(gelu(layer.l0(cond))))).reshape(xb.shape + (3 * layer.bins - 1,))
            _, slope = rq_spline(xb, p[..., :8], p[..., 8:16], p[..., 16:] + D_ID, False, layer.bound)
            sizes.append(np.asarray(p)); smallest = min(smallest, float(jnp.exp(slope.min())))
            x = layer(x, c)[0]
        error = np.abs(np.asarray(back) - np.asarray(e)); error = error[np.isfinite(error)]
        row.append((np.concatenate([s.ravel() for s in sizes]), smallest, error.max(), bad(back), bad(log_det)))
    p = row[0][0]
    print(f'  {sd:4.2f} | {p.std():5.2f} {np.abs(p).max():6.1f} | {row[0][1]:.1e} | {row[0][2]:.1e} {row[1][2]:.1e} | {row[1][3]:6d} {row[1][4]:6d}')
print('FLOW CHECK:', 'PASS' if forward_bad == 0 else 'FAIL')
sys.exit(1 if forward_bad else 0)
