"""D101 bar B3: the proposal in the prior's coordinates is a right density, the flow's box follows the prior, and the smooth limit is what
it says. PyTorch (the JAX model is held to it by the equivalence check), trees of 40 fit plots of DATA, perturbed weights.
  python -I tests/nimiwae_d101.py DATA REPO"""
import math, sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import jax.numpy as jnp
from nimiwae import records
from nimiwae.constants import TREE_KEY, LATENT_DIM
from nimiwae.jax import model as jax_model
from nimiwae.jax.equivalence import perturbed
from nimiwae.model import gaussian_log_density, hard_limit, make_model, soft_limit
from nimiwae.tensors import build_tensors
data, visit, bad = sys.argv[1], TREE_KEY + ['invyr'], 0


def check(label, ok, detail=''):
    global bad
    bad += not ok
    print(('PASS ' if ok else 'FAIL ') + label + (f': {detail}' if detail else ''), flush=True)


# ---- the smooth limit
for low, high in ((-6.0, 3.0), (-8.0, 4.0), (-8.0, 2.0)):
    x = torch.zeros(1, requires_grad=True)
    y = soft_limit(x, low, high); y.backward()
    wide = soft_limit(torch.tensor([-1e4, -50.0, low - 2, high + 2, 50.0, 1e4]), low, high)
    beyond = torch.tensor([low - 2, high + 2], requires_grad=True)
    soft_limit(beyond, low, high).sum().backward()
    stuck = torch.tensor([low - 2, high + 2], requires_grad=True)
    hard_limit(stuck, low, high).sum().backward()
    same = float(np.abs(np.asarray(jax_model.soft_limit(jnp.linspace(-30, 30, 121), low, high)) - soft_limit(torch.linspace(-30, 30, 121), low, high).numpy()).max())
    check(f'smooth limit ({low:g}, {high:g}): 0 at 0, slope 1 there, inside its range, a gradient where the hard limit has none, JAX = PyTorch',
          abs(float(y.detach())) < 1e-6 and abs(float(x.grad) - 1) < 1e-5 and bool((wide >= low).all() and (wide <= high).all()) and bool((beyond.grad > 0).all()) and bool((stuck.grad == 0).all()) and same < 1e-5,
          f'value at 0 {float(y.detach()):.1e}, slope {float(x.grad):.6f}, range of extreme inputs {float(wide.min()):.3f} to {float(wide.max()):.3f}, gradients 2 beyond the limits {beyond.grad.tolist()} '
          f'(hard: {stuck.grad.tolist()}), JAX - PyTorch {same:.1e}')

# ---- a batch
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
plots = pd.Series(sorted(rows.plot_key.unique())).sample(40, random_state=0)
sample = rows[rows.plot_key.isin(set(plots))].merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
records.set_record_table(sample)
frame = dict(d90=True, pool=True, nohand=True)
_, vocabulary, _ = build_tensors(sample, frame=frame)
batch = build_tensors(sample, vocabulary)[0]
n = batch['valid'].shape[0]
print(f'{n} trees of 40 plots')


def model_of(q, prior_frame, seed=0):
    torch.manual_seed(seed)
    return perturbed(make_model(vocabulary, age=True, q=q, height='t', growth='cft', prior_frame=prior_frame, soft_limits=prior_frame)).eval()


# ---- the density
with torch.no_grad():
    for q in ('gauss', 'flow'):
        model = model_of(q, True)
        mean, log_var = model.encode(batch)
        torch.manual_seed(1)
        z, log_q = model.sample_latent(mean, log_var, 64)
        again = model.log_q(z, mean, log_var)
        check(f'q {q}: log q of the draws as returned = log q recomputed from z', float((log_q - again).abs().max()) < 1e-4, f'largest difference {float((log_q - again).abs().max()):.1e}')
        centre, scale = model.frame
        if q == 'gauss':
            closed = gaussian_log_density(z, (centre + scale * mean)[None], (log_var + 2 * torch.log(scale))[None])
            check('q gauss: the closed form N(prior mean + prior sd x m, (prior sd x s)^2)', float((log_q - closed).abs().max()) < 1e-4, f'largest difference {float((log_q - closed).abs().max()):.1e}')
        # the density against the proposal of before with the same weights: q_new(z) = q_before(u) / prod(prior sd), u = (z - prior mean) / prior sd.
        # (D101 am. 1: the registered Monte-Carlo estimate of a constant that is 1 has no usable variance in 16 dimensions: the unchanged
        # proposal gives 0.80 with 41 % of the sum in the top 0.1 % of the draws. This identity is exact.)
        before = make_model(vocabulary, age=True, q=q, height='t', growth='cft', soft_limits=True).eval()
        before.load_state_dict(model.state_dict())
        mean_b, log_var_b = before.encode(batch)
        u = (z - centre) / scale
        identity = before.log_q(u, mean_b, log_var_b) - torch.log(scale).sum(-1)
        check(f'q {q}: the density = the proposal of before on the standardised latent, less the sum of the log prior sds', float((log_q - identity).abs().max()) < 1e-4 and bool(torch.equal(mean, mean_b)),
              f'largest difference {float((log_q - identity).abs().max()):.1e}')

    # ---- the box follows the prior
    dimension, move = 5, 500.0
    for prior_frame in (False, True):
        model = model_of('flow', prior_frame)
        box = float(model.flow.layers[0].B)
        def outside():
            mean, log_var = model.encode(batch)
            torch.manual_seed(3)
            base = mean + torch.exp(0.5 * log_var) * torch.randn(64, *mean.shape)
            z, _ = model.sample_latent(mean, log_var, 64)
            return float((base[..., dimension].abs() > box).float().mean()), float(z[..., dimension].mean())
        before = outside()
        model.prior_head[-1].bias[dimension] += move                       # the prior's mean runs away in one dimension ...
        if not prior_frame: model.encoder_head.bias[dimension] += move     # ... and, in the frame of before, the proposal's mean follows it (as measured: D98 am. 3)
        after = outside()
        if prior_frame:
            check('the prior\'s frame: the prior\'s mean moved by 500 in one dimension: the same share of draws outside the box, and z follows the prior',
                  abs(after[0] - before[0]) < 1e-6 and abs(after[1] - before[1] - move) < 1.0, f'outside {100 * before[0]:.1f} % -> {100 * after[0]:.1f} %, mean of z {before[1]:+.2f} -> {after[1]:+.2f}')
        else:
            check('the frame of before, the same move with the proposal following: every draw of that dimension leaves the box', after[0] > 0.999,
                  f'outside {100 * before[0]:.1f} % -> {100 * after[0]:.1f} %')
print('D101 CHECK:', 'the proposal in the prior\'s coordinates is right' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
