"""The Flax model against the PyTorch model it mirrors: one set of weights in both and the same noise; then the log weights, the DReG
log weights, the draws and both gradient sets (bound -> generative side, DReG -> proposal) must agree, and the weights must survive the
round trip. Also the predictive score (D93).

    python -I nimiwae_jax/equivalence.py DATA      a real batch from the frame, every configuration the cross-validation trains"""
import contextlib, copy, json, math, sys
import numpy as np, pandas as pd, torch
import jax, jax.numpy as jnp
from flax import nnx
from . import train, weights
from .. import calibration, records
from ..constants import TREE_KEY, LATENT_DIM, MAX_SLOTS, ABSENCE
from ..growth import FORMS, CEILING_FORMS, TREE_PRIOR_FORMS, TREE_RATE_FORMS, PRACTICE_FORMS
from ..model import make_model, model_from_config
from ..tensors import build_tensors
from ..training import practice_tensors

VISIT = TREE_KEY + ['invyr']
COUPLING = dict(delta={str(c): -0.17 for c in (1, 2, 3)} | {'4': -0.10, '5': -0.07}, w={str(c): 0.9 for c in (1, 2, 3)} | {'4': 1.0, '5': 1.0}, m={str(c): -2.0 for c in range(1, 6)})
CONSTANTS = dict(age_coupling=COUPLING, miss_eps=0.05, miss_rho=0.4, age_tail=dict(N=0.9, P=0.7))      # non-trivial values of every calibrated constant


def _relative(a, b):
    a, b = np.asarray(a, np.float64), np.asarray(b, np.float64)
    return float(np.max(np.abs(a - b)) / (np.max(np.abs(b)) + 1e-12))


def _noise(torch_model, n, K, seed):
    """the noise PyTorch's joint draws, in its order: the latent's, the disturbance latent's, the tree effects'"""
    torch.manual_seed(seed)
    noise = torch.randn(K, n, LATENT_DIM)
    if torch_model.disturbance is not None: noise = torch.cat([noise, torch.randn(K, n, MAX_SLOTS)], -1)
    if torch_model.n_effects: noise = torch.cat([noise, torch.randn(K, n, torch_model.n_effects)], -1)
    return jnp.asarray(noise.numpy())


def _split_parameters(torch_model):
    proposal = {id(p) for p in torch_model.encoder_parameters()}
    named = list(torch_model.named_parameters())
    return [(n, p) for n, p in named if id(p) not in proposal], [(n, p) for n, p in named if id(p) in proposal]


def check(torch_model, batch, K=4, seed=0, log=print, known_origin=False):
    """-> the largest relative differences; 'pass' when all are within float32 noise. known_origin (D109): the JAX step takes DReG's fixed
    density at the draw's known origin; PyTorch inverts the flow as before, so the two are independent ways to one gradient"""
    torch_model.eval()
    model = weights.from_torch(torch_model, known_origin=known_origin)
    noise = _noise(torch_model, batch['valid'].shape[0], K, seed)
    torch.manual_seed(seed)
    out = torch_model.joint(batch, K, dreg=True)                  # its first random draws are exactly `noise`
    on_device, tables = train.to_device(batch), train.record_tables(torch_model)
    graph, parameters, rest = nnx.split(model, nnx.Param, ...)
    joint = lambda p: nnx.merge(graph, p, rest).joint(on_device, noise, tables)
    log_weight, log_weight_dreg, z = jax.jit(joint)(parameters)
    result = dict(z=_relative(z, out['z'].detach()), lw=_relative(log_weight, out['log_weight'].detach()), lw_dreg=_relative(log_weight_dreg, out['log_weight_dreg'].detach()))
    # PyTorch's gradients, as a training step takes them
    generative, proposal = _split_parameters(torch_model)
    bound = -(torch.logsumexp(out['log_weight'], 0) - math.log(K)).mean()
    dreg = -(torch.softmax(out['log_weight'], 0).detach() ** 2 * out['log_weight_dreg']).sum(0).mean()
    gradients = dict(zip([n for n, _ in generative + proposal],
                         list(torch.autograd.grad(bound, [p for _, p in generative], retain_graph=True, allow_unused=True)) + list(torch.autograd.grad(dreg, [p for _, p in proposal], allow_unused=True))))
    # JAX's, through the training step's own routing
    (lw, lwd), vjp = jax.vjp(lambda p: joint(p)[:2], parameters)
    w = jax.nn.softmax(lw, 0)
    (bound_gradient,) = vjp((-w / lw.shape[1], jnp.zeros_like(lwd)))
    (dreg_gradient,) = vjp((jnp.zeros_like(lw), -w ** 2 / lw.shape[1]))
    ours = weights.torch_layout(nnx.merge(graph, train.route(bound_gradient, dreg_gradient), rest), torch_model)
    worst, worst_name, unused_zero = 0.0, None, True
    for name, gradient in gradients.items():
        if name not in ours: continue                             # log_sd_ht under the t height model
        if gradient is None: unused_zero &= float(np.abs(ours[name]).max()) == 0.0; continue
        difference = _relative(ours[name], gradient.numpy())
        if difference > worst: worst, worst_name = difference, name
    result.update(grad=worst, grad_worst=worst_name, unused_zero=unused_zero)
    copy = model_from_config(torch_model.vocabulary, torch_model.config)
    weights.to_torch(model, copy)
    result['roundtrip'] = max(_relative(copy.state_dict()[n].numpy(), p.detach().numpy()) for n, p in torch_model.named_parameters() if n in ours)
    result['pass'] = bool(max(result['z'], result['lw'], result['lw_dreg']) < 1e-4 and result['grad'] < 5e-3 and unused_zero and result['roundtrip'] == 0.0)
    log(json.dumps(result))
    return result


def perturbed(torch_model, seed=1):
    """zero-initialised parameters moved off zero so that the check exercises them: flow weights by 0.02 (a trained flow's last layers
    average |w| ~ 0.004; at 0.2 the splines are too steep to invert stably), others by 0.2; the gate of the disturbance latent and the tree
    effects set so that both sides of each are compared"""
    g = torch.Generator().manual_seed(seed)
    with torch.no_grad():
        for name, p in torch_model.named_parameters():
            if name.startswith('flow.'): p.add_(0.02 * torch.randn(p.shape, generator=g))
            elif p.abs().sum() == 0: p.add_(0.2 * torch.randn(p.shape, generator=g))
        if torch_model.disturbance is not None: torch_model.disturbance.posterior[-1].bias[0] = -0.3      # about 4 in 10 draws disturbed
        if torch_model.n_effects: torch_model.growth.effect_posterior.bias[:torch_model.n_effects] = torch.tensor([0.4, -0.6, 0.3][:torch_model.n_effects])
        if torch_model.growth_name in TREE_PRIOR_FORMS: torch_model.growth.response.weight.add_(0.3 * torch.randn(torch_model.growth.response.weight.shape, generator=g))
        if torch_model.growth_name in PRACTICE_FORMS:            # D103 am. 3: the correction before the first reading at a tenth of the noise: at 0.2 it throws the diameters so far
            torch_model.growth.back_step[-1].weight.mul_(0.1); torch_model.growth.back_step[-1].bias.mul_(0.1)      # that the practice score (about -1,000) is compared in float32's noise
    return torch_model


@contextlib.contextmanager
def _double_precision():
    """PyTorch in float64, for a reference without rounding of its own (D104 am. 3): the default type, the casts the model writes as
    .float(), every layer's inputs, and the noise as the float32 values JAX is given. Everything is put back on leaving"""
    randn, randn_like, to_float = torch.randn, torch.randn_like, torch.Tensor.float
    torch.set_default_dtype(torch.float64)
    torch.randn = lambda *size, **options: randn(*size, **{**options, 'dtype': torch.float32}).double()
    torch.randn_like = lambda like, **options: randn_like(like.to(torch.float32), **options).to(like.dtype)
    torch.Tensor.float = lambda tensor: tensor.double()
    hook = torch.nn.modules.module.register_module_forward_pre_hook(lambda module, inputs: tuple(x.double() if torch.is_tensor(x) and x.is_floating_point() else x for x in inputs))
    try: yield
    finally:
        hook.remove()
        torch.randn, torch.randn_like, torch.Tensor.float = randn, randn_like, to_float
        torch.set_default_dtype(torch.float32)


def _predictive_torch(torch_model, copies, K, seed, weights_gradient=True):
    """D93: the predictive score of practice copies from PyTorch's joint and its gradient to the generative parameters: (score, {name: gradient}).
    weights_gradient=False (D93 am. 8): with no gradient through the draws' weights"""
    torch.manual_seed(seed)
    out = torch_model.joint(copies, K, dreg=True)
    w = torch.softmax(out['log_weight'], 0)[..., None]
    if not weights_gradient: w = w.detach()
    log_dia = torch.log(out['dia'].clamp(min=1e-3))
    mean = (w * log_dia).sum(0)
    squared = (log_dia - mean[None]) ** 2
    variance = (w * squared).sum(0) + (w ** 2).sum(0) * squared.mean(0) + copies['hidden_dia_variance'] + torch.exp(2 * torch_model.log_sd_dia.detach())
    size = -0.5 * ((copies['hidden_log_dia'] - mean) ** 2 / variance + torch.log(variance) + math.log(2 * math.pi)) * copies['hidden_dia_mask']
    p_exists = (w * out['exists']).sum(0).clamp(1e-4, 1 - 1e-4)
    existence = (copies['hidden_existence'] * torch.log(p_exists) + (1 - copies['hidden_existence']) * torch.log1p(-p_exists)) * copies['hidden_existence_mask']
    score = (size + existence).sum(-1)
    generative, _ = _split_parameters(torch_model)
    gradient = torch.autograd.grad(score.mean(), [p for _, p in generative], allow_unused=True)
    return score.detach().numpy(), {name: None if g is None else g.double().numpy() for (name, _), g in zip(generative, gradient)}


def _gradient_difference(ours, theirs):
    """the largest difference of the gradients `ours` from the reference `theirs` (name -> array), and the parameter it is at. A gradient
    agrees when its relative difference is small, or its absolute difference is below the float32 floor of this sum (1e-5 of the largest
    gradient entry): parameters whose contributions cancel have gradients near 0 and no stable relative error"""
    largest = max(float(np.abs(g).max()) for g in theirs.values() if g is not None)
    worst, worst_name = 0.0, None
    for name, g in theirs.items():
        if g is None or ours.get(name) is None: continue
        difference = min(_relative(ours[name], g), float(np.abs(np.asarray(ours[name], np.float64) - g).max()) / (1e-5 * largest) * 5e-3)
        if difference > worst: worst, worst_name = difference, name
    return worst, worst_name


PREDICTIVE_DRAWS = 12       # D105 am. 2: the noise draws a predictive check is judged over when its first draw misses the bar


def _predictive_once(torch_model, copies, K, seed, weights_gradient=True):
    """one noise draw: JAX against PyTorch in float64 (same weights and noise), and PyTorch's own float32 gradient against that value.
    The model is not changed: every pass runs on a copy (a model keeps tensors of its last pass)"""
    torch_model = copy.deepcopy(torch_model).eval()
    model, n = weights.from_torch(torch_model), copies['valid'].shape[0]
    noise = _noise(torch_model, n, K, seed)
    reference = copy.deepcopy(torch_model).double()                  # before any pass of the model
    with _double_precision():
        score, theirs = _predictive_torch(reference, {name: t.double() if torch.is_tensor(t) and t.is_floating_point() else t for name, t in copies.items()}, K, seed, weights_gradient)
    _, single = _predictive_torch(torch_model, copies, K, seed, weights_gradient)
    on_device, tables = train.to_device(copies), train.record_tables(torch_model)
    graph, parameters, rest = nnx.split(model, nnx.Param, ...)
    ours_score = train.predictive_score(model, on_device, noise, tables)
    gradient = jax.grad(lambda p: train.predictive_score(nnx.merge(graph, p, rest), on_device, noise, tables, weights_gradient=weights_gradient).mean())(parameters)
    ours = weights.torch_layout(nnx.merge(graph, gradient, rest), torch_model)
    worst, worst_name = _gradient_difference(ours, theirs)
    return dict(score=_relative(ours_score, score), grad=worst, grad_worst=worst_name, grad_torch32=_gradient_difference(single, theirs)[0], mean_score=float(np.asarray(ours_score).mean()),
                hidden_sizes=int(copies['hidden_dia_mask'].sum()), hidden_existence=int(copies['hidden_existence_mask'].sum()))


def check_predictive(torch_model, copies, K=4, seed=0, log=print, weights_gradient=True):
    """D93: the predictive score of practice copies and its gradient to the generative parameters, JAX against PyTorch (from its joint).
    D104 am. 3: the reference is PyTorch in float64, same weights and noise. PyTorch's own float32 gradient is off that value by up to
    the bar under this measure (grad_torch32 reports it: the conditioning of the test point), so two float32 values could not be told
    apart from rounding.
    D105 am. 2: that rounding changes with the noise draw by orders (the draws' weights are compared at float32's resolution): on one
    test point PyTorch's float32 gradient is 0.00001 to 0.065 from its own float64 value over 8 draws, JAX's 0.00001 to 0.044, and
    about 3 draws in 8 miss the bar in either. So one draw cannot tell a difference of the code from rounding. The first draw decides
    when it meets the bars, as before. When it misses, PREDICTIVE_DRAWS draws are made: the score must meet its bar at every draw, and
    the gradient at a quarter of the draws or more (its lower quartile over the draws is under the bar). Rounding meets the bar at
    most draws (measured: lower quartile 0.0001 to 0.0003); a difference of the code misses it at every draw (0.15 and more at each of
    8 draws with weights 2 % apart)"""
    result = _predictive_once(torch_model, copies, K, seed, weights_gradient)
    result['pass'] = bool(result['score'] < 2e-4 and result['grad'] < 5e-3)
    if not result['pass']:
        draws = [result] + [_predictive_once(torch_model, copies, K, seed + i, weights_gradient) for i in range(1, PREDICTIVE_DRAWS)]
        quartile = sorted(d['grad'] for d in draws)[len(draws) // 4 - 1]                # the gradient meets the bar at a quarter of the draws or more
        result.update(draws=len(draws), score_draws=[d['score'] for d in draws], grad_draws=[d['grad'] for d in draws], grad_torch32_draws=[d['grad_torch32'] for d in draws],
                      score_largest=max(d['score'] for d in draws), grad_lower_quartile=quartile, draws_under_the_bar=sum(d['grad'] < 5e-3 for d in draws))
        result['pass'] = bool(result['score_largest'] < 2e-4 and quartile < 5e-3)
        result['judged_by'] = f'the lower quartile of the gradient difference over {len(draws)} noise draws, the score at every draw (the first draw misses the bar)'
    log(json.dumps(result))
    return result


def main(data, only=None):
    """every configuration on a real batch: trees of a few TRAIN plots with linked site trees, heights and anchors attached as a run does.
    only: the configurations whose label holds this text (a quick check of one form; the full run is the bundle's gate)"""
    rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
    site, heights = pd.read_parquet(f'{data}/site_refs.parquet'), pd.read_parquet(f'{data}/ht_refs.parquet')
    plots = site.merge(rows[VISIT + ['plot_key']].drop_duplicates(VISIT), on=VISIT).plot_key.drop_duplicates().sample(40, random_state=0)
    full = rows[rows.plot_key.isin(set(plots))].merge(heights, on=VISIT, how='left')
    sample = full.merge(site[VISIT + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=VISIT, how='left')
    sample = sample.merge(sample[TREE_KEY].drop_duplicates().sample(n=300, random_state=0), on=TREE_KEY)
    records.set_record_table(full)
    ok, failed = True, []

    def built(frame=None, constants=CONSTANTS):
        """the batch and the vocabulary under frame rules, with the calibrated constants applied through the vocabulary"""
        _, vocabulary, _ = build_tensors(sample, frame=frame)
        vocabulary.update(constants)
        return build_tensors(sample, vocabulary)[0], vocabulary

    def run(label, vocabulary, batch, **options):
        nonlocal ok
        if only and only not in label: return
        torch.manual_seed(0)
        print(label + ':', end=' ')
        options = dict(options); known_origin = options.pop('known_origin', False)        # D109: a form of the JAX step, not of the model
        passed = check(perturbed(make_model(vocabulary, **{'age': True, 'q': 'flow', 'height': 't', **options})), batch, known_origin=known_origin)['pass']
        ok &= passed
        if not passed: failed.append(label)
    batch, vocabulary = built(constants=dict(age_coupling=COUPLING, miss_eps=0.05))
    print(f'batch: {batch["valid"].shape[0]} trees, {int(batch["has_anchor"].sum())} anchors, {int((batch["age_prior_shift"] != 0).sum())} coupled, '
          f'{int((batch["height_method"] == 1).sum())} visual heights, {int((batch["miss_keep"] < 1).sum())} crew-miss slots')
    for age, q, height in ((True, 'gauss', 'gauss'), (True, 'flow', 'gauss'), (True, 'gauss', 't'), (True, 'flow', 't'), (False, 'gauss', 't'), (False, 'flow', 'gauss')):
        run(f'age {age}, q {q}, height {height}', vocabulary, batch, age=age, q=q, height=height)
    # branches this batch lacks: moved trees (no cause hazard) and the benchmark-only interval mode
    forced = {name: t.clone() for name, t in batch.items()}
    forced['moved'][:20] = 1
    unrecorded = ((forced['recorded'] == 0) & (forced['sampled'] > 0) & (forced['valid'] > 0)).nonzero()[:30]
    forced['absence'][unrecorded[:, 0], unrecorded[:, 1]] = ABSENCE['interval']
    forced['log_lower_limit'][unrecorded[:, 0], unrecorded[:, 1]] = 0.0
    for q in ('gauss', 'flow'): run(f'forced branches (20 moved, 30 interval slots), q {q}', vocabulary, forced, q=q)
    batch85, vocabulary85 = built()
    for q in ('gauss', 'flow'):
        run(f'D85 ({int(batch85["miss_eligible"].sum())} eligible slots, tail widths {sorted(set(batch85["age_lower_tail"].tolist()))}), q {q}', vocabulary85, batch85, q=q)
    if 'd90_cut' in rows.columns:                    # the frame rules and the growth forms, when the frame has their columns
        P = dict(d90=True, pool=True, nohand=True)
        for frame in (dict(d90=True, nbfate=True), P, dict(d90=True, nbfate=True, pool=True), dict(P, plotpool=True)):
            b, v = built(frame)
            run(f'frame {sorted(frame)} ({b["covariates"].shape[-1]} covariates)', v, b)
        b, v = built(dict(d90=True, nbfate=True, pool=True))
        for form in ('cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx'): run(f'growth {form} (pool + nbfate)', v, b, growth=form)
        b, v = built(dict(P, evt=True))
        for form in ('crp', 'cfp', 'cre', 'cfe'): run(f'growth {form} (event flag on {float(b["event_flag"].sum() / b["valid"].sum()):.2f} of slots)', v, b, growth=form)
        trigger_batch, trigger_vocabulary = built(dict(P, trig=True))
        for form in ('crd', 'cfd'): run(f'growth {form} (the disturbance latent)', trigger_vocabulary, trigger_batch, growth=form)
        b, v = built(dict(P, trig=True, ceil=True))
        for form in CEILING_FORMS: run(f'growth {form} (one ceiling per tree)', v, b, growth=form)
        b, v = built(dict(P, hier=True))
        for form in TREE_PRIOR_FORMS: run(f'growth {form} (a prior over trees)', v, b, growth=form)
        for form in TREE_RATE_FORMS: run(f'growth {form} (a tree\'s rate through the measurements)', v, b, growth=form)
        D101 = dict(prior_frame=True, soft_limits=True)                 # the proposal in the prior's coordinates, smooth variance limits
        for form in TREE_PRIOR_FORMS: run(f'D101, growth {form}', v, b, growth=form, **D101)
        b, v = built(P)
        for q in ('gauss', 'flow'): run(f'D101, growth cft, q {q}', v, b, growth='cft', q=q, **D101)
        run('D101, growth cfd (the disturbance latent)', trigger_vocabulary, trigger_batch, growth='cfd', **D101)
        # D109: the latent's prior fixed at N(0, 1); DReG's fixed density at the draw's known origin (JAX) against the inverted flow (PyTorch)
        for label, options in (('the fixed prior', dict(fixed_prior=True)), ('the known origin', dict(known_origin=True)), ('both', dict(fixed_prior=True, known_origin=True))):
            run(f'D109, growth cft, q flow: {label}', v, b, growth='cft', **options)
        run('D109, growth cft, q gauss: the fixed prior', v, b, growth='cft', q='gauss', fixed_prior=True)
        run('D109, growth cft with D101: the known origin', v, b, growth='cft', known_origin=True, **D101)
        run('D109, growth cfd (the disturbance latent): both', trigger_vocabulary, trigger_batch, growth='cfd', fixed_prior=True, known_origin=True)
        if 'ev_d_yr' in rows.columns:
            b, v = built(dict(P, evyr=True))
            for form in ('crx', 'cfcx', 'cftx'): run(f'growth {form} + event years ({b["covariates"].shape[-1]} covariates)', v, b, growth=form)
        if 'dc_tm_anom' in rows.columns:                 # D104: the climate at the plot, in the covariates and in the statics
            b, v = built(dict(P, disc=True))
            for form, q in (('flex', 'gauss'), ('cft', 'flow')): run(f'growth {form}, q {q} + the climate at the plot ({b["covariates"].shape[-1]} covariates, {b["disc_normals"].shape[-1]} normals)', v, b, growth=form, q=q)
            b, v = built(dict(P, disc=True, hier=True))
            run('growth trh + the climate at the plot', v, b, growth='trh')
        stand = 'st_age' in rows.columns                 # D105: what the stand shows; with the plot level too (the setup of the run d105_all)
        if stand:
            for label, rule in (('what the stand shows', dict(P, stand=True)), ('what the stand shows and the plot level', dict(P, stand=True, plotpool=True))):
                b, v = built(rule)
                run(f'growth cft, q flow + {label} ({b["covariates"].shape[-1]} covariates)', v, b, growth='cft', q='flow')
        for label, (b, v), form, options in (('with the disturbance latent (cfd)', (trigger_batch, trigger_vocabulary), 'cfd', {}), ('with the plot level', built(dict(P, plotpool=True)), 'flex', {}),
                                             ('with D101 (cft)', built(P), 'cft', D101), ('with no gradient through the draws\' weights (cft)', built(P), 'cft', dict(weights_gradient=False)), ('with the fixed prior of D109 (cft)', built(P), 'cft', dict(fixed_prior=True)), ('with growth trm', built(dict(P, hier=True)), 'trm', {}), ('with growth tra', built(dict(P, hier=True)), 'tra', {}), ('with growth trb', built(dict(P, hier=True)), 'trb', {}), ('with growth trh', built(dict(P, hier=True)), 'trh', {})) + ((('with what the stand shows and the plot level (cft)', built(dict(P, stand=True, plotpool=True)), 'cft', {}),) if stand else ()):
            if only and only not in label: continue
            options = dict(options); through_weights = options.pop('weights_gradient', True)      # D93 am. 8: a form of the score, not of the model
            copies = practice_tensors(full, v, log=lambda *x: None)
            torch.manual_seed(0)
            print(f'predictive score {label}, {copies["valid"].shape[0]} practice copies:', end=' ')
            model = perturbed(make_model(v, age=True, q='flow', height='t', growth=form, **options))
            if form == 'trb':             # D104 am. 3: for this score the tree effects' posterior weights at a tenth of the noise, as trh's correction (D103 am. 3): at the full
                with torch.no_grad(): model.growth.effect_posterior.weight.mul_(0.1)     # noise the inverted step puts 15 % of the hidden sizes at the 1 in floor, and the
            passed = check_predictive(model, copies, weights_gradient=through_weights)['pass']                             # score (about -1,585 a copy) is compared in float32's noise
            ok &= passed
            if not passed: failed.append('predictive score ' + label)
    print('equivalence', 'PASS' if ok else 'FAIL: ' + '; '.join(failed))               # the bundle's gate shows this line only: it names what failed
    return ok


if __name__ == '__main__':
    sys.exit(0 if main(sys.argv[1], sys.argv[sys.argv.index('--only') + 1] if '--only' in sys.argv else None) else 1)
