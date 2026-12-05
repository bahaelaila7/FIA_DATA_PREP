"""Training in JAX: the DReG step and the loop.

The step is one forward pass and two backward passes through one vjp:
    the bound   -mean_n log (1/K) sum_k w_k                  ->  the generative parameters
    DReG        -mean_n sum_k sg(w~_k)^2 log w_k(z(phi))     ->  the proposal's parameters   (Tucker et al. 2018, arXiv 1810.04152)
Optimizer: gradient clipping at norm 5, then Schedule-Free AdamW (Defazio et al. 2024); checkpoints and scores use its averaged weights.
The data, the calibrated constants and the model's initial values are made in PyTorch (tensors.py, calibration.py, model.py) and copied."""
import json, math, os, pickle, time
import numpy as np, torch
import jax, jax.numpy as jnp, optax
from flax import nnx
jax.config.update('jax_default_matmul_precision', 'highest')      # full float32 matmuls: no TF32 on GPUs, as PyTorch's default
from . import weights
from .model import is_proposal
from .. import calibration, records
from ..constants import PRACTICE_AREA_RATIO, PRACTICE_BATCH
from ..growth import DISTURBED_FORMS, CEILING_FORMS, TREE_PRIOR_FORMS, TREE_RATE_FORMS, EVENT_FLAG_FORMS, PRACTICE_FORMS
from ..model import make_model
from ..rules import frame_rules
from ..tensors import build_tensors, subset
from ..training import STATE_FORMAT, Stopped, keep_saved, practice_tensors, same_setup, saved_constants


def to_device(batch):
    """the tensors as jnp arrays (indices as int32). Inputs a setup does not use get their neutral values, so the model has one code path:
    no event flag, no repeated misses"""
    batch = dict(batch)
    if 'event_flag' not in batch: batch['event_flag'] = torch.zeros_like(batch['valid'])
    if 'miss_eligible' not in batch:
        batch['miss_eligible'] = torch.zeros_like(batch['valid'])
        batch['miss_rate'] = batch['repeat_miss_rate'] = torch.zeros_like(batch['age_prior_mean'])
    as_array = lambda a: a.astype(np.int32) if a.dtype.kind in 'iub' else a.astype(np.float32)
    return {name: jnp.asarray(as_array(tensor.numpy())) for name, tensor in batch.items()}


def record_tables(torch_model):
    """what the subplot level reads besides the batch: the record features; with the plot level (features, plot index, species); else None"""
    if not torch_model.subplot_level: return None
    table = records.CURRENT
    features = jnp.asarray(table.features.numpy())
    if not torch_model.encoder_subplot.plot_level: return features
    table.build_plot_level()
    return features, jnp.asarray(table.plot_index.numpy()), jnp.asarray(table.species.numpy().astype(np.int32))


def route(bound_gradient, dreg_gradient):
    """the proposal's parameters take the DReG gradient, the generative ones the bound's"""
    return jax.tree_util.tree_map_with_path(lambda path, bound, dreg: dreg if is_proposal(path) else bound, bound_gradient, dreg_gradient)


def make_optimizer(model, learning_rate, warmup, weight_decay=1e-5, clip=5.0):
    transform = optax.chain(optax.clip_by_global_norm(clip),
                            optax.contrib.schedule_free_adamw(learning_rate, warmup_steps=warmup, b1=0.9, b2=0.999, eps=1e-8, weight_decay=weight_decay))
    return nnx.Optimizer(model, transform, wrt=nnx.Param)


def predictive_score(model, practice, noise, tables=None, weights_gradient=True):
    """D93 am. 1: per practice lineage, the score of what its copy hid, on the draws given the copy's visible evidence with their normalised
    weights w: the Gaussian log score of each hidden record's log DIA (mean sum w log D; variance: the weighted variance of log D, plus the
    spread of all draws in proportion to sum w^2 (few effective draws understate it, am. 3), FIA's measurement variance and the learned
    discrepancy, which carries no gradient here), and the Bernoulli log score of each hidden existence under sum w P(exists).
    weights_gradient=False (D93 am. 8): the same score with no gradient through the draws' weights: it teaches the predictions at the
    draws, and the weights are the bound's alone."""
    log_weight, _, _, log_dia, log_exists = model.joint(practice, noise, tables, aux=True)
    w = jax.nn.softmax(log_weight, 0)[..., None]
    if not weights_gradient: w = jax.lax.stop_gradient(w)
    mean = (w * log_dia).sum(0)
    squared = (log_dia - mean[None]) ** 2
    variance = (w * squared).sum(0) + (w ** 2).sum(0) * squared.mean(0) + practice['hidden_dia_variance'] + jax.lax.stop_gradient(jnp.exp(2 * model.log_sd_dia[...]))
    size = -0.5 * ((practice['hidden_log_dia'] - mean) ** 2 / variance + jnp.log(variance) + math.log(2 * math.pi)) * practice['hidden_dia_mask']
    p_exists = jnp.clip((w * jnp.exp(log_exists)).sum(0), 1e-4, 1 - 1e-4)
    existence = (practice['hidden_existence'] * jnp.log(p_exists) + (1 - practice['hidden_existence']) * jnp.log1p(-p_exists)) * practice['hidden_existence_mask']
    return (size + existence).sum(-1)


draw_noise = jax.jit(jax.random.normal, static_argnums=1)       # (key, shape)


def filled(trees, size):
    """a batch brought to `size` trees, so every step of a run has one shape and is compiled once (D100): the missing places take copies
    of the batch's first tree -> (trees, share). share is each tree's weight in the batch mean: 1 in a full batch, size / (the real
    number) in a short one, 0 for a copy."""
    real = len(trees)
    share = np.zeros(size, np.float32); share[:real] = size / real
    return jnp.asarray(np.concatenate([trees, np.repeat(trees[:1], size - real)]), jnp.int32), jnp.asarray(share)


@nnx.jit
def train_step(model, optimizer, frame, trees, share, key, short, short_noise, tables=None, practice=None, practice_trees=None, practice_weight=0.0, practice_fixed_weights=None):
    """one step on the trees `trees` of the device-resident frame, each with its weight in the batch mean (see filled); updates model and
    optimizer in place -> (loss, log weights, the mean predictive score). The noise (K, trees, noise_dim) is drawn here from `key`; in a
    short batch (`short`) `short_noise` takes its place: the draw made for the real trees alone, as before D100, with the copies' places
    filled. (Handing the noise in at every step would change the compiled arithmetic and with it the last digits: D100 am. 1.)
    practice (D93): its score times practice_weight is added for the generative parameters. practice_fixed_weights (D93 am. 8): None, or
    () for the score with no gradient through the draws' weights (not an array: the choice is made when the step is compiled, as
    `practice is None` is)."""
    batch, K = jax.tree.map(lambda a: a[trees], frame), short_noise.shape[0]
    noise = jnp.where(short, short_noise, jax.random.normal(key, short_noise.shape))
    graph, parameters, rest = nnx.split(model, nnx.Param, ...)
    (log_weight, log_weight_dreg), vjp = jax.vjp(lambda p: nnx.merge(graph, p, rest).joint(batch, noise, tables)[:2], parameters)
    n, w = log_weight.shape[1], jax.nn.softmax(log_weight, 0)
    (bound_gradient,) = vjp((-w / n * share, jnp.zeros_like(log_weight_dreg)))
    (dreg_gradient,) = vjp((jnp.zeros_like(log_weight), -jax.lax.stop_gradient(w) ** 2 / n * share))
    score = jnp.zeros(())
    if practice is not None:
        copies = jax.tree.map(lambda a: a[practice_trees], practice)
        practice_noise = jax.random.normal(jax.random.fold_in(key, 1), (K, practice_trees.shape[0], model.noise_dim))
        through_weights = practice_fixed_weights is None
        score, score_gradient = jax.value_and_grad(lambda p: predictive_score(nnx.merge(graph, p, rest), copies, practice_noise, tables, weights_gradient=through_weights).mean())(parameters)
        bound_gradient = jax.tree_util.tree_map_with_path(lambda path, g, s: g if is_proposal(path) else g - practice_weight * s, bound_gradient, score_gradient)   # raise the score
    optimizer.update(model, route(bound_gradient, dreg_gradient))
    return -((jax.nn.logsumexp(log_weight, 0) - math.log(K)) * share).mean(), log_weight, score


def averaged_parameters(model, optimizer):
    """Schedule-Free's averaged weights x = (y - (1 - beta) z) / beta, as a State of nnx.Param (NNX wraps values, so they are unwrapped,
    combined and rewrapped)"""
    is_variable = lambda v: isinstance(v, nnx.Variable)
    raw = lambda tree: jax.tree.map(lambda v: v.value if is_variable(v) else v, tree, is_leaf=is_variable)
    parameters = nnx.state(model, nnx.Param)
    schedule_free = optimizer.opt_state[1]                 # chain(clip, schedule_free): the second transformation's state
    beta = raw(schedule_free.b1)
    averaged = jax.tree.map(lambda y, z: (y - (1.0 - beta) * z) / beta, raw(parameters), raw(schedule_free.z))
    return jax.tree.map(lambda p, x: p.replace(x), parameters, averaged, is_leaf=is_variable)


def save_state(path, epoch, setup, model, optimizer, key, rng, history):
    """the full training state as plain NumPy dicts, written to a temporary file and renamed"""
    plain = lambda state: jax.tree.map(np.asarray, nnx.to_pure_dict(state))
    blob = dict(format=STATE_FORMAT, epoch=epoch, fingerprint=setup, model=plain(nnx.state(model)), optimizer=plain(nnx.state(optimizer)),
                key=np.asarray(jax.random.key_data(key)), np_rng=rng.bit_generator.state, torch_rng=torch.get_rng_state(), hist=history)
    with open(f'{path}.tmp', 'wb') as f: pickle.dump(blob, f)
    os.replace(f'{path}.tmp', path)


def load_state(path, setup, model, optimizer, rng):
    """restore what save_state wrote -> (the next epoch, the key, the history)"""
    with open(path, 'rb') as f: blob = pickle.load(f)
    assert blob.get('format') == STATE_FORMAT, f'{path} was saved by the code of before D99: finish that run with the bundle it was started with (DECISIONS D99 am. 1)'
    assert same_setup(blob['fingerprint'], setup), f'{path} was saved by another setup: {blob["fingerprint"]} vs {setup}'
    for target, saved in ((model, blob['model']), (optimizer, blob['optimizer'])):
        state = nnx.state(target)
        nnx.replace_by_pure_dict(state, saved)
        nnx.update(target, state)
    rng.bit_generator.state = blob['np_rng']
    torch.set_rng_state(blob['torch_rng'])
    return blob['epoch'] + 1, jax.random.wrap_key_data(jnp.asarray(blob['key'])), blob['hist']


def train(rows, epochs=12, k=32, bs=512, max_trees=0, seed=0, threads=7, lr=1e-3, log=print, age=True, device='cpu', on_epoch=None, q='gauss', flow=None,
          d74=False, state_path=None, d76=False, sapling=False, d85=False, frame=None, stop=None, growth='flex', pred=False, d101=False, pred_fixed_weights=False):
    """Fit one model on the fit plots' rows -> (the PyTorch model with the averaged weights, the history). on_epoch(epoch, model, record) is
    called after every epoch with that model on `device`. state_path: the full training state is saved there after every completed epoch
    (and its on_epoch), and an existing file resumes after its epoch if the setup matches. stop(): asked after every epoch; when true the
    state is saved and Stopped is raised. d101: the proposal in the prior's coordinates and smooth variance limits (D101).
    pred_fixed_weights: the predictive term with no gradient through the draws' weights (D93 am. 8; needs pred)."""
    assert pred or not pred_fixed_weights, 'pred_fixed_weights is a form of the predictive term: pred=True'
    assert set(rows.split.unique()) <= {'train'}, 'validation and test plots never enter fitting'
    torch.manual_seed(seed); torch.set_num_threads(threads)
    rng = np.random.default_rng(seed)
    batch, vocabulary, _ = build_tensors(rows, frame=frame)
    n = batch['valid'].shape[0]
    # the constants fixed from the fit trees; a resumed run keeps the saved run's
    saved = saved_constants(state_path)
    calibrated = lambda name, key, measure: vocabulary.__setitem__(name, keep_saved(saved, key, measure(), log))
    if d74: assert 'htcd' in rows, 'D74 needs HTCD in the fitting rows'
    if d74 and age:
        assert 'anc_agedia' in rows, 'D74 age on needs anchors in the fitting rows'
        calibrated('age_coupling', 'coupling', lambda: calibration.calibrate_coupling(batch, log=log, sapling=sapling))
        calibration.apply_coupling(batch, vocabulary['age_coupling'])
        log(f'D74 coupling shifts {int((batch["age_prior_shift"] != 0).sum()):,} of {n:,} trees; anchors on {int((batch["has_anchor"].sum(1) > 0).sum()):,} trees')
    else: assert float(batch['has_anchor'].sum()) == 0, 'anchors in the fitting rows without D74 age on'
    if d76:
        calibrated('miss_eps', 'miss_eps', lambda: calibration.calibrate_miss(batch, log=log))
        calibration.apply_miss(batch, vocabulary['miss_eps'])
    if d85:
        assert d76, 'D85 builds on D76 (eps)'
        calibrated('miss_rho', 'miss_rho', lambda: calibration.calibrate_repeated_miss(batch, log=log))
        calibration.apply_repeated_miss(batch, vocabulary['miss_eps'], vocabulary['miss_rho'])
        if age:
            assert d74, 'the D85 lower tail is calibrated on the D74 anchors'
            calibrated('age_tail', 'age_tail', lambda: calibration.calibrate_tail(batch, log=log))
            calibration.apply_tail(batch, vocabulary['age_tail'])
    if max_trees and max_trees < n: batch, n = subset(batch, torch.tensor(rng.permutation(n)[:max_trees])), max_trees
    practice, practice_weight = None, 0.0
    if pred:                                  # D93: after the calibrations, so the copies carry the run's constants
        copies = practice_tensors(rows, vocabulary, log=log)
        practice, practice_weight = to_device(copies), PRACTICE_AREA_RATIO * copies['valid'].shape[0] / n
        log(f'D93 predictive term: weight {practice_weight:.4f} (= {PRACTICE_AREA_RATIO:.2f} x {copies["valid"].shape[0]:,} practice lineages / {n:,} trees), {PRACTICE_BATCH} practice lineages per step'
            + ('; no gradient through the draws\' weights (D93 am. 8)' if pred_fixed_weights else ''))
        assert growth not in EVENT_FLAG_FORMS or 'event_flag' in copies, 'the practice copies carry no event flag'
    rules = frame_rules(vocabulary)
    assert growth not in TREE_PRIOR_FORMS + TREE_RATE_FORMS + DISTURBED_FORMS or rules.event_features, f'the growth form {growth} needs the recorded event features (the frame rule hier or trig)'
    assert growth not in PRACTICE_FORMS or pred, f'the growth form {growth} is taught by the predictive term on practice copies: pred=True (D103 am. 3)'
    assert growth not in CEILING_FORMS or rules.reference_sizes, 'the forms with a ceiling need the species\' reference sizes (the frame rule ceil)'
    assert growth not in EVENT_FLAG_FORMS or rules.event_flag, 'the growth forms cre / cfe need the event flag (the frame rule evt)'
    # the model starts in PyTorch (its initial values) and is copied into Flax
    torch_model = make_model(vocabulary, age=age, q=q, flow=flow, height='t' if d74 else 'gauss', growth=growth, prior_frame=d101, soft_limits=d101)
    model, steps_per_epoch = weights.from_torch(torch_model), (n + bs - 1) // bs
    torch_model.to(device)
    optimizer = make_optimizer(model, lr, warmup=max(1, int(0.05 * epochs * steps_per_epoch)))       # optax: 0 warmup steps would hold the learning rate at 0
    frame_on_device, key, tables = to_device(batch), jax.random.key(seed), record_tables(torch_model)
    log(f'train trees {n:,}; slots {int(batch["valid"].sum()):,}; prior on {int(batch["has_age_prior"].sum()):,} trees; K {k} (DReG); age {age}; q {q}; '
        f'backend jax {jax.__version__} on {jax.devices()[0].platform}; scoring on {device}; optimizer schedule-free adamw (optax)')
    setup = dict(backend='jax', n=n, epochs=epochs, k=k, bs=bs, seed=seed, lr=lr, age=age, q=q, cfg=torch_model.config, d74=d74, coupling=vocabulary.get('age_coupling'),
                 miss_eps=vocabulary.get('miss_eps'), **{name: vocabulary[name] for name in ('miss_rho', 'age_tail', 'frame') if name in vocabulary},
                 **({'pred': dict(n=int(practice['valid'].shape[0]), lam=float(practice_weight), bs=PRACTICE_BATCH, **({'fixed_weights': True} if pred_fixed_weights else {}))} if pred else {}))
    history, first_epoch = [], 0
    if state_path and os.path.exists(state_path):
        first_epoch, key, history = load_state(state_path, setup, model, optimizer, rng)
        log(f'resumed after epoch {first_epoch} of {epochs} from {state_path}')
    trained = lambda: weights.to_torch(model, torch_model, averaged_parameters(model, optimizer))
    first_step, size = None, min(bs, n)                    # every step has `size` trees
    no_noise = jnp.zeros((k, size, model.noise_dim))
    for epoch in range(first_epoch, epochs):
        started, total, steps, score_total = time.time(), jnp.zeros(()), 0, jnp.zeros(())
        for trees in np.array_split(rng.permutation(n), range(bs, n, bs)):
            key, step_key = jax.random.split(key)
            extra = dict(practice=practice, practice_trees=jnp.asarray(rng.integers(0, practice['valid'].shape[0], PRACTICE_BATCH), jnp.int32), practice_weight=practice_weight, **({'practice_fixed_weights': ()} if pred_fixed_weights else {})) if pred else {}
            real = len(trees)
            if real < size:                                                                  # a short batch keeps the draw it had before D100: made for its real trees, the copies take the first tree's
                drawn = draw_noise(step_key, (k, real, model.noise_dim))
                short_noise = jnp.concatenate([drawn, jnp.repeat(drawn[:, :1], size - real, 1)], 1)
            loss, log_weight, score = train_step(model, optimizer, frame_on_device, *filled(trees, size), step_key, jnp.asarray(real < size), short_noise if real < size else no_noise, tables=tables, **extra)
            if first_step is None:                                                           # once per process: what compiling (or loading the compiled step) cost
                loss.block_until_ready(); first_step = time.time() - started
                log(f'first step {first_step:.1f}s (the step is compiled once per run, or loaded from {jax.config.jax_compilation_cache_dir})')
            total, score_total, steps = total + loss, score_total + score, steps + 1          # stays on the device: no sync per step
        record = dict(epoch=epoch, loss=float(total) / steps, **({'pred': float(score_total) / steps} if pred else {}),
                      ess_last_batch=float(jnp.median(1 / (jax.nn.softmax(log_weight[:, :real], 0) ** 2).sum(0))), sd_disc=float(jnp.exp(model.log_sd_dia.value)),
                      seconds=round(time.time() - started, 1), steps=steps)
        history.append(record)
        log(json.dumps(record) + f' {time.time() - started:.0f}s')
        if on_epoch: on_epoch(epoch + 1, trained(), record)
        if state_path: save_state(state_path, epoch, setup, model, optimizer, key, rng, history)       # after on_epoch: an interrupted one redoes its epoch
        if stop is not None and epoch + 1 < epochs and stop():
            assert state_path, 'stop needs state_path (nothing to resume from otherwise)'
            log(f'stopped on request after epoch {epoch + 1} of {epochs}; the same command resumes')
            raise Stopped(epoch + 1)
    return trained().to('cpu'), history
