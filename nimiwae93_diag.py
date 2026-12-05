"""D93 am. 6: why the training with the predictive score comes apart. Every saved checkpoint of each run, one fixed sample of practice
copies from fitting plots and one from held-aside plots (the monitor plots: not trained on, and not the plots of the bars), K as in
training, fixed noise, PyTorch on the CPU; nothing is trained.

Per run and checkpoint:
  the score        a practice copy's predictive score (train.predictive_score, here in PyTorch), its size part and its existence part,
                   on the fit and on the held copies; the hidden sizes' mean absolute error, the parts of the predictive variance, the sd
                   of the standardised errors (1 is honest); the copies' effective draws
  the gradient     of the mean fit score to the generative parameters, split in two exact parts: through the draws' weights (the
                   predictions held fixed) and through the predictions (the weights held fixed). Taken as the trainer takes a step: for
                   every noise seed 64 practice copies drawn as the trainer draws them, and for the bound 512 fitting trees. Each
                   part's norm at one step and of the mean over the seeds, its cosine with the bound's gradient (under 0: it works
                   against the bound), how well it repeats (cosine between the means of two halves of the seeds), where it sits (the
                   parameters with the largest shares), and the pull: the term's weight x |score gradient| / |bound gradient|, at one
                   step, of the means, and of what repeats
  the slopes       what a unit step along each part does, to first order (exact: the gradient of the quantity times the unit direction):
                   to the fit score, to the held copies' score and to the held trees' bound
  a step           along each part, forward and backward (four lengths as shares of the generative parameters' norm), the same noise
                   at every point: for each of the three quantities the first-order change the gradient at that noise foretells, the
                   measured odd part (half of forward less backward: it equals the first where the step is inside the first-order
                   range) and the even part (the curvature: half of forward plus backward, less the start), and the effective draws
                   after the forward step
and from run.log the training's own mean score, loss and effective draws by epoch.

The control is a run trained without the term (d92_cft): what the term would pull on a model it never trained, with the weight of the
run named by --weight-from. What each outcome means is said in DECISIONS D93 am. 6 (H1 the weights, H2 the pull, H3 the latent's scale:
nimiwae98_turn.py, H4 the copies learned by heart).

  python -I nimiwae93_diag.py DATA OUT [--runs d92_cft d93_pred d93_pp_pred] [--epochs 12,24,36,48,60] [--plots 600] [--trees 2048] [--seeds 8]
                                       [--weight-from d93_pred] [--fold 0] [--threads 8] [--json FILE]
  python -I nimiwae93_diag.py --selftest"""
import json, math, os, re, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))      # python -I leaves the script's folder out
import numpy as np, pandas as pd, torch
from nimiwae.constants import PRACTICE_BATCH

K = 32                                   # the training's number of draws
TREE_BATCH = 512                         # the trees of one step of the trainer (--bs, never changed in these runs)
STEPS = (1e-6, 1e-5, 1e-4, 1e-3)         # step lengths, as shares of the norm of the generative parameters


def score_parts(model, copies, K, seed, through='both'):
    """the predictive score of every copy as the trainer takes it (nimiwae/jax/train.py::predictive_score; PyTorch form:
    nimiwae/jax/equivalence.py::_predictive_torch). through: 'both', 'weights' (the predictions carry no gradient) or 'predictions' (the
    weights carry none): the values are the same, the gradient is that part's -> dict of tensors"""
    torch.manual_seed(seed)
    out = model.joint(copies, K, dreg=True)
    w, log_dia, exists = torch.softmax(out['log_weight'], 0)[..., None], torch.log(out['dia'].clamp(min=1e-3)), out['exists']
    if through == 'weights': log_dia, exists = log_dia.detach(), exists.detach()
    if through == 'predictions': w = w.detach()
    mean = (w * log_dia).sum(0)
    squared = (log_dia - mean[None]) ** 2
    weighted, few = (w * squared).sum(0), (w ** 2).sum(0) * squared.mean(0)
    measurement, discrepancy = copies['hidden_dia_variance'], torch.exp(2 * model.log_sd_dia.detach())
    variance = weighted + few + measurement + discrepancy
    sized = copies['hidden_dia_mask']
    size = -0.5 * ((copies['hidden_log_dia'] - mean) ** 2 / variance + torch.log(variance) + math.log(2 * math.pi)) * sized
    p_exists = (w * exists).sum(0).clamp(1e-4, 1 - 1e-4)
    existence = (copies['hidden_existence'] * torch.log(p_exists) + (1 - copies['hidden_existence']) * torch.log1p(-p_exists)) * copies['hidden_existence_mask']
    return dict(score=(size + existence).sum(-1), size=size.sum(-1), existence=existence.sum(-1), error=(copies['hidden_log_dia'] - mean) * sized, variance=variance, weighted=weighted,
                few=few, measurement=measurement, discrepancy=discrepancy * torch.ones_like(variance), ess=1 / (w[..., 0] ** 2).sum(0), sized=sized)


def describe(parts):
    """the readings of one sample of copies"""
    sized = parts['sized'] > 0
    at = lambda name: float(parts[name][sized].mean()) if sized.any() else None
    standardised = (parts['error'][sized] / parts['variance'][sized].sqrt()) if sized.any() else torch.zeros(1)
    return dict(copies=int(parts['score'].shape[0]), hidden_sizes=int(sized.sum()), score=float(parts['score'].mean()), size_part=float(parts['size'].mean()), existence_part=float(parts['existence'].mean()),
                size_abs_error=float(parts['error'][sized].abs().mean()) if sized.any() else None, standardised_sd=float(standardised.std()) if sized.sum() > 1 else None,
                variance=at('variance'), variance_weighted=at('weighted'), variance_few_draws=at('few'), variance_measurement=at('measurement'), variance_discrepancy=at('discrepancy'),
                ess_median=float(parts['ess'].median()), ess_under_2=float((parts['ess'] < 2).float().mean()))


def generative(model):
    """the parameters the term's gradient goes to: all but the proposal's (as the trainer splits them)"""
    proposal = {id(p) for p in model.encoder_parameters()}
    return [(name, p) for name, p in model.named_parameters() if id(p) not in proposal]


def gradient(value, parameters):
    """d value / d parameters as one flat vector (a parameter the value does not reach: zeros)"""
    grads = torch.autograd.grad(value, [p for _, p in parameters], allow_unused=True)
    return torch.cat([(torch.zeros_like(p) if g is None else g).reshape(-1) for (_, p), g in zip(parameters, grads)]).double()


def cosine(a, b):
    return float((a @ b) / (a.norm() * b.norm()).clamp(min=1e-30))


def largest_shares(vector, parameters, top=4):
    """the parameters that hold most of a gradient's squared norm -> [(name, share)]"""
    shares, first, total = [], 0, float(vector @ vector) or 1.0
    for name, p in parameters:
        part = vector[first:first + p.numel()]; first += p.numel()
        shares.append((name, float(part @ part) / total))
    return [(name, round(share, 4)) for name, share in sorted(shares, key=lambda x: -x[1])[:top]]


def bound_of(model, batch, K, seed):
    """the bound a tree and the trees' effective draws, with fixed noise (the value carries its gradient)"""
    torch.manual_seed(seed)
    log_weight = model.joint(batch, K)['log_weight']
    return (torch.logsumexp(log_weight, 0) - math.log(K)).mean(), 1 / (torch.softmax(log_weight, 0) ** 2).sum(0)


def step_batches(n, size, seeds, replace):
    """the trees of each noise seed's step: fixed by the seed alone, so the same at every checkpoint and for every run with as many trees"""
    generators = [torch.Generator().manual_seed(10_000 + seed) for seed in range(seeds)]
    return [torch.randint(0, n, (size,), generator=g) if replace else torch.randperm(n, generator=g)[:size] for g in generators]


def moved(model, parameters, direction, length):
    """a context: the generative parameters moved by length along the flat direction, and put back"""
    class Moved:
        def __enter__(self):
            self.saved, first = [p.detach().clone() for _, p in parameters], 0
            with torch.no_grad():
                for _, p in parameters:
                    p.add_((length * direction[first:first + p.numel()]).reshape(p.shape).to(p.dtype)); first += p.numel()
        def __exit__(self, *exc):
            with torch.no_grad():
                for (_, p), old in zip(parameters, self.saved): p.copy_(old)
    return Moved()


def read_checkpoint(model, samples, weight, seeds):
    """every reading of one checkpoint. samples: fit_copies, held_copies, fit_trees, held_trees (tensors)"""
    parameters = generative(model)
    result = dict(sd_dia=float(torch.exp(model.log_sd_dia.detach())), weight=weight, copies={})
    with torch.no_grad():
        for name in ('fit', 'held'): result['copies'][name] = describe(score_parts(model, samples[f'{name}_copies'], K, 0))
    # the gradient's two parts at a step of the trainer (64 practice copies drawn with replacement, 512 fitting trees), one step a noise
    # seed; their mean over the seeds gives the directions; the two halves of the seeds tell how well each repeats
    pick = lambda batch, index: {name: tensor[index] for name, tensor in batch.items()}
    copy_steps = step_batches(samples['fit_copies']['valid'].shape[0], PRACTICE_BATCH, seeds, replace=True)
    tree_steps = step_batches(samples['fit_trees']['valid'].shape[0], TREE_BATCH, seeds, replace=False)
    part_names = ('weights', 'predictions')
    by_seed = {kind: [gradient(score_parts(model, pick(samples['fit_copies'], copy_steps[seed]), K, seed, kind)['score'].mean(), parameters) for seed in range(seeds)] for kind in part_names}
    by_seed['both'] = [a + b for a, b in zip(by_seed['weights'], by_seed['predictions'])]
    bound_gradients = [gradient(bound_of(model, pick(samples['fit_trees'], tree_steps[seed]), K, seed)[0], parameters) for seed in range(seeds)]
    # on the whole samples: the split checked (the two parts add up to the gradient), and the gradients the slopes and the steps are read against
    whole, whole_weights, whole_predictions = (gradient(score_parts(model, samples['fit_copies'], K, 0, kind)['score'].mean(), parameters) for kind in ('both', 'weights', 'predictions'))
    held_score = [gradient(score_parts(model, samples['held_copies'], K, seed, 'both')['score'].mean(), parameters) for seed in range(seeds)]
    held_bound = [gradient(bound_of(model, samples['held_trees'], K, seed)[0], parameters) for seed in range(seeds)]
    mean = lambda vectors: torch.stack(vectors).mean(0)
    kinds = ('both', 'weights', 'predictions')
    g = {kind: mean(by_seed[kind]) for kind in kinds}
    g_bound, g_held_score, g_held_bound = mean(bound_gradients), mean(held_score), mean(held_bound)
    half = max(1, seeds // 2)
    repeats = lambda vectors: cosine(mean(vectors[:half]), mean(vectors[half:])) if seeds > 1 else None
    unit = lambda v: v / v.norm().clamp(min=1e-30)
    # the norm of what repeats: the root of the inner product of the two halves' means (the noise of the draws does not add to it); None when under 0
    repeating = lambda vectors: (float(max(mean(vectors[:half]) @ mean(vectors[half:]), 0.0) ** 0.5) or None) if seeds > 1 else None
    one_step = {kind: float(torch.stack([v.norm() for v in vectors]).mean()) for kind, vectors in list(by_seed.items()) + [('bound', bound_gradients)]}
    result['gradient'] = dict(
        parts_add_up=float((whole - whole_weights - whole_predictions).norm() / whole.norm().clamp(min=1e-30)),
        norm={kind: float(g[kind].norm()) for kind in kinds} | {'bound': float(g_bound.norm())},
        norm_one_step=one_step,
        pull_one_step={kind: weight * one_step[kind] / max(one_step['bound'], 1e-30) for kind in kinds},
        cosine_with_bound={kind: cosine(g[kind], g_bound) for kind in kinds}, cosine_weights_predictions=cosine(g['weights'], g['predictions']),
        repeats={kind: repeats(by_seed[kind]) for kind in kinds} | {'bound': repeats(bound_gradients), 'held_score': repeats(held_score), 'held_bound': repeats(held_bound)},
        pull={kind: weight * float(g[kind].norm() / g_bound.norm().clamp(min=1e-30)) for kind in kinds},
        norm_repeating={kind: repeating(by_seed[kind]) for kind in kinds} | {'bound': repeating(bound_gradients)},
        pull_repeating={kind: (weight * repeating(by_seed[kind]) / repeating(bound_gradients) if repeating(by_seed[kind]) and repeating(bound_gradients) else None) for kind in kinds},
        largest={kind: largest_shares(g[kind], parameters) for kind in kinds} | {'bound': largest_shares(g_bound, parameters)},
        slopes={kind: dict(fit_score=float(g['both'] @ unit(direction)), held_score=float(g_held_score @ unit(direction)), held_bound=float(g_held_bound @ unit(direction)), fit_bound=float(g_bound @ unit(direction)))
                for kind, direction in list(g.items()) + [('bound', g_bound)]})
    # a step along each part, the same noise before and after
    scale = float(torch.cat([p.detach().reshape(-1) for _, p in parameters]).double().norm())

    def state():
        with torch.no_grad():
            fit, held = (score_parts(model, samples[f'{name}_copies'], K, 0) for name in ('fit', 'held'))
            bound, ess = bound_of(model, samples['held_trees'], K, 0)
            return dict(fit_score=float(fit['score'].mean()), held_score=float(held['score'].mean()), held_bound=float(bound), held_trees_ess=float(ess.median()), fit_copies_ess=float(fit['ess'].median()))
    start = state()
    at_this_noise = dict(fit_score=whole, held_score=held_score[0], held_bound=held_bound[0])      # the gradients on the steps' samples at the steps' noise (seed 0)
    result['step'] = dict(start=start, parameters_norm=scale, along={})
    for kind, direction in list(g.items()) + [('bound', g_bound)]:
        rows = {}
        for share in STEPS:
            with moved(model, parameters, unit(direction), share * scale): forward = state()
            with moved(model, parameters, unit(direction), -share * scale): backward = state()
            rows[str(share)] = {name: dict(first_order=float(gradient_here @ unit(direction)) * share * scale, odd=(forward[name] - backward[name]) / 2, even=(forward[name] + backward[name]) / 2 - start[name])
                                for name, gradient_here in at_this_noise.items()} | {'held_trees_ess_forward': forward['held_trees_ess'] - start['held_trees_ess'], 'fit_copies_ess_forward': forward['fit_copies_ess'] - start['fit_copies_ess']}
        result['step']['along'][kind] = rows
    return result


def log_series(folder):
    """run.log -> (the term's weight, or None; the epoch lines as dicts)"""
    text = open(f'{folder}/run.log', errors='replace').read()
    found = re.search(r'D93 predictive term: weight ([0-9.eE+-]+)', text)
    lines = [line for line in text.split('\n') if line.startswith('{"epoch"') and '"loss"' in line]
    return (float(found.group(1)) if found else None), [json.loads(line[:line.rindex('}') + 1].replace('NaN', 'null')) for line in lines]


def show(run, epoch, r):
    c, g, s = r['copies'], r['gradient'], r['step']
    f3 = lambda x: 'n/a' if x is None else f'{x:+.3f}'
    print(f'{run} e{epoch}: score a copy fit {c["fit"]["score"]:+.3f} (size {c["fit"]["size_part"]:+.3f}, existence {c["fit"]["existence_part"]:+.3f}; {c["fit"]["copies"]} copies), held {c["held"]["score"]:+.3f} '
          f'(size {c["held"]["size_part"]:+.3f}, existence {c["held"]["existence_part"]:+.3f}; {c["held"]["copies"]}); size error fit {f3(c["fit"]["size_abs_error"])} held {f3(c["held"]["size_abs_error"])}; '
          f'standardised sd {f3(c["held"]["standardised_sd"])}; effective draws fit {c["fit"]["ess_median"]:.1f} held {c["held"]["ess_median"]:.1f} (under 2: {c["held"]["ess_under_2"]:.2f})')
    print(f'{run} e{epoch}: gradient norms at one step: through the weights {g["norm_one_step"]["weights"]:.3g}, through the predictions {g["norm_one_step"]["predictions"]:.3g}, both {g["norm_one_step"]["both"]:.3g}, '
          f'the bound\'s {g["norm_one_step"]["bound"]:.3g} (pull {g["pull_one_step"]["both"]:.3g}); of the means: weights {g["norm"]["weights"]:.3g}, predictions {g["norm"]["predictions"]:.3g}, both {g["norm"]["both"]:.3g}, the bound\'s {g["norm"]["bound"]:.3g}; '
          f'cosine with the bound: weights {g["cosine_with_bound"]["weights"]:+.3f}, predictions {g["cosine_with_bound"]["predictions"]:+.3f}, both {g["cosine_with_bound"]["both"]:+.3f}; '
          f'repeats: weights {f3(g["repeats"]["weights"])}, predictions {f3(g["repeats"]["predictions"])}, bound {f3(g["repeats"]["bound"])}; pull {g["pull"]["both"]:.3g}, of what repeats {f3(g["pull_repeating"]["both"])} (weight {r["weight"]:.4f}); parts add up to {g["parts_add_up"]:.1e}')
    print(f'{run} e{epoch}: largest shares: weights {g["largest"]["weights"][:3]}; predictions {g["largest"]["predictions"][:3]}')
    for kind, slope in g['slopes'].items():
        print(f'{run} e{epoch}: slope along {kind:11s} fit score {slope["fit_score"]:+.4g}, held score {slope["held_score"]:+.4g}, held bound {slope["held_bound"]:+.4g}, fit bound {slope["fit_bound"]:+.4g}')
    for kind, rows in s['along'].items():
        for share, d in rows.items():
            print(f'{run} e{epoch}: a step along {kind:11s} {share:>6s}: ' + '; '.join(f'{name.replace("_", " ")} first order {d[name]["first_order"]:+.3g}, odd {d[name]["odd"]:+.3g}, even {d[name]["even"]:+.3g}'
                                                                                 for name in ('fit_score', 'held_score', 'held_bound')) + f'; effective draws {d["held_trees_ess_forward"]:+.2f}', flush=True)

def selftest():
    """the pure parts on a made-up model: the two parts of a gradient add up, a step is put back exactly, the shares sum to 1"""
    torch.manual_seed(0)
    class Toy(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.a, self.b, self.q = torch.nn.Linear(3, 4), torch.nn.Linear(4, 1), torch.nn.Linear(3, 2)
        def encoder_parameters(self): return list(self.q.parameters())
    toy, x = Toy(), torch.randn(16, 5, 3)
    def value(through):
        w, prediction = torch.softmax(toy.a(x).sum(-1), 0), toy.b(torch.tanh(toy.a(x)))[..., 0]
        if through == 'weights': prediction = prediction.detach()
        if through == 'predictions': w = w.detach()
        return (w * prediction).sum(0).mean()
    parameters = generative(toy)
    assert [name for name, _ in parameters] == ['a.weight', 'a.bias', 'b.weight', 'b.bias'], 'the proposal\'s parameters are not left out'
    both, weights, predictions = (gradient(value(kind), parameters) for kind in ('both', 'weights', 'predictions'))
    assert float((both - weights - predictions).norm() / both.norm()) < 1e-6, 'the two parts do not add up to the gradient'
    assert abs(sum(share for _, share in largest_shares(both, parameters, top=99)) - 1) < 1e-9 and abs(cosine(both, both) - 1) < 1e-12 and abs(cosine(both, -both) + 1) < 1e-12
    before, start = [p.detach().clone() for _, p in parameters], float(value('both').detach())
    with moved(toy, parameters, both / both.norm(), 0.01):
        assert float(value('both').detach()) > start, 'a step along the gradient does not raise the value'
        assert abs(float(torch.cat([(p.detach() - old).reshape(-1) for (_, p), old in zip(parameters, before)]).double().norm()) - 0.01) < 1e-6, 'the step has not the asked length'
    assert all(torch.equal(p.detach(), old) for (_, p), old in zip(parameters, before)), 'the parameters are not put back'
    weight, series = None, None
    import tempfile
    with tempfile.TemporaryDirectory() as folder:
        open(f'{folder}/run.log', 'w').write('[f0] D93 predictive term: weight 0.1585 (= 11.46 x 416 practice lineages / 30,063 trees), 64 practice lineages per step\n'
                                             '{"epoch": 0, "loss": 2.5, "pred": -2.9, "ess_last_batch": 1.1} 10s\n{"epoch": 1, "loss": NaN, "pred": NaN, "ess_last_batch": NaN} 10s\n')
        weight, series = log_series(folder)
    assert weight == 0.1585 and len(series) == 2 and series[0]['pred'] == -2.9 and series[1]['loss'] is None, 'run.log is not read'
    print('selftest: the gradient\'s two parts add up, a step is put back, the shares sum to 1, run.log is read: PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    from nimiwae import records, scoring
    from nimiwae.cli import _held
    from nimiwae.constants import TREE_KEY
    from nimiwae.jax import equivalence                                # its PyTorch form of the score is the check of this script's
    from nimiwae.tensors import build_tensors
    from nimiwae.training import practice_tensors
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, out = arguments[0], arguments[1]
    runs = ['d92_cft', 'd93_pred', 'd93_pp_pred']
    if '--runs' in arguments:
        rest = arguments[arguments.index('--runs') + 1:]
        runs = rest[:next((i for i, r in enumerate(rest) if r.startswith('--')), len(rest))]
    epochs, n_plots, n_trees, seeds, fold = [int(e) for e in option('--epochs', '12,24,36,48,60').split(',')], int(option('--plots', 600)), int(option('--trees', 2048)), int(option('--seeds', 8)), int(option('--fold', 0))
    torch.set_num_threads(int(option('--threads', 8)))
    folder = lambda run: f'{out}/{run}/f{fold}_age1'
    weight, _ = log_series(folder(option('--weight-from', 'd93_pred')))
    assert weight, f'no predictive term in the run.log of {option("--weight-from", "d93_pred")} (--weight-from RUN: a run trained with --pred 1)'
    rows, (_, monitor_plots, fit_plots) = _held(data, fold)
    records.set_record_table(rows)
    rng = np.random.default_rng(0)
    of_plots = lambda plots: rows[rows.plot_key.isin(set(rng.permutation(plots)[:n_plots]))]
    sample_rows = dict(fit=of_plots(fit_plots), held=of_plots(monitor_plots))
    print(f'plots: fit {sample_rows["fit"].plot_key.nunique():,}, held-aside {sample_rows["held"].plot_key.nunique():,}; the term\'s weight {weight} (from {option("--weight-from", "d93_pred")}); K {K}, {seeds} noise seeds', flush=True)
    results, series = {}, {}
    for run in runs:
        own_weight, series[run] = log_series(folder(run))
        every = [h for h in series[run] if (h['epoch'] + 1) % 6 == 0 or h is series[run][-1]]
        number = lambda x, form: 'nan' if x is None else format(x, form)
        print(f'{run} run.log, every 6 epochs and the last (own weight {own_weight}): loss ' + ' '.join(f'{h["epoch"] + 1}:{number(h["loss"], "+.2f")}' for h in every)
              + (' | score ' + ' '.join(number(h.get('pred'), '+.2f') for h in every) if any('pred' in h for h in every) else '') + ' | ESS ' + ' '.join(number(h.get('ess_last_batch'), '.1f') for h in every), flush=True)
        saved, results[run] = [epoch for epoch in epochs if os.path.exists(f'{folder(run)}/model_e{epoch}.pt')], []
        if not saved: print(f'{run}: none of the checkpoints {epochs} is saved'); continue
        samples = None
        for epoch in saved:
            model, _ = scoring.load_model(folder(run), f'model_e{epoch}.pt')
            if not all(bool(torch.isfinite(p).all()) for p in model.parameters()):
                print(f'{run} e{epoch}: the saved model is not finite (NaN): not read', flush=True); results[run].append(dict(epoch=epoch, finite=False)); continue
            if samples is None:                                       # one vocabulary per run: every checkpoint shares it
                trees_of = lambda sample, n: build_tensors(sample.merge(sample[TREE_KEY].drop_duplicates().sample(min(n, sample[TREE_KEY].drop_duplicates().shape[0]), random_state=0), on=TREE_KEY), model.vocabulary)[0]
                samples = dict(fit_copies=practice_tensors(sample_rows['fit'], model.vocabulary, log=lambda *x: None), held_copies=practice_tensors(sample_rows['held'], model.vocabulary, log=lambda *x: None),
                               fit_trees=trees_of(sample_rows['fit'], n_trees), held_trees=trees_of(sample_rows['held'], TREE_BATCH))      # the fitting trees: the pool the steps draw from; the held: one batch
                mine, theirs = score_parts(model, samples['fit_copies'], K, 0)['score'].detach().numpy(), equivalence._predictive_torch(model, samples['fit_copies'], K, 0)[0]
                assert np.allclose(mine, theirs, rtol=1e-5, atol=1e-5), 'this script\'s score is not the trainer\'s (nimiwae/jax/equivalence.py::_predictive_torch)'
                print(f'{run}: {samples["fit_copies"]["valid"].shape[0]} fit and {samples["held_copies"]["valid"].shape[0]} held practice copies, {samples["fit_trees"]["valid"].shape[0]} fit and {samples["held_trees"]["valid"].shape[0]} held trees; '
                      f'the score equals the trainer\'s on {len(mine)} copies', flush=True)
            result = dict(epoch=epoch, finite=True, **read_checkpoint(model, samples, weight, seeds))
            assert result['gradient']['parts_add_up'] < 1e-3, f'the two parts of the gradient do not add up ({result["gradient"]["parts_add_up"]:.2e})'
            results[run].append(result); show(run, epoch, result)
    if '--json' in arguments: json.dump(dict(runs=results, series=series, setup=dict(K=K, seeds=seeds, plots=n_plots, trees=n_trees, weight=weight, steps=STEPS, practice_batch=PRACTICE_BATCH, tree_batch=TREE_BATCH)), open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
