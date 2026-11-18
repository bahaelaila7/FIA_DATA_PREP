"""D98 am. 3: why the bound of `hir` / `hic` turns after epoch 24 to 30. One fixed sample of trees (the first PLOTS plots of the run's own
held-aside and fit curve samples), every saved checkpoint of each run, PyTorch on the CPU; nothing is trained.

Per run and checkpoint, on the held-aside and on the fit sample:
  bound K 32 / K BIG     the bound as the run takes it, and with many more draws. More draws close the gap the proposal leaves: a bound that
                         falls at K 32 and holds at K BIG is the proposal falling behind; one that falls at both is the model itself.
  ESS                    the median effective number of draws (K 32), and its share of K at K BIG
  the three parts        log weight = data (records given the latents) + z (log p(z) - log q(z)) + tree effects (log p(u) - log q(u)):
                         each part's mean over the draws, and its mean under the importance weights (K BIG): which part pays
  the measurement sd     exp(log_sd_dia), in log diameter
  the prior (hir, hic)   the spreads of the tree effects as shares of their caps and the share of trees at the cap; the fade
  q(tree effects)        the mean sd q gives each effect, against the sd the weighted draws have (K BIG): q too wide or too narrow
  inside the data part   the diameter measurements against the rest; the share of draws the records all but rule out (data below -100) and
                         why: the tree absent, or not yet at breast height, at a slot with a record
  q(z) against the draws the weights keep: per dimension of z (the age latent apart) and for the log diameter at the first slot, the
                         weighted sd over the drawn sd (below 1: q is wider than what the records allow) and the shift of the mean
  the scale of z         per dimension: the prior's mean and sd, the proposal's, the share at the hard limits of the log variances, the
                         share of draws outside the flow's box, and which dimensions carry the first diameter (--only-scale: this alone)
  the ridge              under the weights, the correlation of the rate effect with the log diameter at the first slot (q draws them
                         independently): a strong one is a posterior the proposal cannot follow
and from run.log: the loss, the effective number of draws and the measurement sd by epoch. --clean RUN ...: D101's bar G1 for those runs
(is the run a clean reading?), written with the readings: the JSON is {runs: ..., clean: ...}.

  python -I nimiwae98_turn.py DATA OUT [--runs d92_cft d98_hir d98_hic] [--epochs 12,24,36,48,60] [--plots 40] [--big 512] [--fold 0] [--samples held-aside,fit] [--only-scale] [--clean RUN ...] [--json FILE]
  python -I nimiwae98_turn.py --selftest"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))      # python -I leaves the script's folder out
import numpy as np, pandas as pd, torch
from nimiwae import records, scoring
from nimiwae.cli import _held
from nimiwae.constants import TREE_RATE_SPREAD, RESPONSE_SPREAD, HEIGHT_SPREAD, LEVEL_SPREAD
from nimiwae.model import dia_log_sd, gaussian_log_density, normal_log_density
from nimiwae.tensors import build_tensors, subset

LOG_SQRT_2PI = 0.5 * np.log(2 * np.pi)
EFFECTS = ('rate', 'response strength', 'height offset')
effect_names = lambda r: EFFECTS if len(r['q_sd']) == 3 else ('level', 'height offset')      # hir / hic; trm (D103)


def weighted_correlation(a, b, w):
    """per column: the correlation of a and b [draws, trees] under the weights w (each column sums to 1)"""
    mean = lambda x: (w * x).sum(0)
    da, db = a - mean(a), b - mean(b)
    return mean(da * db) / torch.sqrt(mean(da ** 2) * mean(db ** 2)).clamp(min=1e-12)


def parts(model, batch, K, size):
    """K draws per tree, in pieces of `size` trees -> dict of [trees] tensors (and [trees, effects] for the tree effects)"""
    out = {}
    def keep(name, value): out.setdefault(name, []).append(value)
    for first in range(0, batch['valid'].shape[0], size):
        piece = subset(batch, slice(first, first + size))
        with torch.no_grad():
            joint = model.joint(piece, K)
            log_weight, z = joint['log_weight'], joint['z']
            q_mean, q_log_var = model.encode(piece)
            z_part = gaussian_log_density(z, *model.prior(piece)) - model.log_q(z, q_mean, q_log_var)
            effect_part = torch.zeros_like(log_weight)
            w = torch.softmax(log_weight, 0)
            if model.n_effects:
                u, (mean_u, log_var_u) = joint['effects'], model.effect_posterior()
                effect_part = (-0.5 * u ** 2 - LOG_SQRT_2PI).sum(-1) - gaussian_log_density(u, mean_u[None], log_var_u[None])
                weighted_mean = (w[..., None] * u).sum(0)
                keep('q_sd', torch.exp(0.5 * log_var_u)); keep('q_mean', mean_u)
                keep('weighted_sd', torch.sqrt((w[..., None] * (u - weighted_mean) ** 2).sum(0)))
                keep('ridge', weighted_correlation(u[..., 0], torch.log(joint['dia'][..., 0].clamp(min=1e-3)), w))
            data_part = log_weight - z_part - effect_part
            # inside the data part: the diameter measurements; and the draws the records all but rule out
            log_dia = torch.log(joint['dia'].clamp(min=1e-3))
            if 'dia_scale' in joint: dia_readings = model.growth.reading_log_density(piece['log_dia'][None], joint['dia'], joint['dia_scale'])      # D103: the form's own error
            else:
                dia_sd = 0.5 * torch.log(torch.exp(2 * dia_log_sd(piece['log_dia'])) + torch.exp(2 * model.log_sd_dia))
                dia_readings = normal_log_density(piece['log_dia'][None], log_dia, dia_sd[None])
            dia_part = (dia_readings * piece['has_dia'][None]).sum(-1)
            recorded = piece['recorded'][None] > 0
            lost = data_part < -100
            keep('lost', lost.float().mean(0))
            keep('lost_absent', (lost & ((joint['exists'] < 0.5) & recorded).any(-1)).float().mean(0))        # of them: the tree does not exist at a slot with a record
            keep('lost_unborn', (lost & (~joint['born'] & recorded).any(-1)).float().mean(0))               # ... because it is not yet at breast height there
            for name, part in (('dia', dia_part), ('rest', data_part - dia_part)): keep(name, part.mean(0)); keep(name + '_weighted', (w * part).sum(0))
            # the proposal against the weighted draws: the latent's dimensions and the diameter at the first slot
            spread = lambda x: (x.std(0), torch.sqrt((w[..., None] * (x - (w[..., None] * x).sum(0)) ** 2).sum(0)), ((w[..., None] * x).sum(0) - x.mean(0)) / x.std(0).clamp(min=1e-9))
            for name, x in (('z', z), ('start', log_dia[..., :1])):
                drawn, weighted, shift = spread(x)
                keep(name + '_drawn_sd', drawn); keep(name + '_weighted_sd', weighted); keep(name + '_shift', shift.abs())
            keep('bound', torch.logsumexp(log_weight, 0) - np.log(K)); keep('ess', 1 / (w ** 2).sum(0))
            for name, part in (('data', data_part), ('z', z_part), ('effects', effect_part)):
                keep(name, part.mean(0)); keep(name + '_weighted', (w * part).sum(0))
    return {name: torch.cat(values) for name, values in out.items()}


def prior_scales(model, batch):
    """the caps-bounded spreads of the population -> dict of [trees] tensors (hir / hic; trm: the level's and the height offset's)"""
    with torch.no_grad(): p = model.growth.population(model.prior_statics(batch), batch)
    if 'effect_spread' not in p: return dict(rate_spread=p['spread'] / LEVEL_SPREAD, height_spread=p['height_spread'] / HEIGHT_SPREAD)
    return dict(rate_spread=p['effect_spread'] / TREE_RATE_SPREAD, response_spread=p['response_spread'] / RESPONSE_SPREAD, height_spread=p['height_spread'] / HEIGHT_SPREAD, fade=p['fade'])


def latent_scale(model, batch, draws=256, trees=400):
    """the scale of z per dimension -> dict of lists [LATENT_DIM]: the prior's sd and |mean| (medians over trees), the proposal's base sd and
    |mean|, the share of entries at the hard limits of the two log variances (where no gradient passes), the share of base draws outside the
    flow's box (there the flow is the identity), and how much of the drawn spread of the log diameter at the first slot each dimension
    carries (the squared correlation over the draws, median over trees)"""
    with torch.no_grad():
        q_mean, q_log_var = model.encode(batch); p_mean, p_log_var = model.prior(batch)
        box = float(model.flow.layers[0].B) if model.q_family == 'flow' else float('inf')
        base = q_mean[None] + torch.exp(0.5 * q_log_var)[None] * torch.randn(64, *q_mean.shape)
        outside = (base.abs() > box).float().mean((0, 1)); outside[:model.n_gaussian if model.q_family == 'flow' else 0] = 0.0
        piece = subset(batch, slice(0, trees))
        joint = model.joint(piece, draws)
        z, start = joint['z'], torch.log(joint['dia'][..., 0].clamp(min=1e-3))
        dz, ds = z - z.mean(0), (start - start.mean(0))[..., None]
        carried = ((dz * ds).mean(0) ** 2 / ((dz ** 2).mean(0) * (ds ** 2).mean(0)).clamp(min=1e-18)).median(0).values
    median = lambda x: x.median(0).values.tolist()
    return dict(prior_sd=median(torch.exp(0.5 * p_log_var)), prior_mean=median(p_mean.abs()), q_sd=median(torch.exp(0.5 * q_log_var)), q_mean=median(q_mean.abs()),
                prior_at_limit=(p_log_var >= 2.999).float().mean(0).tolist(), q_at_limit=(q_log_var >= 3.999).float().mean(0).tolist(), outside_box=outside.tolist(),
                start_carried=carried.tolist(), box=box)


def show_scale(run, epoch, scale):
    order = sorted(range(len(scale['prior_mean'])), key=lambda d: -scale['prior_mean'][d])[:4]
    print(f'{run:8s} e{epoch:<3d} z, the four dimensions with the largest prior means (box +-{scale["box"]:g}): ' + '; '.join(
        f'dim {d}: |prior mean| {scale["prior_mean"][d]:.1f}, |q mean| {scale["q_mean"][d]:.1f}, prior sd {scale["prior_sd"][d]:.2f} (at its limit {100 * scale["prior_at_limit"][d]:.0f} %), q sd {scale["q_sd"][d]:.2f} '
        f'(at its limit {100 * scale["q_at_limit"][d]:.0f} %), outside the box {100 * scale["outside_box"][d]:.0f} %, carries {100 * scale["start_carried"][d]:.0f} % of the first diameter\'s drawn spread' for d in order)
        + f' | all dimensions: outside the box {100 * float(np.mean(scale["outside_box"][1:])):.0f} %', flush=True)


def read_checkpoint(folder, epoch, samples, big, size, only_scale=False):
    model, _ = scoring.load_model(folder, f'model_e{epoch}.pt')
    result = dict(epoch=epoch, sd_dia=float(torch.exp(model.log_sd_dia.detach())), samples={})
    torch.manual_seed(0)
    result['scale'] = latent_scale(model, next(iter(samples.values())))
    if only_scale: return result
    for name, batch in samples.items():
        torch.manual_seed(0)
        small, large = parts(model, batch, 32, 256), parts(model, batch, big, max(8, size * 32 // big))
        r = dict(trees=int(batch['valid'].shape[0]), bound_32=float(small['bound'].mean()), bound_big=float(large['bound'].mean()),
                 ess_32=float(small['ess'].median()), ess_big_share=float(large['ess'].median()) / big)
        for part in ('data', 'z', 'effects', 'dia', 'rest'): r[part], r[part + '_weighted'] = float(small[part].mean()), float(large[part + '_weighted'].mean())
        enough = large['ess'] >= 8
        r.update(lost=float(small['lost'].mean()), lost_absent=float(small['lost_absent'].mean()), lost_unborn=float(small['lost_unborn'].mean()),
                 start_drawn_sd=float(large['start_drawn_sd'].median()), start_weighted_sd=float(large['start_weighted_sd'][enough].median()) if enough.any() else None,
                 z_narrowing=(large['z_weighted_sd'][enough] / large['z_drawn_sd'][enough].clamp(min=1e-9)).median(0).values.tolist() if enough.any() else None,
                 z_shift=large['z_shift'][enough].median(0).values.tolist() if enough.any() else None, z_drawn_sd=large['z_drawn_sd'].median(0).values.tolist())
        if model.n_effects:
            informed = large['ess'] >= 8                                    # the weighted moments need a few effective draws
            r.update(q_sd=large['q_sd'].mean(0).tolist(), informed_share=float(informed.float().mean()), sd_of_q_means=large['q_mean'].std(0).tolist())
            if informed.any():
                r.update(weighted_sd=large['weighted_sd'][informed].mean(0).tolist(), q_sd_informed=large['q_sd'][informed].mean(0).tolist(),
                         ridge_median=float(large['ridge'][informed].median()), ridge_strong=float((large['ridge'][informed].abs() > 0.5).float().mean()))
            scales = prior_scales(model, batch)
            r['prior'] = {key: dict(mean=float(v.mean()), at_cap=float((v > 0.99).float().mean())) if key != 'fade' else dict(median=float(v.median())) for key, v in scales.items()}
        result['samples'][name] = r
    return result


def curve_samples(data, fold, n_plots, vocabulary_of, seed=0, curve_plots=500):
    """the first n_plots plots of the run's held-aside and fit curve samples (cli.run draws them with this generator, in this order) -> rows"""
    rows, (_, monitor_plots, fit_plots) = _held(data, fold)
    records.set_record_table(rows)
    rng = np.random.default_rng(seed)
    monitor, fit = rng.permutation(monitor_plots)[:curve_plots][:n_plots], rng.permutation(fit_plots)[:curve_plots][:n_plots]
    return {'held-aside': rows[rows.plot_key.isin(set(monitor))], 'fit': rows[rows.plot_key.isin(set(fit))]}


def log_series(folder):
    """the epoch lines of run.log -> list of dicts"""
    lines = [line for line in open(f'{folder}/run.log', errors='replace') if line.startswith('{"epoch"') and '"loss"' in line]
    return [json.loads(line[:line.rindex('}') + 1]) for line in lines]


def show(run, result):
    for name, r in result['samples'].items():
        line = (f'{run:8s} e{result["epoch"]:<3d} {name:10s} {r["trees"]:5d} trees | bound K32 {r["bound_32"]:+7.3f}  K big {r["bound_big"]:+7.3f}  gap {r["bound_big"] - r["bound_32"]:5.2f} | '
                f'ESS {r["ess_32"]:4.1f} of 32, {100 * r["ess_big_share"]:4.1f} % at K big | data {r["data"]:+8.2f} ({r["data_weighted"]:+8.2f} weighted)  z {r["z"]:+7.2f} ({r["z_weighted"]:+7.2f})  '
                f'effects {r["effects"]:+6.2f} ({r["effects_weighted"]:+6.2f}) | sd_dia {result["sd_dia"]:.4f}')
        print(line, flush=True)
        narrowing, shift = r['z_narrowing'] or [float('nan')] * 2, r['z_shift'] or [float('nan')] * 2
        print(f'{"":24s} in the data part: diameters {r["dia"]:+8.2f} ({r["dia_weighted"]:+6.2f} weighted), the rest {r["rest"]:+8.2f} ({r["rest_weighted"]:+6.2f}) | draws the records all but rule out (data below -100): '
              f'{100 * r["lost"]:.1f} %, with the tree absent at a recorded slot {100 * r["lost_absent"]:.1f} %, not yet at breast height there {100 * r["lost_unborn"]:.1f} % | log diameter at the first slot: sd drawn '
              f'{r["start_drawn_sd"]:.3f}, weighted {r["start_weighted_sd"] if r["start_weighted_sd"] is None else round(r["start_weighted_sd"], 3)} | z: weighted sd / drawn sd, age latent {narrowing[0]:.2f}, the others '
              f'{np.mean(narrowing[1:]):.2f} (smallest {np.min(narrowing[1:]):.2f}); shift in drawn sds, age latent {shift[0]:.2f}, the others {np.mean(shift[1:]):.2f} (largest {np.max(shift[1:]):.2f}); '
              f'drawn sd, age latent {r["z_drawn_sd"][0]:.2f}, the others {np.mean(r["z_drawn_sd"][1:]):.2f}', flush=True)
        if 'q_sd' in r:
            prior = r['prior']
            if 'weighted_sd' in r:                                          # on the trees with 8 effective draws at K big
                pairs = ', '.join(f'{label} {q:.2f} / {w:.2f}' for label, q, w in zip(effect_names(r), r['q_sd_informed'], r['weighted_sd']))
                posterior = f'q sd / weighted sd on the {100 * r["informed_share"]:.0f} % of trees with 8 effective draws: {pairs}; the ridge: median {r["ridge_median"]:+.2f}, beyond 0.5 in {100 * r["ridge_strong"]:.0f} %'
            else: posterior = 'q sd: ' + ', '.join(f'{label} {q:.2f}' for label, q in zip(effect_names(r), r['q_sd'])) + '; no tree with 8 effective draws'
            spreads = ', '.join(f'{name[:-7]} {prior[name]["mean"]:.2f} ({100 * prior[name]["at_cap"]:.0f} %)' for name in ('rate_spread', 'response_spread', 'height_spread') if name in prior)
            print(f'{"":24s} {posterior} | spreads as shares of their caps (at the cap): {spreads}' + (f'; fade {prior["fade"]["median"]:.3f} / yr' if 'fade' in prior else ''), flush=True)


def clean_reading(results, series):
    """D101 bar G1 for one run -> dict: is it a clean reading? flowed draws outside the box at most 5 % at every checkpoint; the gap between
    the bound with many draws and with 32 at epoch 60 at most its value at epoch 24 + 0.10; the training loss at epoch 60 at most that
    at epoch 30. Epochs the run does not have make it unreadable (clean: None)."""
    by_epoch, loss = {r['epoch']: r for r in results}, {h['epoch'] + 1: h['loss'] for h in series}
    if not results: return dict(clean=None, misses=['no checkpoint is saved'])
    outside = max(float(np.mean(r['scale']['outside_box'][1:])) for r in results)
    gap = lambda e: (lambda s: s['bound_big'] - s['bound_32'])(next(iter(by_epoch[e]['samples'].values())))
    reading = dict(outside_box_largest=outside)
    if not {24, 60} <= set(by_epoch) or not {30, 60} <= set(loss) or not by_epoch[60]['samples']: return dict(reading, clean=None, misses=['epochs 24, 30 and 60 are needed'])
    reading.update(gap_e24=gap(24), gap_e60=gap(60), loss_e30=loss[30], loss_e60=loss[60])
    misses = [name for name, missed in (('draws outside the box above 5 %', outside > 0.05), ('the gap grew by more than 0.10 from epoch 24 to 60', reading['gap_e60'] > reading['gap_e24'] + 0.10),
                                        ('the training loss rose from epoch 30 to 60', loss[60] > loss[30])) if missed]
    return dict(reading, clean=not misses, misses=misses)


def selftest():
    """the weighted correlation: equal weights on a known case, and all the weight on ten draws"""
    torch.manual_seed(0)
    a = torch.randn(4000, 3); b = 0.8 * a + 0.6 * torch.randn(4000, 3); w = torch.full((4000, 3), 1 / 4000)
    c = weighted_correlation(a, b, w)
    assert (c - 0.8).abs().max() < 0.05, c
    w2 = torch.zeros(4000, 3); w2[:10] = 0.1                                # all the weight on ten draws: their own correlation
    expected = torch.stack([torch.corrcoef(torch.stack([a[:10, j], b[:10, j]]))[0, 1] for j in range(3)])
    assert (weighted_correlation(a, b, w2) - expected).abs().max() < 1e-5
    print('selftest: weighted correlation PASS')
    made = lambda outside, gap24, gap60: [dict(epoch=e, scale=dict(outside_box=[0.0] + [outside] * 15), samples={'held-aside': dict(bound_32=0.0, bound_big=g)}) for e, g in ((24, gap24), (60, gap60))]
    falling, rising = [dict(epoch=e - 1, loss=-e / 60) for e in range(1, 61)], [dict(epoch=e - 1, loss=abs(e - 30) / 60) for e in range(1, 61)]
    assert clean_reading(made(0.01, 0.15, 0.20), falling)['clean'] is True
    assert clean_reading(made(0.20, 0.15, 0.20), falling)['misses'] == ['draws outside the box above 5 %']
    assert clean_reading(made(0.01, 0.15, 0.40), rising)['misses'] == ['the gap grew by more than 0.10 from epoch 24 to 60', 'the training loss rose from epoch 30 to 60']
    assert clean_reading(made(0.01, 0.15, 0.20)[:1], falling)['clean'] is None
    print('selftest: the clean-reading rule (D101 G1) PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, out = arguments[0], arguments[1]
    runs = ['d92_cft', 'd98_hir', 'd98_hic']
    if '--runs' in arguments:                                              # the names up to the next option
        rest = arguments[arguments.index('--runs') + 1:]
        runs = rest[:next((i for i, r in enumerate(rest) if r.startswith('--')), len(rest))]
    epochs, n_plots, big, fold = [int(e) for e in option('--epochs', '12,24,36,48,60').split(',')], int(option('--plots', 40)), int(option('--big', 512)), int(option('--fold', 0))
    torch.set_num_threads(int(option('--threads', 8)))
    folder = lambda run: f'{out}/{run}/f{fold}_age1'
    for run in runs:                                                        # what the run logged, by epoch
        series = log_series(folder(run))
        every = [h for h in series if (h['epoch'] + 1) % 6 == 0 or h is series[-1]]
        print(f'{run} run.log, every 6 epochs and the last: loss ' + ' '.join(f'{h["epoch"] + 1}:{h["loss"]:+.2f}' for h in every) + ' | ESS ' + ' '.join(f'{h["ess_last_batch"]:.1f}' for h in every)
              + ' | sd_dia ' + ' '.join(f'{h["sd_disc"]:.4f}' for h in every), flush=True)
    rows = curve_samples(data, fold, n_plots, None)
    if '--samples' in arguments: rows = {name: sample for name, sample in rows.items() if name in option('--samples', '').split(',')}
    results = {}
    for run in runs:
        saved = [epoch for epoch in epochs if os.path.exists(f'{folder(run)}/model_e{epoch}.pt')]
        results[run] = []
        if not saved: print(f'{run}: none of the checkpoints {epochs} is saved'); continue
        first, _ = scoring.load_model(folder(run), f'model_e{saved[0]}.pt')
        samples = {name: build_tensors(sample, first.vocabulary)[0] for name, sample in rows.items()}       # one vocabulary per run: every checkpoint shares it
        curve = {point['epoch']: point for point in json.load(open(f'{folder(run)}/curve.json'))} if os.path.exists(f'{folder(run)}/curve.json') else {}
        for epoch in saved:
            result = read_checkpoint(folder(run), epoch, samples, big, 256, only_scale='--only-scale' in arguments)
            if epoch in curve: result['curve'] = curve[epoch]; print(f'{run} e{epoch}: the run\'s own curve (its larger samples): held-aside {curve[epoch]["monitor_bound"]:+.3f}, fit {curve[epoch]["fit_bound"]:+.3f}', flush=True)
            results[run].append(result); show_scale(run, epoch, result['scale']); show(run, result)
    clean = {}
    if '--clean' in arguments:                                             # D101 G1, for the runs named
        rest = arguments[arguments.index('--clean') + 1:]
        for run in rest[:next((i for i, r in enumerate(rest) if r.startswith('--')), len(rest))]:
            clean[run] = clean_reading(results[run], log_series(folder(run)))
            print(f'{run}: {"a clean reading" if clean[run]["clean"] else "NOT a clean reading" if clean[run]["clean"] is False else "not readable"} (D101 G1): ' + json.dumps(clean[run]), flush=True)
    if '--json' in arguments: json.dump(dict(runs=results, clean=clean), open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
