"""The command line of the cross-validation (nimiwae70_cv.py keeps its name and its options).

    one run       --data DATA --out OUT/RUN --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --growth FORM [frame rules] --ckpts 12,24,..
                  trains (nimiwae/jax/train.py), tracks the bound on held-aside plots, scores every checkpoint; the same command resumes
    rescoring     --data DATA --rescore91 OUT/RUN     instance rows of every benchmark on all held plots, 3 scoring seeds, and the readings
                  --data DATA --rescore93 OUT/RUN     the same on the held and the VAL plots, with the design check (the D93 ruler)
    comparisons   --out OUT --compare91 | --compare92 --ref92 RUN | --compare93 --ref93 RUN | --compare95 --ref95 RUN | --compare96 | --compare97 | --compare98 | --compare101 --ref101 RUN | --compare104 --ref104 RUN | --compare102 --lines FILE --arms a,b [--ref102 RUN] | --compare103 --ref103 RUN [--arms d103_tra]
                  --out OUT --compare107 --bases BASE,BASE_S1 --arms ARM,ARM_S1     D107: an arm trained twice against the base trained twice (seed 0, seed 1)
                  --out OUT --apart --arms ARM[,ARM..]     D93 am. 8: has a training of an arm come apart (ARM, ARM_s1), and what comes next for it
    --selftest

What was decided before D91 (the comparisons of D74 - D90, their rescorings, --summary) and training with the PyTorch trainer are handed,
unchanged, to the command of that time (LEGACY_COMMAND)."""
import argparse, json, os, signal, sys, time
import numpy as np, pandas as pd, torch
from . import compare, forecast, readings, records, scoring
from .age_scoring import age_scores
from .constants import TREE_KEY
from .folds import N_FOLDS, split_plots
from .growth import FORMS, DISTURBED_FORMS, CEILING_FORMS, TREE_PRIOR_FORMS, TREE_RATE_FORMS, EVENT_FLAG_FORMS, PRACTICE_FORMS
from .rules import frame_rules
from .tensors import build_tensors, subset
from .training import NotFinite, Stopped

REPOSITORY = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LEGACY_COMMAND = os.path.join(REPOSITORY, 'nimiwae70_cv_legacy.py')
LEGACY_OPTIONS = ('--compare', '--d76-base', '--compare82', '--compare86', '--compare90', '--compare-e1', '--rescore', '--rescore-g1', '--rescore-grid', '--rescore-e1',
                  '--summary', '--extend', '--layers', '--width', '--censor')
VISIT = TREE_KEY + ['invyr']
STOPPED = 75        # EX_TEMPFAIL: not finished, not broken; the same command resumes
NOT_FINITE = 76     # D109: the training stopped at a loss that is not finite (nonfinite.json); it is not resumed


def is_legacy(arguments):
    return any(a.split('=')[0] in LEGACY_OPTIONS for a in arguments) or any(a == 'torch' and arguments[i - 1] == '--backend' for i, a in enumerate(arguments) if i)


def parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    flag = lambda name, **kw: p.add_argument(name, type=int, default=0, **kw)
    p.add_argument('--data'); p.add_argument('--out'); p.add_argument('--fold', type=int, default=0); p.add_argument('--age', type=int, default=1)
    p.add_argument('--device', default='cpu'); p.add_argument('--threads', type=int, default=8); p.add_argument('--seed', type=int, default=0)
    p.add_argument('--backend', choices=('jax',), default='jax')
    # training
    p.add_argument('--trees', type=int, default=400000, help='trees per epoch (0: all)'); p.add_argument('--ckpts', default='12,24,36'); p.add_argument('--k', type=int, default=32)
    p.add_argument('--bs', type=int, default=512); p.add_argument('--curve-every', type=int, default=2); p.add_argument('--curve-plots', type=int, default=500)
    p.add_argument('--score-frac', type=float, default=0.5); p.add_argument('--planted-frac', type=float, default=0.25)
    p.add_argument('--q', choices=('gauss', 'flow'), default='gauss'); p.add_argument('--flow-layers', type=int, default=6); p.add_argument('--flow-hidden', type=int, default=64)
    p.add_argument('--flow-bins', type=int, default=8)
    flag('--d74', help='the measured-age anchors, the growth coupling and the height model of D74'); flag('--d76', help='the crew-miss rate'); flag('--d85', help='repeated misses and the lower age tail')
    p.add_argument('--growth', choices=tuple(FORMS), default='flex', help='the growth form (nimiwae/growth.py)')
    flag('--d90', help='frame rule: sized closures are measurements; the graduation cutoff'); flag('--nbfate', help='frame rule: the neighbour-fate channels')
    flag('--pool', help='frame rule: the subplot level'); flag('--nohand', help='frame rule: no hand-built neighbour covariates (needs --pool)')
    flag('--plotpool', help='frame rule: the plot\'s other subplots (needs --pool)'); flag('--evyr', help='frame rule: the recorded event years (needs the d92 frame)')
    flag('--disc', help='frame rule: the climate at the plot beside the ecoregion\'s (D104; needs the d104 frame)')
    flag('--stand', help='frame rule: what the stand shows at a visit: seedlings, the stand\'s age and size classes, the small trees (D105; needs the d105 frame)')
    flag('--evt', help='frame rule: the event flag (the forms cre / cfe)'); flag('--trig', help='frame rule: the recorded event features (the forms with the disturbance latent)')
    flag('--pred', help='D93: the predictive term on practice copies of microplot lineages')
    flag('--prednw', help='D93 am. 8: the predictive term with no gradient through the draws\' weights (needs --pred 1)')
    flag('--d101', help='D101: the proposal in the prior\'s coordinates, and variance limits that pass a gradient')
    flag('--prior01', help='D109: the latent\'s prior fixed at N(0, 1) (not with --d101 1)')
    flag('--origin', help='D109: DReG\'s fixed density at the draw\'s known origin: the flow is not inverted (needs --q flow)')
    flag('--clip2', help='D109: the proposal\'s gradient and the generative side\'s each clipped by its own norm')
    # rescoring and comparisons
    p.add_argument('--rescore91'); p.add_argument('--rescore93'); p.add_argument('--compare-epoch', type=int, default=None); p.add_argument('--handle-trees', type=int, default=20000)
    for decision in (91, 92, 93, 95, 96, 97, 98, 101, 102, 103, 104, 107): p.add_argument(f'--compare{decision}', action='store_true')
    p.add_argument('--rescore102'); p.add_argument('--lines102', action='store_true'); p.add_argument('--lines', help='D102: the reference lines made by --lines102')
    for option in ('--ref92', '--ref93', '--ref95', '--ref96-cr', '--ref96-cf', '--ref97-cr', '--ref97-cf', '--ref98', '--ref101', '--ref102', '--ref103', '--ref104', '--arms', '--bases', '--cmp-name'): p.add_argument(option)
    p.add_argument('--apart', action='store_true', help='D93 am. 8: has a training come apart; what comes next for each arm of --arms')
    p.add_argument('--selftest', action='store_true')
    return p


def frame_of(a):
    """the frame rules of a run, as its record keeps them: only those that are on"""
    wanted = (('d90', a.d90), ('nbfate', a.nbfate), ('pool', a.pool), ('nohand', a.nohand), ('evyr', a.evyr), ('plotpool', a.plotpool), ('evt', a.evt), ('trig', a.trig), ('disc', a.disc), ('stand', a.stand),
              ('ceil', a.growth in CEILING_FORMS), ('hier', a.growth in TREE_PRIOR_FORMS + TREE_RATE_FORMS))        # the last two follow the form
    return {rule: True for rule, on in wanted if on}


def run_record(a):
    """what a run folder's q.json says of its setup; options at their defaults are left out, so older run folders still match"""
    record = dict(q=a.q, flow=dict(layers=a.flow_layers, hidden=a.flow_hidden, bins=a.flow_bins) if a.q == 'flow' else None, d74=bool(a.d74), backend=a.backend, d76=bool(a.d76))
    if a.d85: record['d85'] = True
    if frame_of(a): record['frame'] = frame_of(a)
    if a.growth != 'flex': record['growth'] = a.growth
    if a.k != 32: record['k'] = a.k
    if a.pred: record['pred'] = True
    if a.prednw: record['prednw'] = True
    if a.d101: record['d101'] = True
    for name in ('prior01', 'origin', 'clip2'):             # D109
        if getattr(a, name): record[name] = True
    assert not (a.prior01 and a.d101), '--prior01 1 is not used with --d101 1: the frame of a fixed prior is the identity (D109)'
    assert a.q == 'flow' or not a.origin, '--origin 1 is a form of the flow\'s gradient: --q flow (D109)'
    assert a.pred or not a.prednw, '--prednw 1 is a form of the predictive term: --pred 1 (D93 am. 8)'
    assert a.growth not in EVENT_FLAG_FORMS or a.evt, '--growth cre / cfe needs --evt 1 (the event flag): without it no regime would ever change'
    assert a.growth not in PRACTICE_FORMS or a.pred, f'--growth {" / ".join(PRACTICE_FORMS)} needs --pred 1: its step before the first reading is taught on practice copies (D103 am. 3)'
    assert not a.evt or a.growth in EVENT_FLAG_FORMS, '--evt 1 is read only by --growth cre / cfe'
    assert (a.growth in DISTURBED_FORMS) == bool(a.trig), f'--growth {" / ".join(DISTURBED_FORMS)} need --trig 1 (the event features the trigger\'s prior reads), and --trig 1 is read by nothing else'
    return record


@torch.no_grad()
def bound(model, batch, K, device, batch_size=512):
    """the mean IWAE bound (nats per tree) and the median effective number of draws on one fixed set of trees"""
    total, n, effective = 0.0, 0, []
    for first in range(0, batch['valid'].shape[0], batch_size):
        log_weight = model.joint({name: t.to(device) for name, t in subset(batch, slice(first, first + batch_size)).items()}, K)['log_weight']
        total += (torch.logsumexp(log_weight, 0) - np.log(K)).sum().item()
        n += log_weight.shape[1]
        effective.append(1 / (torch.softmax(log_weight, 0) ** 2).sum(0))
    return total / n, torch.cat(effective).median().item()


def _held(data, fold, with_heights=True, splits=('train',)):
    """the frame rows of the splits, and the plot keys the fold holds out"""
    rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', 'in', list(splits))])
    if with_heights: rows = rows.merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=VISIT, how='left')
    return rows, split_plots(sorted(rows[rows.split == 'train'].plot_key.unique()), fold)


def run(a):
    folder = f'{a.out}/f{a.fold}_age{a.age}'
    os.makedirs(folder, exist_ok=True)
    record, frame = run_record(a), frame_of(a)
    if os.path.exists(f'{folder}/q.json'):
        assert {'d74': False, 'backend': 'torch', 'd76': False, **json.load(open(f'{folder}/q.json'))} == record, f'{folder} holds a run with another setup: {open(f"{folder}/q.json").read()}'
    elif os.path.exists(f'{folder}/run.log'): raise AssertionError(f'{folder} holds a run from before D73 (Gaussian q, no D74, PyTorch)')
    json.dump(record, open(f'{folder}/q.json', 'w'))
    if os.path.exists(f'{folder}/done.json'): print('already done', folder); return
    if os.path.exists(f'{folder}/nonfinite.json'):          # D109: a training that came apart is a result; it is not trained on from its last finite epoch
        print(f'{folder}: this training stopped at a loss that is not finite ({folder}/nonfinite.json): it is not resumed', flush=True); sys.exit(NOT_FINITE)
    # a clean stop: `touch RUN/STOP` or `touch <OUT's parent>/STOP`, or SIGTERM: the epoch in progress (and its scoring) finishes and the state is saved
    stop_files, asked = (f'{folder}/STOP', os.path.join(os.path.dirname(os.path.abspath(a.out)), 'STOP')), {'signal': False}
    for file in stop_files:
        if os.path.exists(file): print(f'{folder}: not started, {file} exists (a stop request): remove it and rerun', flush=True); sys.exit(STOPPED)
    signal.signal(signal.SIGTERM, lambda *_: asked.update(signal=True))
    stop = lambda: asked['signal'] or any(os.path.exists(file) for file in stop_files)

    rows, (held_plots, monitor_plots, fit_plots) = _held(a.data, a.fold, with_heights=bool(a.d74))
    site, planted, site_old = (pd.read_parquet(f'{a.data}/{name}.parquet') for name in ('site_refs', 'planted_refs', 'site_refs_d70'))
    from .jax import train as trainer                     # imported here: rescoring and comparing need no JAX
    if a.pool: records.set_record_table(rows)             # every tree reads its subplot's other records, in fit, monitor and held plots alike
    held, monitor, fit = (rows[rows.plot_key.isin(set(plots))] for plots in (held_plots, monitor_plots, fit_plots))
    if a.d74 and a.age:                                   # anchors on fit plots only: held anchors are the G1 truth
        fit = fit.merge(site[VISIT + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=VISIT, how='left')
        assert 'anc_agedia' not in held and 'anc_agedia' not in monitor
    log_file = open(f'{folder}/run.log', 'a')
    log = lambda text: (print(f'[f{a.fold} age{a.age}] {text}', flush=True), log_file.write(text + '\n'), log_file.flush())
    log(f'plots held {len(held_plots):,}, monitor {len(monitor_plots):,}, fit {len(fit_plots):,}')
    scored = held[held.plot_key.isin(pd.Series(held_plots).sample(frac=a.score_frac, random_state=2))]
    checkpoints = sorted(int(x) for x in a.ckpts.split(','))
    state_path = f'{folder}/train_state.pkl'             # the full training state after every epoch
    curve, scores, curve_batches = [], {}, {}
    if os.path.exists(state_path):                        # resuming: keep what earlier epochs wrote
        if os.path.exists(f'{folder}/curve.json'): curve = json.load(open(f'{folder}/curve.json'))
        if os.path.exists(f'{folder}/scores.json'): scores = json.load(open(f'{folder}/scores.json'))
        log(f'resuming from {state_path}: {len(curve)} curve points and checkpoints {sorted(scores)} kept')
    rng = np.random.default_rng(a.seed)
    monitor_sample = monitor[monitor.plot_key.isin(set(rng.permutation(monitor_plots)[:a.curve_plots]))]
    fit_sample = fit[fit.plot_key.isin(set(rng.permutation(fit_plots)[:a.curve_plots]))]

    def write_once(name, content):
        if not os.path.exists(f'{folder}/{name}'): json.dump(content, open(f'{folder}/{name}', 'w'), indent=1)

    def after_epoch(epoch, model, history):
        """the bound on held-aside plots; at a checkpoint the scores and the saved model"""
        if epoch % a.curve_every and epoch not in checkpoints: return
        model.eval()
        vocabulary = model.vocabulary
        if not curve_batches:                             # the bounds are taken without anchor terms, on fit plots as on monitor plots
            curve_batches.update(monitor=build_tensors(monitor_sample, vocabulary)[0], fit=build_tensors(fit_sample.drop(columns=['anc_agedia'], errors='ignore'), vocabulary)[0])
        device = next(model.parameters()).device
        (monitor_bound, monitor_draws), (fit_bound, fit_draws) = bound(model, curve_batches['monitor'], a.k, device), bound(model, curve_batches['fit'], a.k, device)
        curve[:] = [point for point in curve if point['epoch'] != epoch]      # a resumed run may redo an epoch whose scoring was cut short
        curve.append(dict(epoch=epoch, fit_bound=fit_bound, monitor_bound=monitor_bound, gap=fit_bound - monitor_bound, fit_ess=fit_draws, monitor_ess=monitor_draws))
        log(json.dumps(curve[-1]))
        json.dump(curve, open(f'{folder}/curve.json', 'w'), indent=0)
        if epoch in checkpoints:
            if 'age_coupling' in vocabulary: write_once('coupling.json', vocabulary['age_coupling'])
            if 'miss_eps' in vocabulary and not os.path.exists(f'{folder}/miss.json'): json.dump(dict(eps=vocabulary['miss_eps']), open(f'{folder}/miss.json', 'w'))
            if ('miss_rho' in vocabulary or 'age_tail' in vocabulary) and not os.path.exists(f'{folder}/d85.json'):
                json.dump({name: vocabulary[name] for name in ('miss_rho', 'age_tail') if name in vocabulary}, open(f'{folder}/d85.json', 'w'))
            started, end_instances, age_rows = time.time(), ([] if frame else None), []
            result = dict(completion=scoring.completion(model, scored, instances=end_instances))
            if end_instances: pd.concat(end_instances).to_parquet(f'{folder}/end_e{epoch}.parquet')
            if a.age and epoch == max(checkpoints): result['completion_grid'] = scoring.completion(model, scored, age='grid')      # D77: as the products integrate age
            if a.age:
                result.update(age_scores(model, held, site, planted, planted_frac=a.planted_frac, site_old=site_old, rows=age_rows))
                pd.concat(age_rows).to_parquet(f'{folder}/g1_e{epoch}.parquet')
            scores[str(epoch)] = result
            json.dump(scores, open(f'{folder}/scores.json', 'w'), indent=1, default=float)
            log(f'scored epoch {epoch} in {time.time() - started:.0f} s: {json.dumps(result, default=float)[:300]}')
            torch.save(dict(state={name: t.cpu() for name, t in model.state_dict().items()}, vocab=vocabulary, cfg=model.config), f'{folder}/model_e{epoch}.pt')
        model.train()
        if str(a.device).startswith('cuda'): torch.cuda.empty_cache()      # PyTorch keeps freed scoring memory otherwise; JAX and other runs share the card

    if str(a.device).startswith('cuda'):                  # refuse to start on a card without room rather than fail at a checkpoint
        free, total = (x / 2 ** 30 for x in torch.cuda.mem_get_info())
        needed = float(os.environ.get('NIMIWAE_MIN_FREE_GB', 10))
        log(f'GPU memory: {free:.1f} of {total:.1f} GB free (needs {needed:g}; NIMIWAE_MIN_FREE_GB)')
        if free < needed: log(f'not started: {free:.1f} GB free on the GPU, {needed:g} needed. Wait for the other run, or lower NIMIWAE_MIN_FREE_GB'); sys.exit(1)
    started = time.time()
    try:
        trainer.train(fit, epochs=max(checkpoints), k=a.k, bs=a.bs, max_trees=a.trees, seed=a.seed, threads=a.threads, log=log, age=bool(a.age), device=a.device,
                      on_epoch=after_epoch, q=record['q'], flow=record['flow'], d74=bool(a.d74), state_path=state_path, d76=bool(a.d76), d85=bool(a.d85),
                      frame=frame or None, growth=a.growth, pred=bool(a.pred), d101=bool(a.d101), pred_fixed_weights=bool(a.prednw), stop=stop,
                      prior01=bool(a.prior01), origin=bool(a.origin), clip_sides=bool(a.clip2))
    except Stopped as stopped:
        print(f'stopped on request after epoch {stopped.args[0]}: rerun the same command to resume', flush=True); sys.exit(STOPPED)
    except NotFinite as stopped:                          # D109: what was found goes beside the run; the state file is that of the last completed epoch
        found, before = stopped.args
        strict = lambda x: ({k: strict(v) for k, v in x.items()} if isinstance(x, dict) else [strict(v) for v in x] if isinstance(x, (list, tuple))
                            else str(x) if isinstance(x, float) and (x != x or abs(x) == float('inf')) else x)      # a number that is not finite as text: the file stays JSON a browser reads
        json.dump(strict(found), open(f'{folder}/nonfinite.json', 'w'), indent=1)
        if before is not None: torch.save(dict(state={name: t.cpu() for name, t in before.state_dict().items()}, vocab=before.vocabulary, cfg=before.config), f'{folder}/model_nonfinite.pt')
        where = f'epoch {found["epoch"]}, step {found["step"]}' if found.get('step') else f'epoch {found["epoch"]} (seen at step {found["seen_at_step"]}; taking the steps again did not show it)'
        log(f'stopped: the loss or a parameter is not finite at {where}; {folder}/nonfinite.json says what was not finite'
            + (f', {folder}/model_nonfinite.pt holds the weights of just before that step' if before is not None else ''))
        print(f'{folder}: the training came apart (a loss or a parameter that is not finite, {where}): nonfinite.json; it is not resumed', flush=True); sys.exit(NOT_FINITE)
    json.dump(dict(seconds=time.time() - started), open(f'{folder}/done.json', 'w'))
    log(f'done {time.time() - started:.0f} s')


def _checkpoint(run_folder, a):
    """-> the fold folder, the epoch, the model on the device"""
    folder, epoch = f'{run_folder}/f{a.fold}_age1', a.compare_epoch or 60
    model, _ = scoring.load_model(folder, f'model_e{epoch}.pt')
    return folder, epoch, model.to(a.device)


def _write_atomically(write, path):
    write(path + '.tmp')
    os.replace(path + '.tmp', path)


def _three_seeds(model, held, tag):
    rows = []
    for seed in (0, 1, 2):
        rows.append(scoring.instance_rows(model, held, seed=seed))
        print(f'[{tag}] seed {seed}: ' + ', '.join(f'{bench} {loss:.4f}' for bench, loss in rows[-1].groupby('bench').loss.mean().items()), flush=True)
    return pd.concat(rows)


def _older(path, than):
    return not os.path.exists(path) or os.path.getmtime(path) < os.path.getmtime(than)


def rescore91(a):
    """the run's checkpoint on ALL held plots, 3 scoring seeds -> RUN/f0_age1/rows91_e{epoch}.parquet; the readings -> readings92_e{epoch}.json.
    Rows newer than the checkpoint are kept; readings are redone unless they are current (latents from the prior, and the form's own)."""
    import pyarrow.parquet as pq
    folder, epoch = f'{a.rescore91}/f{a.fold}_age1', a.compare_epoch or 60
    rows_path, readings_path, model_path = f'{folder}/rows91_e{epoch}.parquet', f'{folder}/readings92_e{epoch}.json', f'{folder}/model_e{epoch}.pt'
    form = json.load(open(f'{folder}/q.json')).get('growth')
    own = [name for name, forms in (('handle', DISTURBED_FORMS), ('ceiling', CEILING_FORMS), ('prior', TREE_PRIOR_FORMS), ('rate', TREE_RATE_FORMS)) if form in forms]
    rows_done = not _older(rows_path, model_path) and 'yrs_back' in pq.read_schema(rows_path).names
    if rows_done and not _older(readings_path, rows_path):
        done = json.load(open(readings_path))
        if done.get('latents') == readings.LATENTS and all(name in done for name in own): print('already done', rows_path); return
    rows, (held_plots, _, _) = _held(a.data, a.fold)
    held = rows[rows.plot_key.isin(set(held_plots))]
    del rows
    _, _, model = _checkpoint(a.rescore91, a)
    if frame_rules(model.vocabulary).subplot_level: records.set_record_table(held)
    if rows_done: instances = pd.read_parquet(rows_path); print(f'[rescore91 {a.rescore91}] rows kept, readings redone', flush=True)
    else:
        instances = _three_seeds(model, held, f'rescore91 {a.rescore91}')
        _write_atomically(instances.to_parquet, rows_path)
    result = dict(latents=readings.LATENTS, size_by_distance=scoring.size_by_distance(instances[instances.bench == 'size']), growth=readings.growth_readings(model, held))
    if model.disturbance is not None: result['handle'] = readings.disturbance_readings(model, held, n_trees=a.handle_trees)
    if form in CEILING_FORMS: result['ceiling'] = readings.ceiling_readings(model, held, n_trees=a.handle_trees)
    if form in TREE_PRIOR_FORMS: result['prior'] = readings.tree_prior_readings(model, held, n_trees=a.handle_trees)
    if form in TREE_RATE_FORMS: result['rate'] = readings.tree_rate_readings(model, held, n_trees=a.handle_trees)
    _write_atomically(lambda path: json.dump(result, open(path, 'w'), indent=1, default=float), readings_path)
    print(json.dumps(result, indent=1, default=float))


def rescore102(a):
    """D102: the run's checkpoint on the forecasting test, ALL held plots, 3 scoring seeds, the last record hidden (hide 1) and the last two
    (hide 2) -> RUN/f0_age1/rows102_e{epoch}.parquet. Rows newer than the checkpoint are kept."""
    folder, epoch = f'{a.rescore102}/f{a.fold}_age1', a.compare_epoch or 60
    rows_path = f'{folder}/rows102_e{epoch}.parquet'
    if not _older(rows_path, f'{folder}/model_e{epoch}.pt'): print('already done', rows_path); return
    rows, (held_plots, _, _) = _held(a.data, a.fold)
    held = rows[rows.plot_key.isin(set(held_plots))]
    del rows
    _, _, model = _checkpoint(a.rescore102, a)
    if frame_rules(model.vocabulary).subplot_level: records.set_record_table(held)
    out = []
    for hide in (1, 2):
        for seed in (0, 1, 2):
            out.append(forecast.forecast_rows(model, held, seed=seed, hide=hide))
            missing = int(out[-1].loss.isna().sum())
            print(f'[rescore102 {a.rescore102}] hide {hide}, seed {seed}: F {out[-1].loss.mean():.4f} on {len(out[-1]):,} forecasts' + (f'; {missing:,} are NOT NUMBERS: the run is not scoreable' if missing else ''), flush=True)
    _write_atomically(pd.concat(out).to_parquet, rows_path)


def lines102(a):
    """D102: the reference lines B0 .. B3 on the fold's held plots, fitted on its fit plots, for hide 1 and 2 -> OUT/d102_lines.parquet.
    No model; reads only the columns the lines use."""
    import pyarrow.parquet as pq
    keep = set(TREE_KEY + ['invyr', 'plot_key', 'split', 'slot_kind', 'measdate', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct', 'epa_l3'] + forecast.CONDITIONS + forecast.VISIT)
    wanted = [c for c in pq.read_schema(f'{a.data}/seq.parquet').names if c in keep or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{a.data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), a.fold)
    out = []
    for hide in (1, 2):
        fit, held = (forecast.instances(forecast.forecast_benchmark(rows[rows.plot_key.isin(set(plots))], hide)) for plots in (fit_plots, held_plots))
        out.append(forecast.reference_lines(fit, held, hide))
        print(f'hide {hide}: {len(held):,} forecasts on {held.plot_key.nunique():,} held plots (fitted on {len(fit):,}); mean |log DIA error| '
              + ', '.join(f'{name.upper()} {out[-1][f"loss_{name}"].mean():.4f}' for name in forecast.LINES) + f'; years ahead median {held.years_ahead.median():.1f}', flush=True)
    os.makedirs(a.out, exist_ok=True)
    _write_atomically(pd.concat(out).to_parquet, f'{a.out}/d102_lines.parquet')


def rescore93(a):
    """the D93 ruler: the run's checkpoint on the fold's held plots AND the VAL plots, 3 scoring seeds -> rows93_e{epoch}.parquet (with
    `val`), design93_e{epoch}.parquet (the pre-debut slots of subplot-level trees) and ruler93_e{epoch}.json (the design check, the held-out
    bound at K = 100, the readings)"""
    import pyarrow.parquet as pq
    folder, epoch = f'{a.rescore93}/f{a.fold}_age1', a.compare_epoch or 60
    rows_path, design_path, ruler_path, model_path = (f'{folder}/{name}_e{epoch}.{ext}' for name, ext in (('rows93', 'parquet'), ('design93', 'parquet'), ('ruler93', 'json'), ('model', 'pt')))
    if (not any(_older(path, model_path) for path in (rows_path, design_path, ruler_path)) and 'val' in pq.read_schema(rows_path).names
            and 'bound_k100' in json.load(open(ruler_path))): print('already done', rows_path); return        # files of an earlier ruler version are redone
    rows, (held_plots, _, _) = _held(a.data, a.fold, splits=('train', 'val'))
    held = rows[rows.plot_key.isin(set(held_plots)) | (rows.split == 'val')]
    del rows
    is_val = held.split == 'val'
    assert not (set(held[is_val].plot_key) & set(held[~is_val].plot_key)), 'a plot is in two splits'
    _, _, model = _checkpoint(a.rescore93, a)
    if frame_rules(model.vocabulary).subplot_level: records.set_record_table(held)
    print(f'[rescore93 {a.rescore93}] plots: held {held[~is_val].plot_key.nunique():,}, val {held[is_val].plot_key.nunique():,}', flush=True)
    instances = _three_seeds(model, held, f'rescore93 {a.rescore93}')
    instances['val'] = instances.plot_key.isin(set(held[is_val].plot_key))       # the comparison also reports the fold's held plots alone
    _write_atomically(instances.to_parquet, rows_path)
    slots, design = scoring.design_rows(model, held)
    _write_atomically(slots.to_parquet, design_path)
    # the held-out bound at one K for every run: the training curve's bound uses the run's own K
    held_train = held[~is_val]
    trees = held_train[TREE_KEY].drop_duplicates()
    batch, _, _ = build_tensors(held_train.merge(trees.sample(min(20000, len(trees)), random_state=0), on=TREE_KEY), model.vocabulary)
    torch.manual_seed(0)
    held_bound, draws = bound(model, batch, 100, a.device)
    result = dict(design=design, bound_k100=dict(trees=int(batch['valid'].shape[0]), bound=held_bound, median_effective_draws=draws),
                  size_by_distance=scoring.size_by_distance(instances[instances.bench == 'size']), growth=readings.growth_readings(model, held), latents=readings.LATENTS)
    json.dump(result, open(ruler_path, 'w'), indent=1, default=float)
    print(json.dumps(result['design'], indent=1, default=float))


def selftest():
    keys, seen = [f'1_1_{i}_{j}' for i in range(40) for j in range(40)], set()
    for fold in range(N_FOLDS):
        held, monitor, fit = (set(x) for x in split_plots(keys, fold))
        assert not (held & monitor) and not (held & fit) and not (monitor & fit) and len(held) + len(monitor) + len(fit) == len(keys) and not (seen & held)
        seen |= held
    assert seen == set(keys)
    print('selftest: folds partition the plots PASS')


def main(arguments=None):
    arguments = sys.argv[1:] if arguments is None else arguments
    if is_legacy(arguments): os.execv(sys.executable, [sys.executable, '-I', LEGACY_COMMAND] + list(arguments))
    a = parser().parse_args(arguments)
    epoch = a.compare_epoch or 60
    if a.selftest: selftest()
    elif a.rescore102: rescore102(a)
    elif a.lines102: lines102(a)
    elif a.compare102: forecast.compare(a.out, a.lines, [run for run in (a.arms or '').split(',') if run], epoch, a.ref102 or 'd92_cft', a.cmp_name)
    elif a.compare103: compare.compare103(a.out, a.ref103, epoch, a.arms or None)
    elif a.compare101: compare.compare101(a.out, a.ref101, epoch)
    elif a.compare104: compare.compare104(a.out, a.ref104, epoch)
    elif a.compare98: compare.compare98(a.out, a.ref98, epoch)
    elif a.compare97: compare.compare97(a.out, a.ref97_cr, a.ref97_cf, epoch)
    elif a.compare96: compare.compare96(a.out, a.ref96_cr, a.ref96_cf, epoch)
    elif a.compare95: compare.compare95(a.out, a.ref95, epoch)
    elif a.rescore93: rescore93(a)
    elif a.compare93: compare.compare93(a.out, a.ref93, a.arms, epoch, a.cmp_name)
    elif a.compare107: compare.compare107(a.out, a.bases, a.arms, epoch, a.cmp_name)
    elif a.apart: compare.came_apart(a.out, a.arms, epoch, a.cmp_name)
    elif a.compare92: compare.compare92(a.out, a.ref92, epoch)
    elif a.rescore91: rescore91(a)
    elif a.compare91: compare.compare91(a.out, epoch)
    else: run(a)
