"""The registered comparisons of runs on fold 0 (D91 - D98). Every one is the same measurement: an arm against a reference on the D91
ruler, by a paired plot bootstrap over instance losses averaged over scoring seeds (the runs' rows91 / rows93 files); what differs
is which arms, which reference and the rule that picks a run. Each writes OUT/<decision>_compare.json and prints it.

No harm (D91): the 95th percentile of arm - reference is at most +0.002 Brier on E1, E2, E3, +1 % on the size error, +0.05 yr on G1."""
import json, os
import numpy as np, pandas as pd
from .constants import TREE_KEY
from .readings import LATENTS, HANDLE_BAR
from .scoring import size_by_distance

BARS = dict(brier=0.002, size=0.01, g1=0.05)
BAR_OF = {'E1': BARS['brier'], 'E2': BARS['brier'], 'E3': BARS['brier'], 'size': BARS['size'], 'G1': BARS['g1']}
BENCHMARKS = ('E1', 'E2', 'E3', 'size')
INSTANCE = TREE_KEY + ['invyr', 'bench', 'plot_key']
VISIT = TREE_KEY + ['invyr', 'plot_key']


def bootstrap(pairs, rng, n=1000):
    """pairs: per instance the losses la (reference) and lb (arm) with plot_key -> the difference arm - reference and arm / reference - 1,
    each with its 5 / 95 % from resampling plots"""
    plots, plot = np.unique(pairs.plot_key.to_numpy(), return_inverse=True)
    reference, arm = np.bincount(plot, pairs.la.to_numpy(float), len(plots)), np.bincount(plot, pairs.lb.to_numpy(float), len(plots))
    count = np.bincount(plot, minlength=len(plots)).astype(float)
    differences, ratios = [], []
    for _ in range(n):
        times = np.bincount(rng.integers(0, len(plots), len(plots)), minlength=len(plots)).astype(float)
        a, b, c = (times * reference).sum(), (times * arm).sum(), max((times * count).sum(), 1.0)
        differences.append((b - a) / c); ratios.append(b / max(a, 1e-12) - 1)
    return dict(n=int(count.sum()), plots=int(len(plots)), ref=float(reference.sum() / count.sum()), arm=float(arm.sum() / count.sum()),
                diff=float((arm.sum() - reference.sum()) / count.sum()), diff_p05=float(np.quantile(differences, 0.05)), diff_p95=float(np.quantile(differences, 0.95)),
                ratio=float(arm.sum() / reference.sum() - 1), ratio_p05=float(np.quantile(ratios, 0.05)), ratio_p95=float(np.quantile(ratios, 0.95)))


def paired(reference, arm, on=INSTANCE):
    return reference.merge(arm, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})


class Runs:
    """the run folders under OUT, read at one epoch (an arm may have its own: epochs)"""

    def __init__(self, out, epoch, rows='rows91', also=None, epochs=None):
        self.out, self.epoch, self.rows_file, self.epochs = out, epoch, rows, epochs or {}
        self.aggregate = dict(loss=('loss', 'mean'), **(also or dict(fire=('fire', 'max'), nbgone=('nbgone', 'max'))))
        self.rng, self._rows = np.random.default_rng(0), {}

    def path(self, arm, file, extension='parquet'):
        return f'{self.out}/{arm}/f0_age1/{file}_e{self.epochs.get(arm, self.epoch)}.{extension}'

    def has(self, arm):
        return os.path.exists(self.path(arm, self.rows_file))

    def rows(self, arm):
        """instance losses averaged over scoring seeds"""
        if arm not in self._rows: self._rows[arm] = pd.read_parquet(self.path(arm, self.rows_file)).groupby(INSTANCE, as_index=False).agg(**self.aggregate)
        return self._rows[arm]

    def ages(self, arm):
        """the absolute error of the median age at the G1 trees"""
        g = pd.read_parquet(self.path(arm, 'g1'))
        g['plot_key'] = g[TREE_KEY[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[VISIT + ['loss']]

    def readings(self, arm):
        return json.load(open(self.path(arm, 'readings92', 'json')))

    def growth_readings(self, arm):
        """the growth readings, if taken with latents from the model's prior (D92 am. 13); earlier ones are withdrawn"""
        if not os.path.exists(self.path(arm, 'readings92', 'json')): return None
        r = self.readings(arm)
        return r.get('growth') if r.get('latents') == LATENTS else dict(withdrawn='taken with z ~ N(0, 1), not the model\'s prior (D92 am. 13): rerun the POST step to redo the readings')

    def boot(self, pairs):
        return bootstrap(pairs, self.rng)

    def benchmarks(self, pairs, names=BENCHMARKS):
        return {b: self.boot(pairs[pairs.bench == b]) for b in names}

    def against(self, reference, arm, kind='reference'):
        """the arm's instances paired with the reference's"""
        x = paired(self.rows(reference), self.rows(arm))
        assert len(x) >= 0.995 * len(self.rows(reference)), f'{arm}: only {len(x)} of the {kind}\'s {len(self.rows(reference))} instances are scored by both'   # a size row is dropped where a model's median is undefined
        return x

    def measures(self, reference, arm, x, order=('G1', 'subsets')):
        """every benchmark, the age error (G1) and the D90 subsets, bootstrapped in the given order"""
        m = self.benchmarks(x)
        for part in order:
            if part == 'G1': m['G1'] = self.boot(paired(self.ages(reference), self.ages(arm), VISIT))
            else: m['E2_fire'], m['E3_nbgone'] = self.boot(x[(x.bench == 'E2') & (x.fire_a > 0)]), self.boot(x[(x.bench == 'E3') & (x.nbgone_a > 0)])
        return m

    def size(self, a, b):
        """the paired size error of run b against run a"""
        return self.boot((lambda x: x[x.bench == 'size'])(paired(self.rows(a), self.rows(b))))

    def others(self, arm, runs):
        """reported: the arm's paired differences against other runs that are rescored"""
        return {o: self.benchmarks(paired(self.rows(o), self.rows(arm))) for o in runs if self.has(o)}

    def size_by_distance(self, arm, x, reference_name):
        distances = pd.read_parquet(self.path(arm, self.rows_file), columns=INSTANCE + ['yrs_back', 'yrs_next']).drop_duplicates(INSTANCE)
        return size_by_distance(x[x.bench == 'size'].merge(distances, on=INSTANCE).rename(columns={'la': reference_name, 'lb': 'arm'}), columns=(reference_name, 'arm'))

    def write(self, result, name):
        json.dump(result, open(f'{self.out}/{name}', 'w'), indent=1, default=float)
        print(json.dumps(result, indent=1, default=float))


def harmed_bars(measures):
    """the no-harm bars an arm misses"""
    upper = {b: measures[b]['ratio_p95' if b == 'size' else 'diff_p95'] for b in BAR_OF if b in measures}      # a measure that was not read (D103: a copy's ages) is no bar
    return sorted(b for b in upper if upper[b] > BAR_OF[b])


def walk(runs, order, passes, beats):
    """the first passing arm is the incumbent; a later passing arm replaces it only if it beats it -> (the pick, the challenges)"""
    passing = [arm for arm in order if passes(arm)]
    pick, challenges = (passing[0] if passing else None), {}
    for arm in passing[1:]:
        m = runs.benchmarks(paired(runs.rows(pick), runs.rows(arm)), ('E1', 'size'))
        challenges[f'{arm}_vs_{pick}'] = dict(measures=m, replaces=beats(m))
        if beats(m): pick = arm
    return pick, challenges


gains_on = lambda m, names: {b: bool(m[b]['ratio_p95' if b == 'size' else 'diff_p95'] < 0) for b in names}    # the 5th percentile of the gain above 0
beats_incumbent = lambda m: bool(m['E1']['diff_p95'] < 0 or m['size']['ratio_p95'] < 0)


def compare91(out, epoch=60):
    """D91 stage A: d91_pool and d91_pool_nf against d91_ref (the adopted D90 setup trained with the same backend). No harm, and a gain
    (5th percentile above 0) on E2 at fire instances, E3 at neighbours-gone instances, E1 or size. d90_nbfate, the reference's PyTorch
    twin, is the backend reading: a no-harm bar it moves past either way is noisy, and an arm failing only such bars is inconclusive (am. 4)."""
    runs = Runs(out, epoch, also=dict(fire=('fire', 'max'), nbgone=('nbgone', 'max'), seeds=('seed', 'nunique')))
    result, noisy = dict(epoch=epoch, bars=BARS, reference='d91_ref', arms={}), []
    for arm in ('d90_nbfate', 'd91_pool', 'd91_pool_nf'):
        if not runs.has(arm): continue
        x = runs.against('d91_ref', arm)
        m = runs.measures('d91_ref', arm, x, order=('subsets', 'G1'))
        failed = harmed_bars(m)
        if arm == 'd90_nbfate':
            lower = {b: m[b]['ratio_p05' if b == 'size' else 'diff_p05'] for b in BAR_OF}
            noisy = sorted(b for b in BAR_OF if b in failed or lower[b] < -BAR_OF[b])
        gains = {b: bool(m[b]['diff_p95'] < 0) for b in ('E2_fire', 'E3_nbgone', 'E1', 'size')}
        status = 'pass' if not failed and any(gains.values()) else 'inconclusive' if failed and set(failed) <= set(noisy) and any(gains.values()) else 'fail'
        result['arms'][arm] = dict(measures=m, no_harm=not failed, failed_bars=failed, gains=gains, passes=status == 'pass', status=status,
                                   instances_both=int(len(x)), instances_reference=int(len(runs.rows('d91_ref'))))
    result['backend_reading'], result['inconclusive_bars'] = result['arms'].pop('d90_nbfate', None), noisy
    result['undecided'] = [arm for arm, r in result['arms'].items() if r['status'] == 'inconclusive']
    passing = [arm for arm, r in result['arms'].items() if r['passes']]
    if len(passing) == 2:                # both pass: pool, unless pool_nf beats it on a gain measure
        x = paired(runs.rows('d91_pool'), runs.rows('d91_pool_nf'))
        parts = {'E2_fire': x[(x.bench == 'E2') & (x.fire_a > 0)], 'E3_nbgone': x[(x.bench == 'E3') & (x.nbgone_a > 0)], 'E1': x[x.bench == 'E1'], 'size': x[x.bench == 'size']}
        result['pool_nf_vs_pool'] = {name: runs.boot(part) for name, part in parts.items()}
        result['adopt'] = 'd91_pool_nf' if any(v['diff_p95'] < 0 for v in result['pool_nf_vs_pool'].values()) else 'd91_pool'
    else: result['adopt'] = passing[0] if passing else None
    runs.write(result, 'd91_compare.json')


def compare92(out, reference, epoch=60):
    """D92: the growth laws against the adopted D91 run. No harm and a gain on E1 or size; the arms walked most constrained first, a
    `_yr` arm (it needs more inputs) after its twin (am. 3 / 5 / 8 / 10)."""
    assert reference, '--ref92 RUN (the adopted D91 run folder name under OUT, e.g. d91_pool)'
    runs, order = Runs(out, epoch), ('d92_crx', 'd92_crx_yr', 'd92_cr', 'd92_cft', 'd92_cftx', 'd92_cftx_yr', 'd92_cfc', 'd92_cfcx', 'd92_cfcx_yr')
    result = dict(epoch=epoch, bars=BARS, reference=reference, arms={})
    for arm in order:
        if not runs.has(arm): continue
        x = runs.against(reference, arm)
        m = runs.measures(reference, arm, x, order=('G1',))
        gains = {b: bool(m[b]['diff_p95'] < 0) for b in ('E1', 'size')}
        result['arms'][arm] = dict(size_by_distance=runs.size_by_distance(arm, x, 'reference'), growth=runs.growth_readings(arm), measures=m, no_harm=not harmed_bars(m), gains=gains,
                                   passes=bool(not harmed_bars(m) and any(gains.values())), instances_both=int(len(x)), instances_reference=int(len(runs.rows(reference))))
    result['adopt'], result['challenges'] = walk(runs, order, lambda arm: arm in result['arms'] and result['arms'][arm]['passes'], lambda m: bool(any(v['diff_p95'] < 0 for v in m.values())))
    runs.write(result, 'd92_compare.json')


def compare93(out, reference, arms=None, epoch=60, name=None):
    """D93: the arms (default d93_pp, d93_pred, d93_pp_pred; NAME@EPOCH gives an arm its own epoch, as D94 uses) against the reference on the
    D93 ruler (rows93: held and VAL plots). No harm, and a gain on E1 or size; walked in order. Readings: sharpness and width on the
    pre-debut slots of subplot-level trees (paired), the design check, the same measures on the held plots alone. An arm that passes while
    its P(exists) leaves the microplot range where the reference's does not is flagged and not adopted."""
    assert reference, '--ref93 RUN (the reference run folder name under OUT)'
    spec = [x.split('@') for x in (arms or 'd93_pp,d93_pred,d93_pp_pred').split(',')]
    order, epochs = tuple(x[0] for x in spec), {x[0]: int(x[1]) if len(x) > 1 else epoch for x in spec} | {reference: epoch}
    runs = Runs(out, epoch, rows='rows93', also=dict(val=('val', 'first')), epochs=epochs)
    design = lambda arm: pd.read_parquet(runs.path(arm, 'design93'))
    ruler = lambda arm: json.load(open(runs.path(arm, 'ruler93', 'json')))
    reference_design, reference_check = design(reference), ruler(reference)['design']
    result = dict(epoch=epoch, arm_epochs={arm: epochs[arm] for arm in order}, bars=BARS, reference=reference, reference_design=reference_check,
                  reference_bound_k100=ruler(reference).get('bound_k100'), arms={})
    for arm in order:
        if not runs.has(arm): continue
        x = runs.against(reference, arm)
        m = runs.measures(reference, arm, x, order=('G1',))
        gains = gains_on(m, ('E1', 'size'))
        slots, check = reference_design.merge(design(arm), on=VISIT, suffixes=('_a', '_b')), ruler(arm)['design']
        readings = {c: runs.boot(slots.rename(columns={f'{c}_a': 'la', f'{c}_b': 'lb'})[['plot_key', 'la', 'lb']].dropna()) for c in ('sharp', 'width')}
        left = sorted(lag for lag, v in check['by_lag'].items() if v.get('inside') is False and reference_check['by_lag'].get(lag, {}).get('inside') is True)
        held_only = runs.benchmarks(x[~x.val_a.astype(bool)])                   # the VAL plots served earlier design choices
        result['arms'][arm] = dict(measures=m, measures_held_plots_only=held_only, bound_k100=ruler(arm).get('bound_k100'), no_harm=not harmed_bars(m), gains=gains,
                                   passes=bool(not harmed_bars(m) and any(gains.values())), readings=readings, design=check, leaves_microplot_range=left,
                                   instances_both=int(len(x)), instances_reference=int(len(runs.rows(reference))))
    passed = lambda arm: arm in result['arms'] and result['arms'][arm]['passes']
    result['flagged'] = [arm for arm in order if passed(arm) and result['arms'][arm]['leaves_microplot_range']]
    result['adopt'], result['challenges'] = walk(runs, order, lambda arm: passed(arm) and not result['arms'][arm]['leaves_microplot_range'], beats_incumbent)
    runs.write(result, name or 'd93_compare.json')


def shown_difference(seed_0, seed_1, averaged, low, high, spread):
    """D107: a difference is shown when the two seed-by-seed differences agree in sign, the averaged one is larger in size than what two
    trainings of one setup differ by (spread), and its interval excludes 0"""
    return bool(seed_0 * seed_1 > 0 and abs(averaged) > spread and (low > 0 or high < 0))


def compare107(out, bases, arms, epoch=60, name=None):
    """D107: an arm trained twice (seed 0, seed 1) against the base trained twice, on the D93 ruler (rows93: held and VAL plots). For each
    of E1, E2, E3 (Brier), the size error (a ratio) and G1 (yr): the two seed-by-seed differences, the averaged difference (the mean of
    the arm's two less the mean of the base's two, instance by instance, plot bootstrap) and the spread (the larger of what the base's two
    and the arm's two differ by). Harm: a worsening that is shown and whose averaged 95th percentile is above the D91 bar. Gain: an
    improvement that is shown on E1 or the size error. bases, arms: 'SEED0,SEED1' run folder names."""
    bases, arms = (bases or '').split(','), (arms or '').split(',')
    assert len(bases) == 2 and len(arms) == 2 and all(bases + arms) and len(set(bases + arms)) == 4, '--bases BASE,BASE_S1 --arms ARM,ARM_S1 (seed 0 then seed 1 of each, four different runs)'
    runs = Runs(out, epoch, rows='rows93', also=dict(val=('val', 'first')))
    missing = [run for run in bases + arms if not runs.has(run)]
    assert not missing, f'not rescored on the D93 ruler (rows93_e{epoch}.parquet): {missing}'
    measure = lambda a, b: runs.measures(a, b, runs.against(a, b), order=('G1',))
    by_seed, spread_base, spread_arm = [measure(bases[seed], arms[seed]) for seed in (0, 1)], measure(bases[0], bases[1]), measure(arms[0], arms[1])

    def mean_of_two(pair, rows_of, on):
        """the mean loss of the two runs at the instances both score"""
        x = rows_of(pair[0])[on + ['loss']].merge(rows_of(pair[1])[on + ['loss']], on=on, suffixes=('_0', '_1'), validate='one_to_one')
        return x.assign(loss=(x.loss_0 + x.loss_1) / 2)[on + ['loss']]
    x = paired(mean_of_two(bases, runs.rows, INSTANCE), mean_of_two(arms, runs.rows, INSTANCE))
    assert len(x) >= 0.995 * len(runs.rows(bases[0])), f'only {len(x)} of the base\'s {len(runs.rows(bases[0]))} instances are scored by all four runs'
    averaged = runs.benchmarks(x)
    averaged['G1'] = runs.boot(paired(mean_of_two(bases, runs.ages, VISIT), mean_of_two(arms, runs.ages, VISIT), VISIT))
    readings = {}
    for b in BAR_OF:
        key = 'ratio' if b == 'size' else 'diff'
        r = dict(unit='ratio' if b == 'size' else 'Brier' if b != 'G1' else 'yr', seed_0=by_seed[0][b][key], seed_1=by_seed[1][b][key], averaged=averaged[b][key],
                 averaged_p05=averaged[b][key + '_p05'], averaged_p95=averaged[b][key + '_p95'], spread_base=abs(spread_base[b][key]), spread_arm=abs(spread_arm[b][key]), bar=BAR_OF[b])
        r['spread'] = max(r['spread_base'], r['spread_arm'])
        r['shown'] = shown_difference(r['seed_0'], r['seed_1'], r['averaged'], r['averaged_p05'], r['averaged_p95'], r['spread'])
        r['worse'], r['better'] = bool(r['shown'] and r['averaged'] > 0), bool(r['shown'] and r['averaged'] < 0)
        r['harm'] = bool(r['worse'] and r['averaged_p95'] > r['bar'])
        readings[b] = r
    harm, gains = sorted(b for b in BAR_OF if readings[b]['harm']), sorted(b for b in ('E1', 'size') if readings[b]['better'])
    verdict = 'not_adopted' if harm else 'adopt' if gains else 'no_gain'
    result = dict(epoch=epoch, bars=BARS, bases=bases, arm_runs=arms, readings=readings, harm=harm, gains=gains, verdict=verdict, adopt=arms[0] if verdict == 'adopt' else bases[0],
                  note='a harm or a gain smaller than the spread cannot be shown with two trainings a side (D107); an adoption is a separate decision',
                  seed_by_seed=by_seed, averaged=averaged, base_seed_1_against_seed_0=spread_base, arm_seed_1_against_seed_0=spread_arm,
                  instances_all_four=int(len(x)), instances_base=int(len(runs.rows(bases[0]))))
    runs.write(result, name or 'd107_compare.json')


APART_FALL = 0.25      # D93 am. 8: nats per tree the monitor bound at the last epoch may be under its own largest value


def training_state(folder, epoch=60):
    """D93 am. 8, rule 1: has the training in `folder` (a run's fold folder) come apart? From its own files: curve.json (the bound on the
    monitor plots, which the run never fits) and the epoch lines of run.log (the loss). `came_apart`: a loss or a monitor bound that is
    not finite at any epoch, or, trained to `epoch`, the monitor bound there more than APART_FALL under its largest value. `held`:
    trained to `epoch` (the model of that epoch is saved) and neither. `unfinished`: not trained to `epoch` and nothing not finite so far
    (no reading yet). `absent`: no run.log."""
    if not os.path.exists(f'{folder}/run.log'): return dict(state='absent')
    finite = lambda x: isinstance(x, (int, float)) and x == x and abs(x) != float('inf')
    losses = []
    for line in open(f'{folder}/run.log', errors='replace'):
        if line.startswith('{"epoch"') and '"loss"' in line:
            try: record = json.loads(line[:line.rindex('}') + 1])
            except ValueError: continue
            losses.append((record['epoch'] + 1, record['loss']))
    curve = [(c['epoch'], c['monitor_bound']) for c in json.load(open(f'{folder}/curve.json'))] if os.path.exists(f'{folder}/curve.json') else []
    not_finite = sorted({e for e, x in losses if not finite(x)} | {e for e, x in curve if not finite(x)})
    good = [(e, x) for e, x in curve if finite(x)]
    result = dict(epochs_logged=max((e for e, _ in losses), default=0), not_finite_epochs=not_finite, finished=os.path.exists(f'{folder}/model_e{epoch}.pt'))
    if good:
        largest_epoch, largest = max(good, key=lambda p: (p[1], -p[0]))
        result.update(largest=largest, largest_epoch=largest_epoch, last=good[-1][1], last_epoch=good[-1][0], fall=largest - good[-1][1])
    if not_finite: return dict(result, state='came_apart', why=f'not finite at epoch {not_finite[0]}')
    if not result['finished']: return dict(result, state='unfinished')
    assert good and good[-1][0] == epoch, f'{folder}: trained to epoch {epoch}, and curve.json has no monitor bound at that epoch'
    if result['fall'] > APART_FALL: return dict(result, state='came_apart', why=f'the monitor bound at epoch {epoch} is {result["fall"]:.3f} under its largest value (epoch {largest_epoch}); the bar is {APART_FALL}')
    return dict(result, state='held')


def came_apart(out, arms, epoch=60, name=None, fold='f0_age1'):
    """D93 am. 8, the rule for an arm trained up to twice (run folders ARM and ARM_s1): what comes next for each arm.
    `not_adopted`: a training of it came apart (rule 1 at seed 0: no second training; rule 2 at seed 1). `train_seed_0` / `train_seed_1`:
    that training is not there or not finished. `compare107`: both held, D107's rule decides. arms: 'ARM,ARM,..'"""
    arms = [arm for arm in (arms or '').split(',') if arm]
    assert arms and len(set(arms)) == len(arms) and not any(arm.endswith('_s1') for arm in arms), '--apart --arms ARM[,ARM..]: the seed-0 run folders (ARM_s1 is read beside each)'
    result = dict(epoch=epoch, fall_bar=APART_FALL, arms={})
    for arm in arms:
        seeds = [training_state(f'{out}/{run}/{fold}', epoch) for run in (arm, arm + '_s1')]
        states = [s['state'] for s in seeds]
        following = ('not_adopted' if 'came_apart' in states else 'train_seed_0' if states[0] != 'held' else 'train_seed_1' if states[1] != 'held' else 'compare107')
        result['arms'][arm] = dict(seed_0=seeds[0], seed_1=seeds[1], next=following,
                                   **({'verdict': 'not_adopted', 'why': f'the training with seed {states.index("came_apart")} came apart: ' + seeds[states.index('came_apart')]['why']} if following == 'not_adopted' else {}))
    json.dump(result, open(f'{out}/{name or "d93_remedy_apart_compare.json"}', 'w'), indent=1, default=float)
    print(json.dumps(result, indent=1, default=float))
    return result


def compare95(out, base, epoch=60):
    """D95: the constrained forms crp, cfp, cre, cfe against the base and control (d92_cft). No harm is the bar (a gain is not required:
    the constraint is the aim); walked in that order; none without harm: the base stays. `winner` is the run D94 goes on with."""
    assert base, '--ref95 RUN (the base run folder name under OUT, d92_cft)'
    runs, order = Runs(out, epoch), ('d95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe')
    result = dict(epoch=epoch, bars=BARS, base=base, arms={})
    for arm in order:
        if not runs.has(arm): continue
        x = runs.against(base, arm, 'base')
        m = runs.measures(base, arm, x)
        harmed = harmed_bars(m)
        result['arms'][arm] = dict(no_harm=not harmed, passes=not harmed, harmed_bars=harmed, gains=gains_on(m, ('E1', 'size')), measures=m, size_by_distance=runs.size_by_distance(arm, x, 'base'),
                                   growth=runs.growth_readings(arm), instances_both=int(len(x)), instances_base=int(len(runs.rows(base))))
    winner, challenges = walk(runs, order, lambda arm: arm in result['arms'] and result['arms'][arm]['no_harm'], beats_incumbent)
    result['winner'], result['challenges'] = winner or base, challenges
    result['adopt'] = result['winner']                # the key the watcher and the bundle read
    runs.write(result, 'd95_compare.json')


def _controlled_arm(runs, arm, control, others):
    """one arm of D96 - D98 against its control -> the paired instances, the measures, the no-harm bars it misses, and (reported) its
    differences against the other runs"""
    assert runs.has(control), f'{arm}: its control {control} is not rescored (rows91_e{runs.epoch}.parquet)'
    x = runs.against(control, arm, 'control')
    m = runs.measures(control, arm, x)
    return x, m, harmed_bars(m), runs.others(arm, others)


def compare96(out, control_cr=None, control_cf=None, epoch=60):
    """D96: d96_crd against d92_cr and d96_cfd against d92_cft: no harm, and the handle bar (the posterior share of disturbed intervals
    among those with no recorded event at most HANDLE_BAR). An arm that meets both goes on; both: the lower size error (paired; cfd if the
    interval includes 0). An arm that meets the handle bar but not the accuracy bars is `undecided`: the cost is the finding."""
    runs, controls = Runs(out, epoch), {'d96_crd': control_cr or 'd92_cr', 'd96_cfd': control_cf or 'd92_cft'}
    result = dict(epoch=epoch, bars=BARS, handle_bar=HANDLE_BAR, controls=controls, arms={})
    for arm, control in controls.items():
        if not runs.has(arm): continue
        x, m, harmed, against = _controlled_arm(runs, arm, control, [o for o in ('d92_cft', 'd92_cr', 'd95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe') if o != control])
        handle = runs.readings(arm).get('handle')
        assert handle is not None, f'{arm}: its rescoring carries no handle readings (rescore it with this code)'
        holds, no_harm = bool(handle['handle_ok']), not harmed
        result['arms'][arm] = dict(control=control, no_harm=no_harm, harmed_bars=harmed, handle_ok=holds, quiet_on_share=handle['quiet_on_share'], passes=no_harm and holds,
                                   status='pass' if no_harm and holds else 'handle holds, accuracy bars not met' if holds else 'handle bar not met', measures=m, against=against,
                                   size_by_distance=runs.size_by_distance(arm, x, 'control'), growth=runs.growth_readings(arm), handle=handle,
                                   instances_both=int(len(x)), instances_control=int(len(runs.rows(control))))
    passing = [arm for arm, r in result['arms'].items() if r['passes']]
    result['winner'] = passing[0] if len(passing) == 1 else None
    if len(passing) == 2:
        result['crd_against_cfd_size'] = runs.size('d96_cfd', 'd96_crd')
        result['winner'] = 'd96_crd' if result['crd_against_cfd_size']['ratio_p95'] < 0 else 'd96_cfd'
    result['adopt'], result['undecided'] = result['winner'], [arm for arm, r in result['arms'].items() if r['handle_ok'] and not r['no_harm']]
    runs.write(result, 'd96_compare.json')


D97_ARMS = dict(d97_csk='cr', d97_crk='cr', d97_cfk='cf', d97_csa='cr', d97_cra='cr', d97_cfa='cf')     # arm -> its control's family; the three with the trigger first


def compare97(out, control_cr=None, control_cf=None, epoch=60):
    """D97: the forms with one ceiling per tree, each against the free control of its family (d92_cr: csk, crk, csa, cra; d92_cft: cfk,
    cfa): no harm and, with the trigger, the handle bar. Among the arms that meet their bars: one with the trigger before one without,
    then the lowest size error. Against D96's winner, if there is one: the lower size error, the D97 arm if the paired interval includes 0.
    An arm with the trigger that meets the handle bar but not the accuracy bars is `undecided`."""
    runs, control_of = Runs(out, epoch), dict(cr=control_cr or 'd92_cr', cf=control_cf or 'd92_cft')
    result = dict(epoch=epoch, bars=BARS, handle_bar=HANDLE_BAR, controls={arm: control_of[family] for arm, family in D97_ARMS.items()}, arms={})
    for arm, family in D97_ARMS.items():
        if not runs.has(arm): continue
        control, trigger = control_of[family], arm[-1] == 'k'
        x, m, harmed, against = _controlled_arm(runs, arm, control, [o for o in ('d92_cft', 'd92_cr', 'd95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe', 'd96_crd', 'd96_cfd') if o != control])
        handle, ceiling = runs.readings(arm).get('handle'), runs.readings(arm).get('ceiling')
        assert ceiling is not None and (handle is not None or not trigger), f'{arm}: its rescoring lacks the ceiling or the handle readings (rescore it with this code)'
        holds, no_harm = (bool(handle['handle_ok']) if trigger else None), not harmed
        passes = no_harm and (holds is not False)
        result['arms'][arm] = dict(control=control, trigger=trigger, no_harm=no_harm, harmed_bars=harmed, handle_ok=holds, quiet_on_share=handle['quiet_on_share'] if trigger else None, passes=passes,
                                   status='pass' if passes else 'accuracy bars not met' if not trigger else 'handle holds, accuracy bars not met' if holds else 'handle bar not met',
                                   measures=m, against=against, size_error=m['size']['arm'], size_by_distance=runs.size_by_distance(arm, x, 'control'), growth=runs.growth_readings(arm),
                                   handle=handle, ceiling=ceiling, instances_both=int(len(x)), instances_control=int(len(runs.rows(control))))
    passing = [arm for arm, r in result['arms'].items() if r['passes']]
    pool = [arm for arm in passing if result['arms'][arm]['trigger']] or passing
    result['passing'] = passing
    result['winner97'] = result['winner'] = min(pool, key=lambda arm: result['arms'][arm]['size_error']) if pool else None
    result['paired_size_among_passing'] = {f'{b}_against_{a}': runs.size(a, b) for i, a in enumerate(pool) for b in pool[i + 1:]}
    d96 = f'{out}/d96_compare.json'
    d96_winner = json.load(open(d96)).get('winner') if os.path.exists(d96) else None
    if d96_winner and runs.has(d96_winner):
        if result['winner97'] is None: result['winner'] = d96_winner
        else:
            result['against_d96_winner'] = dict(d96=d96_winner, size=runs.size(d96_winner, result['winner97']))
            if result['against_d96_winner']['size']['ratio_p05'] > 0: result['winner'] = d96_winner
    result['adopt'], result['undecided'] = result['winner'], [arm for arm, r in result['arms'].items() if r['trigger'] and r['handle_ok'] and not r['no_harm']]
    runs.write(result, 'd97_compare.json')


def compare98(out, control=None, epoch=60):
    """D98: d98_hir and d98_hic against the control (d92_cft): no harm. An arm that meets the bars goes on; both: hir, the simpler, unless
    hic is clearly lower on size (paired). An arm that misses only the size bar is `undecided` with its cost."""
    runs, control = Runs(out, epoch), control or 'd92_cft'
    assert runs.has(control), f'the control {control} is not rescored (rows91_e{epoch}.parquet)'
    result = dict(epoch=epoch, bars=BARS, control=control, arms={})
    for arm in ('d98_hir', 'd98_hic'):
        if not runs.has(arm): continue
        x, m, harmed, against = _controlled_arm(runs, arm, control, ('d92_cr', 'd95_crp', 'd95_cre', 'd96_crd', 'd97_csa', 'd97_cra', 'd97_cfa', 'd97_csk', 'd97_crk', 'd97_cfk'))
        prior = runs.readings(arm).get('prior')
        assert prior is not None, f'{arm}: its rescoring lacks the prior readings (rescore it with this code)'
        result['arms'][arm] = dict(no_harm=not harmed, passes=not harmed, harmed_bars=harmed, status='pass' if not harmed else 'size bar only' if harmed == ['size'] else 'accuracy bars not met',
                                   measures=m, against=against, size_error=m['size']['arm'], size_cost=m['size']['ratio'], size_by_distance=runs.size_by_distance(arm, x, 'control'), prior=prior,
                                   instances_both=int(len(x)), instances_control=int(len(runs.rows(control))))
    passing = [arm for arm, r in result['arms'].items() if r['passes']]
    result['passing'], result['winner'] = passing, passing[0] if passing else None
    if len(passing) == 2:
        result['hic_against_hir_size'] = runs.size('d98_hir', 'd98_hic')
        result['winner'] = 'd98_hic' if result['hic_against_hir_size']['ratio_p95'] < 0 else 'd98_hir'
    result['adopt'], result['undecided'] = result['winner'], [arm for arm, r in result['arms'].items() if r['harmed_bars'] == ['size']]
    runs.write(result, 'd98_compare.json')


def compare103(out, base=None, epoch=60, arm=None, reference='d92_cr'):
    """D103: the forms trm, tra (am. 1) and trb (am. 2); arm: the run read (the latest of d103_trb, d103_tra, d103_trm that is rescored).
    From out/d102_compare.json (the forecasting test, read with `reference` as its paired run): T1 (carries the
    tree forward), T2 (forecasts as the open reference) and F against the reference run. From the D91 ruler against the base: E1, E2, E3
    and G1 are bars, size is reported (D102). From out/<arm>_turn.json (the first run's: out/d103_turn.json): is the run a clean reading
    (D101 G1)? `adopt`: the arm if T1 is met, F is below the reference's, the reading is clean and no accuracy bar is missed; else the
    base. Written to out/<arm>_compare.json (the first run's: out/d103_compare.json)."""
    runs, base = Runs(out, epoch), base or 'd92_cft'
    arm = arm or next((run for run in ('d103_trb', 'd103_tra') if runs.has(run)), 'd103_trm')
    assert runs.has(base) and runs.has(arm), f'{base} and {arm} must be rescored (rows91_e{epoch}.parquet)'
    x = runs.against(base, arm, 'control')
    has_ages = os.path.exists(runs.path(arm, 'g1'))                        # a copy made for a reading (d103_tra0) has no age rows of its own: G1 is then not read
    m = runs.measures(base, arm, x, order=('G1', 'subsets') if has_ages else ('subsets',))
    harmed, against = harmed_bars(m), runs.others(arm, tuple(run for run in (reference, 'd103_trm', 'd103_tra') if run != arm))
    forecast = json.load(open(f'{out}/d102_compare.json' if epoch == 60 else f'{out}/d102_e{epoch}_compare.json'))
    assert forecast['reference'] == reference and arm in forecast['runs'] and reference in forecast['runs'], f'out/d102_compare.json must hold {arm} and be read against {reference} (--compare102 --ref102 {reference})'
    entry, turn = forecast['runs'][arm], f'{out}/{arm}_turn.json'
    if not os.path.exists(turn) and arm == 'd103_trm': turn = f'{out}/d103_turn.json'
    clean = json.load(open(turn))['clean'].get(arm) if os.path.exists(turn) else None
    rate = runs.readings(arm).get('rate')
    assert rate is not None, f'{arm}: its rescoring lacks the form\'s readings (rescore it with this code)'
    result = dict(epoch=epoch, bars=BARS, base=base, arm=arm, reference=reference, clean=clean, g1_read=has_ages, measures=m, against=against, accuracy_bars_missed=[b for b in harmed if b != 'size'],
                  size_error=m['size']['arm'], size_cost=m['size']['ratio'], size_by_distance=runs.size_by_distance(arm, x, 'base'), instances_both=int(len(x)), lines_F=forecast['lines_F'], rate=rate)
    if 'not_scoreable' in entry: result.update(forecast=entry, T1=None, T2=None, below_reference=None)
    else:
        one = entry['hide_1']
        result.update(forecast={hide: {k: v for k, v in e.items() if not k.startswith('by_')} for hide, e in entry.items()}, by_visible=one['by_visible'],
                      T1=one['carries_the_tree'], T2=one['as_the_open_reference'], below_reference=bool(one['against_run']['diff_p95'] < 0),
                      reference_F=forecast['runs'][reference]['hide_1']['F'])
    met = bool(result['T1'] and result['below_reference'] and clean and clean.get('clean') and not result['accuracy_bars_missed'])
    result['adopt'] = arm if met else base
    result['why'] = [text for text, missed in ((f'T1 is not met', not result['T1']), (f'F is not below {reference}', not result['below_reference']), ('the run is not a clean reading', not (clean and clean.get('clean'))),
                                              (f'accuracy bars missed against {base}: {result["accuracy_bars_missed"]}', bool(result['accuracy_bars_missed']))) if missed]
    runs.write(result, 'd103_compare.json' if arm == 'd103_trm' else f'{arm}_compare.json')


def compare101(out, base=None, epoch=60):
    """D101: the runs with the proposal in the prior's coordinates and smooth variance limits (d101b_*: the corrected switch of am. 2).
    G2: d101b_cft (the control rebuilt) against the base (d92_cft): no harm. G3: d101b_hir and d101b_hic against d101b_cft, with D98's bars
    and D98's rule for the winner. `clean` (G1) is what nimiwae98_turn.py read from every checkpoint (out/d101_turn.json). `adopt`: the
    winner; else d101b_cft if it is without harm; else the base."""
    runs, base, control = Runs(out, epoch), base or 'd92_cft', 'd101b_cft'      # d101b: the runs of the corrected switch (am. 2); out/d101_cft is the failed first run
    assert runs.has(base), f'the base {base} is not rescored (rows91_e{epoch}.parquet)'
    assert runs.has(control), f'{control} is not rescored: the arms are read against it, and it against {base}'
    turn = f'{out}/d101_turn.json'
    result = dict(epoch=epoch, bars=BARS, base=base, control=control, clean=json.load(open(turn))['clean'] if os.path.exists(turn) else None, arms={})
    x, m, harmed, against = _controlled_arm(runs, control, base, ())
    result['control_against_base'] = dict(no_harm=not harmed, harmed_bars=harmed, measures=m, size_error=m['size']['arm'], size_cost=m['size']['ratio'],
                                          size_by_distance=runs.size_by_distance(control, x, 'base'), instances_both=int(len(x)))
    for arm in ('d101b_hir', 'd101b_hic'):
        if not runs.has(arm): continue
        x, m, harmed, against = _controlled_arm(runs, arm, control, (base, 'd98_hir', 'd98_hic'))
        prior = runs.readings(arm).get('prior')
        assert prior is not None, f'{arm}: its rescoring lacks the prior readings (rescore it with this code)'
        result['arms'][arm] = dict(no_harm=not harmed, passes=not harmed, harmed_bars=harmed, status='pass' if not harmed else 'size bar only' if harmed == ['size'] else 'accuracy bars not met',
                                   measures=m, against=against, size_error=m['size']['arm'], size_cost=m['size']['ratio'], size_by_distance=runs.size_by_distance(arm, x, 'control'), prior=prior,
                                   instances_both=int(len(x)), instances_control=int(len(runs.rows(control))))
    passing = [arm for arm, r in result['arms'].items() if r['passes']]
    result['passing'], result['winner'] = passing, passing[0] if passing else None
    if len(passing) == 2:
        result['hic_against_hir_size'] = runs.size('d101b_hir', 'd101b_hic')
        result['winner'] = 'd101b_hic' if result['hic_against_hir_size']['ratio_p95'] < 0 else 'd101b_hir'
    result['undecided'] = [arm for arm, r in result['arms'].items() if r['harmed_bars'] == ['size']]
    result['adopt'] = result['winner'] or (control if not result['control_against_base']['harmed_bars'] else base)
    if result['control_against_base']['harmed_bars']: result['control_harmed'] = 'd101b_cft misses a no-harm bar against the base: a decision is needed before the arms are read (G2)'
    runs.write(result, 'd101_compare.json')



def compare104(out, base=None, epoch=60):
    """D104: d104_cft (the adopted setup with the climate at the plot beside the ecoregion's) against the base (d92_cft) on the D91 ruler.
    R1: no harm. R2: a gain, the 95th percentile of arm - base below 0 on E1, E2, E3 or the size error. R3, reported: the forecasting test
    (out/d104_forecast.json, made by --compare102 --cmp-name d104_forecast.json with the base as its reference). R4: a clean reading
    (out/d104_turn.json, D101's bar G1). `verdict`: 'adopt' (R1, a gain and a clean reading), 'no_gain' (R1 and no gain: the ecoregion's
    climate is enough for this model), else 'not_adopted'; `adopt`: the run that goes on. One training against one training: the plot
    bootstrap does not hold what two trainings differ by. `seed_spread`, where the arm's second seed (d104_cft_s1) is rescored: the
    second against the first, and whether each of the arm's differences from the base is larger than that."""
    runs, base, arm, second = Runs(out, epoch), base or 'd92_cft', 'd104_cft', 'd104_cft_s1'
    assert runs.has(base) and runs.has(arm), f'{base} and {arm} must be rescored (rows91_e{epoch}.parquet)'
    x = runs.against(base, arm, 'base')
    m = runs.measures(base, arm, x)
    harmed, gains = harmed_bars(m), gains_on(m, BENCHMARKS)
    turn, forecast = f'{out}/d104_turn.json', f'{out}/d104_forecast.json'
    clean = json.load(open(turn))['clean'].get(arm) if os.path.exists(turn) else None
    result = dict(epoch=epoch, bars=BARS, base=base, arm=arm, no_harm=not harmed, harmed_bars=harmed, gains=gains, gain=bool(any(gains.values())), clean=clean, measures=m,
                  size_error=m['size']['arm'], size_cost=m['size']['ratio'], size_by_distance=runs.size_by_distance(arm, x, 'base'),
                  instances_both=int(len(x)), instances_base=int(len(runs.rows(base))))
    if os.path.exists(forecast):                                        # R3
        read = json.load(open(forecast))
        if read['reference'] == base and base in read['runs'] and arm in read['runs'] and 'not_scoreable' not in read['runs'][arm] and 'not_scoreable' not in read['runs'][base]:
            one = read['runs'][arm]['hide_1']
            result['forecast'] = dict(lines_F=read['lines_F']['hide_1'], base_F=read['runs'][base]['hide_1']['F'], arm_F=one['F'], arm_against_base=one['against_run'],
                                      arm_against_lines={line: one['against'][line] for line in ('b2', 'b3')}, carries_the_tree=one['carries_the_tree'])
    if runs.has(second):                                                # what two trainings of one setup differ by
        spread = runs.measures(arm, second, runs.against(arm, second, 'first seed'))
        size = lambda measure, b: abs(measure[b]['ratio' if b == 'size' else 'diff'])
        result['seed_spread'] = dict(second=second, second_against_first=spread, second_against_base=runs.measures(base, second, runs.against(base, second, 'base')),
                                     arm_differs_by_more={b: bool(size(m, b) > size(spread, b)) for b in BAR_OF if b in m and b in spread})
    is_clean = bool(clean and clean.get('clean'))
    result['verdict'] = 'adopt' if not harmed and result['gain'] and is_clean else 'no_gain' if not harmed and not result['gain'] else 'not_adopted'
    result['adopt'] = arm if result['verdict'] == 'adopt' else base
    result['why'] = [text for text, said in ((f'no-harm bars missed against {base}: {harmed}', bool(harmed)), ('no gain on E1, E2, E3 or the size error', not result['gain']),
                                             ('the run is not a clean reading' if clean else 'no checkpoint readings (out/d104_turn.json)', not is_clean)) if said]
    result['note'] = 'one training against one training: accepting a gain is a separate decision; the second seed (D104_SEED=1) measures what two trainings differ by'
    runs.write(result, 'd104_compare.json')
