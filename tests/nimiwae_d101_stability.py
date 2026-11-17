"""D101 bar B5 (am. 2): does training with the switch stay stable at the full learning rate? A long small training on DATA's fit plots,
three arms on the same trees and seed, each in its own process: the model of before, the switch as corrected (z = prior mean + prior sd x u
with its gradient), and the switch as it was shipped (the prior held fixed inside the proposal; reported, not a bar).
  cft, 1,024 trees, batch 64, K 8, EPOCHS epochs of 16 steps, warm-up 5 % of the steps.
  bar: from epoch 100 on the corrected arm's loss is at no reported epoch more than 1.5 above the model of before, at the last epoch at
       most that + 0.5, and its loss at the last epoch is below its loss at epoch 100.
  --seeds 0,1,2: the bar is on the first seed; the others (the model of before and the corrected switch only) give the spread between seeds
  as a reading. Finished runs in FOLDER are kept.
  python -I tests/nimiwae_d101_stability.py DATA REPO [--epochs 400] [--seeds 0] [--out FOLDER]"""
import json, os, subprocess, sys, tempfile, time
ARMS = {'before': 'the model of before', 'corrected': 'the switch, corrected', 'shipped': 'the switch as shipped (the prior held fixed)'}


def child(data, repo, arm, epochs, seed):
    sys.path.insert(0, repo)
    import jax, pandas as pd
    from nimiwae import records
    from nimiwae.constants import TREE_KEY
    from nimiwae.jax import model as jax_model, train as trainer
    if arm == 'shipped':                                       # the frame without its gradient, in the draw and in the fixed density: what commit 98e3454 did
        held = lambda frame: None if frame is None else tuple(jax.lax.stop_gradient(part) for part in frame)
        draw, density = jax_model.TreeModel.sample_latent, jax_model.TreeModel.log_q_fixed
        jax_model.TreeModel.sample_latent = lambda self, mean, log_var, tree_state, noise, frame=None: draw(self, mean, log_var, tree_state, noise, held(frame))
        jax_model.TreeModel.log_q_fixed = lambda self, z, mean, log_var, tree_state, frame=None: density(self, z, mean, log_var, tree_state, held(frame))
    visit = TREE_KEY + ['invyr']
    rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
    rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
    records.set_record_table(rows)
    def log(line):
        if isinstance(line, str) and line.startswith('{"epoch"'):
            r = json.loads(line[:line.rindex('}') + 1])
            if (r['epoch'] + 1) % 10 == 0: print('EPOCH ' + json.dumps(dict(epoch=r['epoch'] + 1, loss=r['loss'], ess=r['ess_last_batch'], sd_dia=r['sd_disc'])), flush=True)
    trainer.train(rows, epochs=epochs, k=8, bs=64, max_trees=1024, seed=seed, threads=1, age=True, q='flow', d74=True, d76=True, frame=dict(d90=True, pool=True, nohand=True), growth='cft',
                  d101=arm != 'before', log=log)
    print('FINISHED', flush=True)


def main():
    arguments = sys.argv[1:]
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, repo, epochs = arguments[0], arguments[1], int(option('--epochs', 400))
    if '--child' in arguments: return child(data, repo, option('--child', None), epochs, int(option('--seed', 0)))
    seeds = [int(x) for x in option('--seeds', '0').split(',')]
    out = option('--out', None) or tempfile.mkdtemp()
    os.makedirs(out, exist_ok=True)
    finished = lambda path: os.path.exists(path) and 'FINISHED' in open(path).read()
    wanted = [(arm, seed) for seed in seeds for arm in ARMS if seed == seeds[0] or arm != 'shipped']          # the shipped form on the first seed only
    running = {(arm, seed): subprocess.Popen([sys.executable, '-I', os.path.abspath(__file__), data, repo, '--child', arm, '--epochs', str(epochs), '--seed', str(seed)],
                                             stdout=open(f'{out}/{arm}_s{seed}.log', 'w'), stderr=subprocess.STDOUT, env=dict(os.environ, JAX_COMPILATION_CACHE_DIR=f'{out}/cache_{arm}'))
               for arm, seed in wanted if not finished(f'{out}/{arm}_s{seed}.log')}                            # a finished run of an earlier call is kept
    codes = {key: process.wait() for key, process in running.items()}
    by_seed, bad = {}, 0
    for arm, seed in wanted:
        text = open(f'{out}/{arm}_s{seed}.log').read()
        assert codes.get((arm, seed), 0) == 0 and 'Traceback' not in text and 'FINISHED' in text, f'the arm {arm}, seed {seed} FAILED:\n{text[-2500:]}'
        by_seed[arm, seed] = {r['epoch']: r for r in (json.loads(line[6:]) for line in text.splitlines() if line.startswith('EPOCH '))}
    series = {arm: by_seed[arm, seeds[0]] for arm in ARMS}                                                     # the bar is on the first seed, as registered
    shown = [e for e in sorted(series['before']) if e % 50 == 0 or e == 10]
    print(f'{"loss at epoch":46s}' + ''.join(f'{e:8d}' for e in shown))
    for arm, label in ARMS.items(): print(f'{label:46s}' + ''.join(f'{series[arm][e]["loss"]:+8.2f}' for e in shown))
    print(f'{"effective draws of 8":46s}')
    for arm, label in ARMS.items(): print(f'{label:46s}' + ''.join(f'{series[arm][e]["ess"]:8.1f}' for e in shown))
    before, corrected, last = series['before'], series['corrected'], max(series['before'])
    late = [e for e in sorted(before) if e >= 100]
    worst = max(corrected[e]['loss'] - before[e]['loss'] for e in late)
    for label, ok, detail in (('from epoch 100 on never more than 1.5 above the model of before', worst <= 1.5, f'largest excess {worst:+.2f}'),
                              (f'at epoch {last} at most the model of before + 0.5', corrected[last]['loss'] <= before[last]['loss'] + 0.5, f'{corrected[last]["loss"]:+.2f} against {before[last]["loss"]:+.2f}'),
                              (f'its loss at epoch {last} below its loss at epoch 100', corrected[last]['loss'] < corrected[100]['loss'], f'{corrected[100]["loss"]:+.2f} -> {corrected[last]["loss"]:+.2f}')):
        bad += not ok
        print(('PASS ' if ok else 'FAIL ') + 'B5, the switch corrected: ' + label + ': ' + detail)
    shipped = series['shipped']
    print(f'reading, the switch as shipped: largest excess over the model of before from epoch 100 on {max(shipped[e]["loss"] - before[e]["loss"] for e in late):+.2f}; at epoch {last} {shipped[last]["loss"]:+.2f}')
    if len(seeds) > 1:                                                                                         # a reading: is the gap inside the spread between seeds?
        for e in (100, 200, 300, last):
            a, b = [by_seed['before', seed][e]['loss'] for seed in seeds], [by_seed['corrected', seed][e]['loss'] for seed in seeds]
            print(f'reading, seeds {seeds} at epoch {e}: the model of before ' + ' '.join(f'{x:+.2f}' for x in a) + f' (range {max(a) - min(a):.2f}); corrected ' + ' '.join(f'{x:+.2f}' for x in b)
                  + f' (range {max(b) - min(b):.2f}); corrected - before per seed ' + ' '.join(f'{y - x:+.2f}' for x, y in zip(a, b)) + f', mean {sum(b) / len(b) - sum(a) / len(a):+.2f}')
    print('D101 STABILITY:', 'the corrected switch trains as the model of before does' if not bad else f'{bad} FAILED')
    sys.exit(1 if bad else 0)


if __name__ == '__main__': main()
