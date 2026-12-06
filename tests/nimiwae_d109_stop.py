"""D109 on a small training (400 trees in batches of 64, two epochs of 7 steps), inside one process:
  A  the looks at the summed loss change no number: looking every 3 steps gives the tensors of looking at the epoch's end only
  B  each of the package's three switches changes the training
  C  a loss that is not finite stops the training: one step's batch weights are made NaN (epoch 2, step 3). NotFinite is raised; it names
     that epoch and step, whether the look is every 3 steps or at the epoch's end; the saved state is that of the first epoch; the weights
     handed back (of just before that step) are finite; with the predictive term and the package's switches on, the score's gradient is
     reported too
  D  through the command (nimiwae/cli.py, in this process): exit code 76, nonfinite.json a browser can read, model_nonfinite.pt that
     loads, an epoch line with a loss that is not finite in run.log, rule 1 (compare.training_state) says came_apart, and the same
     command again does not train (76)
  E  a parameter that is not finite while the loss stays finite (an array the fixed prior leaves unread is made NaN after a step, from
     outside the step): the look stops the training all the same; taking the steps again does not show it, and the command says so:
     exit 76, nonfinite.json without a step, no model_nonfinite.pt, an epoch line with a loss that is not finite, rule 1 came_apart
  python -I tests/nimiwae_d109_stop.py DATA REPO"""
import json, os, pickle, sys, tempfile; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import cli, compare, records, scoring
from nimiwae.constants import TREE_KEY
from nimiwae.jax import train as trainer
from nimiwae.training import NotFinite
data, visit = sys.argv[1], TREE_KEY + ['invyr']
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
records.set_record_table(rows)
failed = []
def check(name, ok, said):
    print(('PASS  ' if ok else 'FAIL  ') + f'{name}: {said}', flush=True)
    if not ok: failed.append(name)
kw = dict(epochs=2, k=8, bs=64, max_trees=400, seed=0, threads=1, age=True, q='flow', d74=True, d76=True, frame=dict(d90=True, pool=True, nohand=True), growth='cft', log=lambda *x: None)
tensors = lambda **more: trainer.train(rows, **{**kw, **more})[0].state_dict()
same = lambda x, y: sum(bool(torch.equal(x[n], y[n])) for n in x)
filled, look_every = trainer.filled, trainer.LOOK_EVERY

# ---- A, B
straight = tensors()
trainer.LOOK_EVERY = 3
looked = tensors()
trainer.LOOK_EVERY = look_every
check('A the looks change no number', same(straight, looked) == len(straight), f'a look every 3 steps = a look at the epoch\'s end on {same(straight, looked)} of {len(straight)} tensors')
for switch in ('prior01', 'origin', 'clip_sides'):
    other = tensors(**{switch: True})
    n = same(straight, other)
    # with the fixed prior the unread prior_head only decays; the other tensors move
    check(f'B the switch {switch} changes the training', n < len(straight) // 2, f'the same on {n} of {len(straight)} tensors')

# ---- C
def poisoned(at):
    """trainer.filled with the batch weights of its call number `at` made NaN (calls counted from 1)"""
    calls = dict(n=0)
    def f(trees, size):
        calls['n'] += 1
        out = filled(trees, size)
        return (out[0], out[1] * float('nan')) if calls['n'] == at else out
    return f

for label, every, more in (('a look every 3 steps', 3, {}), ('a look at the epoch\'s end', look_every, {}),
                           ('the package with the predictive term, a look every 3 steps', 3, dict(pred=True, prior01=True, origin=True, clip_sides=True))):
    with tempfile.TemporaryDirectory() as folder:
        state = os.path.join(folder, 'train_state.pkl')
        trainer.LOOK_EVERY, trainer.filled = every, poisoned(7 + 3)
        lines = []
        try: trainer.train(rows, state_path=state, **{**kw, **more, 'log': lines.append}); found = before = None
        except NotFinite as stopped: found, before = stopped.args
        finally: trainer.LOOK_EVERY, trainer.filled = look_every, filled
        saved_epoch = pickle.load(open(state, 'rb'))['epoch'] if os.path.exists(state) else None
    ok = (found is not None and found['epoch'] == 2 and found.get('step') == 3 and found['shown_again'] and found['loss'] != found['loss'] and saved_epoch == 0
          and found['parameters_before_the_step']['arrays_not_finite'] == 0 and found['bound_gradient']['arrays_not_finite'] > 0 and found['dreg_gradient']['arrays_not_finite'] > 0
          and before is not None and all(bool(torch.isfinite(p).all()) for p in before.parameters()) and ('score_gradient' in found) == bool(more.get('pred'))
          and any(l.startswith('{"epoch": 1') and 'NaN' in l for l in lines))
    check(f'C a loss that is not finite stops the training ({label})', ok, 'no NotFinite' if found is None else
          f'epoch {found["epoch"]}, step {found.get("step")} (seen at step {found["seen_at_step"]}, {found["steps_taken_again"]} steps taken again); the saved state is of epoch index {saved_epoch}; '
          f'arrays not finite: bound {found.get("bound_gradient", {}).get("arrays_not_finite")}, DReG {found.get("dreg_gradient", {}).get("arrays_not_finite")}'
          + (f', score {found["score_gradient"]["arrays_not_finite"]} (weight {found["score_gradient"]["weight"]:.3f})' if 'score_gradient' in (found or {}) else '')
          + f'; parameters before the step finite: {found.get("parameters_before_the_step", {}).get("arrays_not_finite") == 0}')

# ---- D
with tempfile.TemporaryDirectory() as out:
    command = ['nimiwae70_cv.py', '--data', data, '--out', out, '--fold', '0', '--age', '1', '--q', 'flow', '--d74', '1', '--d76', '1', '--trees', '400', '--bs', '64', '--k', '8',
               '--ckpts', '2', '--backend', 'jax', '--device', 'cpu', '--threads', '1', '--d90', '1', '--pool', '1', '--nohand', '1', '--growth', 'cft', '--prior01', '1', '--origin', '1', '--clip2', '1']
    def run_command():
        argv, sys.argv = sys.argv, command
        try: cli.main(); return 0
        except SystemExit as e: return e.code
        finally: sys.argv = argv
    trainer.LOOK_EVERY, trainer.filled = 3, poisoned(7 + 3)
    try: first = run_command()
    finally: trainer.LOOK_EVERY, trainer.filled = look_every, filled
    folder = f'{out}/f0_age1'
    def refuse(word): raise ValueError(word)
    try: found = json.loads(open(f'{folder}/nonfinite.json').read(), parse_constant=refuse); strict = True
    except (OSError, ValueError) as e: found, strict = {}, False
    record = json.load(open(f'{folder}/q.json')) if os.path.exists(f'{folder}/q.json') else {}
    try:
        model, _ = scoring.load_model(folder, 'model_nonfinite.pt')
        loads = all(bool(torch.isfinite(p).all()) for p in model.parameters()) and model.fixed_prior
    except Exception as e: loads = False
    log = open(f'{folder}/run.log').read() if os.path.exists(f'{folder}/run.log') else ''
    state = compare.training_state(folder, 2)
    second = run_command()
    check('D the command stops with code 76 and writes what was found', first == cli.NOT_FINITE == 76 and strict and found.get('epoch') == 2 and found.get('step') == 3 and found.get('loss') == 'nan',
          f'exit {first}; nonfinite.json strict JSON: {strict}; epoch {found.get("epoch")}, step {found.get("step")}, loss {found.get("loss")!r}')
    check('D the run\'s record names the switches', all(record.get(name) for name in ('prior01', 'origin', 'clip2')), json.dumps(record))
    check('D the weights of just before the step are saved and load', loads, 'model_nonfinite.pt loads as a model with the fixed prior, every parameter finite' if loads else 'it does not load')
    check('D rule 1 reads it as came apart', state['state'] == 'came_apart' and 'NaN' in log and not os.path.exists(f'{folder}/done.json'), f'{state["state"]} ({state.get("why")}); no done.json')
    check('D the same command again does not train', second == 76 and log == open(f'{folder}/run.log').read(), f'exit {second}; run.log unchanged')

# ---- E
import jax
def spoiled(at):
    """trainer.train_step that, after its call number `at`, makes the first array of prior_head NaN (the fixed prior does not read it)"""
    calls, real = dict(n=0), train_step
    def step(model, optimizer, *args, **options):
        result = real(model, optimizer, *args, **options)
        calls['n'] += 1
        if calls['n'] == at:
            model_state, optimizer_state = trainer.pure_state(model, optimizer)
            done = dict(n=0)
            def nan_once(path, leaf):
                if 'prior_head' in [str(getattr(k, 'key', getattr(k, 'name', k))) for k in path] and jax.numpy.issubdtype(leaf.dtype, jax.numpy.floating) and not done['n']:
                    done['n'] = 1; return leaf * float('nan')
                return leaf
            trainer.restore_state(model, optimizer, (jax.tree_util.tree_map_with_path(nan_once, model_state), optimizer_state))
            assert done['n'] == 1, 'no array of prior_head found'
        return result
    return step

train_step = trainer.train_step
with tempfile.TemporaryDirectory() as out:
    command = command[:command.index('--out') + 1] + [out] + command[command.index('--out') + 2:]
    trainer.LOOK_EVERY, trainer.train_step = 3, spoiled(7 + 2)
    try: first = run_command()
    finally: trainer.LOOK_EVERY, trainer.train_step = look_every, train_step
    folder = f'{out}/f0_age1'
    try: found = json.loads(open(f'{folder}/nonfinite.json').read(), parse_constant=refuse)
    except (OSError, ValueError) as e: found = {}
    log = open(f'{folder}/run.log').read() if os.path.exists(f'{folder}/run.log') else ''
    state = compare.training_state(folder, 2) if log else dict(state='absent')
    second = run_command()
    check('E a parameter that is not finite with a finite loss stops the training, and the repeat that does not show it is said',
          first == 76 and found.get('epoch') == 2 and found.get('seen_at_step') == 3 and found.get('shown_again') is False and 'step' not in found and not os.path.exists(f'{folder}/model_nonfinite.pt')
          and state['state'] == 'came_apart' and 'did not show it' in log and second == 76,
          f'exit {first}; epoch {found.get("epoch")}, seen at step {found.get("seen_at_step")}, shown again: {found.get("shown_again")}; a step named: {"step" in found}; rule 1: {state["state"]}; again: exit {second}')
print('D109 STOP CHECK:', 'PASS' if not failed else 'FAIL: ' + '; '.join(failed))
sys.exit(1 if failed else 0)
