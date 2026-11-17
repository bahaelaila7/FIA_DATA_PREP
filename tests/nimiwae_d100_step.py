"""D100: the training step compiled once per run (a short last batch is filled and its copies weighed out) against the trainer of before,
in ONE process (two processes are not bit-reproducible: D91 am. 6). The old trainer is nimiwae/jax/train.py of the commit REF, loaded
beside the new one; both start from the same initial values.
  full batches only (384 trees, batch 64): every trained tensor and the loss identical                                     bar B1
  a short last batch (400 trees, batch 64): same steps, loss within 1e-5, weights within 1e-3 (D99 am. 7's tolerance)      bar B2
    and in that filled step the real trees' log weights equal those of the same trees alone (within 1e-4): a copy reaches no other tree
  python -I tests/nimiwae_d100_step.py DATA REPO [REF]          REF defaults to d85bcc9 (the last commit before D100)"""
import importlib.util, os, subprocess, sys, tempfile; sys.path.insert(0, sys.argv[2])
import pandas as pd, torch
from nimiwae import records
from nimiwae.constants import TREE_KEY
from nimiwae.jax import train as new_trainer
data, repo, ref, visit = sys.argv[1], sys.argv[2], (sys.argv[3] if len(sys.argv) > 3 else 'd85bcc9'), TREE_KEY + ['invyr']
with tempfile.TemporaryDirectory() as folder:                  # the old trainer as the module nimiwae.jax.train_before (its relative imports resolve in the package)
    path = os.path.join(folder, 'train_before.py')
    open(path, 'w').write(subprocess.run(['git', '-C', repo, 'show', f'{ref}:nimiwae/jax/train.py'], check=True, capture_output=True, text=True).stdout)
    spec = importlib.util.spec_from_file_location('nimiwae.jax.train_before', path)
    old_trainer = importlib.util.module_from_spec(spec); sys.modules[spec.name] = old_trainer; spec.loader.exec_module(old_trainer)
assert not hasattr(old_trainer, 'filled'), f'{ref} is not a commit of before D100'
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
records.set_record_table(rows)
import jax, jax.numpy as jnp
real_step, crosstalk = new_trainer.train_step, []
def watched_step(model, optimizer, frame, trees, share, key, short, noise, **more):
    """before a filled step: the real trees' log weights in the filled batch against the same trees alone (a copy must not reach its batch-mates)"""
    if short:
        assert float(share.min()) == 0
        real, take = int((share > 0).sum()), lambda t: jax.tree.map(lambda a: a[t], frame)
        together, alone = model.joint(take(trees), noise, more.get('tables'))[0], model.joint(take(trees[:real]), noise[:, :real], more.get('tables'))[0]
        crosstalk.append(float(jnp.abs(together[:, :real] - alone).max() / jnp.abs(alone).max()))
    return real_step(model, optimizer, frame, trees, share, key, short, noise, **more)
new_trainer.train_step = watched_step
bad = 0
for growth, rules, pred in (('cft', 'd90+pool+nohand', False), ('hir', 'd90+pool+nohand+hier', False), ('cft', 'd90+pool+nohand', True)):
    for trees in (384, 400):
        kw = dict(epochs=1, k=8, bs=64, max_trees=trees, seed=0, threads=1, age=True, q='flow', d74=True, d76=True, frame={r: True for r in rules.split('+')}, growth=growth, pred=pred, log=lambda *x: None)
        (old, old_history), (new, new_history) = old_trainer.train(rows, **kw), new_trainer.train(rows, **kw)
        theirs, ours = old.state_dict(), new.state_dict()
        identical = sum(bool(torch.equal(theirs[n], ours[n])) for n in theirs)
        floats = [n for n in theirs if theirs[n].is_floating_point()]
        key_bias = lambda n: n.endswith('self_attn.in_proj_bias')    # no effect on the output, so its gradient is round-off, which Adam turns into steps: held to an absolute difference
        worst = max(float((theirs[n] - ours[n]).abs().max() / (theirs[n].abs().max() + 1e-12)) for n in floats if not key_bias(n))
        drift = max([float((theirs[n] - ours[n]).abs().max()) for n in floats if key_bias(n)] or [0.0])
        loss = abs(old_history[-1]['loss'] - new_history[-1]['loss']) / abs(old_history[-1]['loss'])
        same_record = {k: v for k, v in old_history[-1].items() if k != 'seconds'} == {k: v for k, v in new_history[-1].items() if k != 'seconds'}
        steps = old_history[-1]['steps'] == new_history[-1]['steps'] == (trees + 63) // 64
        reach = max(crosstalk, default=0.0); filled_steps = len(crosstalk); crosstalk.clear()
        ok = steps and ((identical == len(theirs) and same_record and filled_steps == 0) if trees % 64 == 0 else (loss < 1e-5 and worst < 1e-3 and drift < 1e-3 and filled_steps == 1 and reach < 1e-4))
        bad += not ok
        print(('same    ' if ok else 'DIFFERS ') + f'{growth}{" + D93 term" if pred else ""}, {trees} trees ({"full batches" if trees % 64 == 0 else "last batch of " + str(trees % 64)}): {new_history[-1]["steps"]} steps; '
              f'{identical} of {len(theirs)} tensors identical, the epoch record {"identical" if same_record else "differs"}; loss relative difference {loss:.1e}, largest relative weight difference {worst:.1e}, key biases {drift:.1e}'
              + (f'; the real trees of the filled step against the same trees alone: {reach:.1e}' if filled_steps else ''), flush=True)
print('D100 STEP CHECK:', 'the step compiled once gives the numbers of before' if not bad else f'{bad} cases differ')
sys.exit(1 if bad else 0)
