"""a stopped and resumed training equals a straight one, inside ONE process (two processes are not bit-reproducible in JAX: D96 am. 3):
straight twice, then stopped after the first epoch and resumed; every trained tensor must be identical. 400 trees in batches of 64: the
last batch of an epoch is short, so the filled step of D100 is among the resumed ones.
  python -I tests/nimiwae_resume.py DATA REPO [growth,frame-rules ...]        a rule 'd101' switches D101 on (e.g. hir,d90+pool+nohand+hier+d101), a rule 'pred' the predictive term (trh,d90+pool+nohand+hier+pred), 'prednw' its form with no gradient through the draws' weights (cft,d90+pool+nohand+pred+prednw),
'prior01', 'origin', 'clip2' the parts of D109's package (cft,d90+pool+nohand+prior01+origin+clip2)"""
import os, sys, tempfile; sys.path.insert(0, sys.argv[2])
import pandas as pd, torch
from nimiwae import records
from nimiwae.constants import TREE_KEY
from nimiwae.jax import train as trainer
from nimiwae.training import Stopped
data, visit = sys.argv[1], TREE_KEY + ['invyr']
setups = sys.argv[3:] or ['cft,d90+pool+nohand', 'hir,d90+pool+nohand+hier']
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
records.set_record_table(rows)
bad = 0
for setup in setups:
    growth, rules = setup.split(',')
    kw = dict(epochs=2, k=8, bs=64, max_trees=400, seed=0, threads=1, age=True, q='flow', d74=True, d76=True, frame={r: True for r in rules.split('+') if r not in ('d101', 'pred', 'prednw', 'prior01', 'origin', 'clip2')}, growth=growth, d101='d101' in rules.split('+'), pred='pred' in rules.split('+'), pred_fixed_weights='prednw' in rules.split('+'),
              prior01='prior01' in rules.split('+'), origin='origin' in rules.split('+'), clip_sides='clip2' in rules.split('+'), log=lambda *x: None)
    straight, again = trainer.train(rows, **kw)[0].state_dict(), trainer.train(rows, **kw)[0].state_dict()
    with tempfile.TemporaryDirectory() as folder:
        state = os.path.join(folder, 'train_state.pkl')
        try: trainer.train(rows, state_path=state, stop=lambda: True, **kw); stopped = False
        except Stopped: stopped = True
        resumed = trainer.train(rows, state_path=state, **kw)[0].state_dict()
    same = lambda x, y: sum(bool(torch.equal(x[n], y[n])) for n in x)
    ok = stopped and same(straight, again) == len(straight) and same(straight, resumed) == len(straight)
    bad += not ok
    print(('same    ' if ok else 'DIFFERS ') + f'{setup}: stopped after epoch 1: {stopped}; straight = straight on {same(straight, again)} of {len(straight)} tensors, resumed = straight on {same(straight, resumed)}', flush=True)
print('RESUME CHECK:', 'a resumed training equals a straight one' if not bad else f'{bad} setups differ')
sys.exit(1 if bad else 0)
