"""the trainer of before D99 against nimiwae.jax.train, in one process: the same rows, seed and initial weights (the old model's, through
the rename table), one short epoch; then the trained weights and the loss must agree within float32 noise grown over the steps.
  python -I tests/nimiwae_port_training.py DATA REPO [growth,frame-rules ...]      e.g.  cft,d90+pool+nohand"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A
from nimiwae_jax import train as old_trainer
from nimiwae import legacy, records, model as package_model
from nimiwae.jax import train as new_trainer
data = sys.argv[1]; k = M.K_ + ['invyr']
setups = [x for x in sys.argv[3:] if x != '--show'] or ['cft,d90+pool+nohand', 'cfd,d90+pool+nohand+trig', 'hir,d90+pool+nohand+hier', 'flex,d90+nbfate']
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=k, how='left')
site = pd.read_parquet(f'{data}/site_refs.parquet')
rows = rows.merge(site[k + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=k, how='left')
M.set_context(rows); records.set_record_table(rows)
real_make, bad = package_model.make_model, 0
for setup in setups:
    growth, rules = setup.split(','); frame = {r: True for r in rules.split('+')}
    kw = dict(epochs=1, k=8, bs=64, max_trees=384, seed=0, threads=1, age=True, q='flow', d74=True, d76=True, frame=dict(frame), growth=growth, log=lambda *x: None)
    old, old_history = old_trainer.train(rows, **kw)
    def with_old_start(vocabulary, **options):                # the package's model with the old model's initial values
        torch.manual_seed(0)
        start = A.make_model(vocabulary, **options)
        model = real_make(vocabulary, **options)
        model.load_state_dict(legacy.translate_state(start.state_dict(), options.get('growth', 'flex')))
        return model
    new_trainer.make_model = with_old_start
    new, new_history = new_trainer.train(rows, **kw)
    new_trainer.make_model = real_make
    theirs = legacy.translate_state(old.state_dict(), growth)
    differences = sorted(((float((theirs[n] - p).abs().max() / (theirs[n].abs().max() + 1e-12)), n) for n, p in new.state_dict().items() if n != 'log_sd_ht' and p.is_floating_point()), reverse=True)
    # a transformer's key bias has no effect on its output (it shifts every attention logit of a query alike), so its gradient is round-off,
    # which Adam turns into steps of the learning rate: the in-projection biases are held to an absolute difference instead
    noise_only = lambda n: n.endswith('self_attn.in_proj_bias')
    worst = max(d for d, n in differences if not noise_only(n))
    drift = max(float((theirs[n] - new.state_dict()[n]).abs().max()) for _, n in differences if noise_only(n))
    if '--show' in sys.argv: print([(f'{d:.1e}', n, f'abs {float((theirs[n] - new.state_dict()[n]).abs().max()):.1e}') for d, n in differences[:6]])
    loss = abs(old_history[-1]['loss'] - new_history[-1]['loss']) / abs(old_history[-1]['loss'])
    ok = worst < 1e-3 and drift < 1e-3 and loss < 1e-5 and old_history[-1]['steps'] == new_history[-1]['steps']
    bad += not ok
    print(('same    ' if ok else 'DIFFERS ') + f'{setup}: {new_history[-1]["steps"]} steps, loss {new_history[-1]["loss"]:.4f} (relative difference {loss:.1e}), largest relative weight difference {worst:.1e} (attention key biases: {drift:.1e} absolute)', flush=True)
print('PORT CHECK training:', 'within float32 noise' if not bad else f'{bad} setups differ')
sys.exit(1 if bad else 0)
