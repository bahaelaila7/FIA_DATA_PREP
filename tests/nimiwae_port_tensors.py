"""old A.build against nimiwae.tensors.build_tensors, tensor by tensor, on every frame rule set of the reference, with and without constants"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A, nimiwae_golden as G
from nimiwae import tensors, records, legacy
data = sys.argv[1]; k = M.K_ + ['invyr']
tr = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
site = pd.read_parquet(f'{data}/site_refs.parquet'); ht = pd.read_parquet(f'{data}/ht_refs.parquet')
keys = sorted(tr.plot_key.unique()); plots = keys[::max(len(keys) // 80, 1)][:80]              # 80 plots across the frame
full = tr[tr.plot_key.isin(set(plots))].merge(ht, on=k, how='left')
b = full.merge(site[k + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=k, how='left')
M.set_context(full); records.set_record_table(full)
frames = {tuple(sorted(f.items())): f for _, f in G.RUNS.values()}; frames[()] = {}
bad = 0
for frame in frames.values():
    for rows, tag in ((b, 'frame rows'), (M.bench_sizes(b, interval=False), 'size benchmark'), (M.bench_end(b), 'end benchmark')):
        Bo, vo, so = A.build(rows, frame=dict(frame) or None); Bn, vn, sn = tensors.build_tensors(rows, frame=dict(frame) or None)
        vo2 = dict(vo, **G.CONST); vn2 = dict(vn, **G.CONST)
        for (B1, B2, c) in ((Bo, Bn, 'no constants'), (A.build(rows, vo2)[0], tensors.build_tensors(rows, vn2)[0], 'constants')):
            miss = set(legacy.BATCH_KEYS[x] for x in B1) ^ set(B2)
            diff = [x for x in B1 if legacy.BATCH_KEYS[x] in B2 and not (B1[x].dtype == B2[legacy.BATCH_KEYS[x]].dtype and torch.equal(B1[x], B2[legacy.BATCH_KEYS[x]]))]
            if miss or diff: bad += 1; print('DIFFERS', sorted(frame), tag, c, 'keys', sorted(miss), 'tensors', diff)
        same_vocab = (repr(vo) == repr(vn)); same_rows = so._tid.tolist() == sn.tree_index.tolist() and so._pos.tolist() == sn.slot_index.tolist()
        if not (same_vocab and same_rows): bad += 1; print('DIFFERS', sorted(frame), tag, 'vocabulary' if not same_vocab else 'row index')
    print(sorted(frame), 'trees', Bn['valid'].shape[0], 'tensors', len(Bn), flush=True)
print('PORT CHECK tensors:', 'identical' if not bad else f'{bad} differences')
sys.exit(1 if bad else 0)
