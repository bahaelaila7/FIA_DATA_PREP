"""nimiwae70_layer.py — NIMIWAE completions of one region's trees for the Forest Explorer layer (DECISIONS.md D88). GPU machine (heavy).

  python -I nimiwae70_layer.py --data data --run out/d86_alltrees --epoch 60 --states 13 --splits train,val --out out/layer_ga --device cuda

One trained model completes every tree of the chosen states and splits (D88: Georgia, TRAIN + VAL; TEST stays out). Per visit slot of every lineage:
  pE, pDie, pCut      P(exists), P(gone by death / cut by this slot)           (nimiwae56.impute, age on the exact grid)
  lD, lH, q10, q90    size given existence (median log DIA / HT, bounded by the tree's own measurements), 10 / 90 % of log DIA
  age_q10/50/90       total age at the slot, 10 / 50 / 90 % of the exact grid posterior (the product grid)
  real, mD, lD_obs, mH, lH_obs, in_span, sampled   the record itself (observed values kept as recorded)
  dia_d0..d{N-1}, age_d0..   N coherent posterior lineage draws (sample_lineages; D88 am. 1): DIA (0 where the draw has no tree) and age per slot
  ht_d0, ex_d0, end_d0, cause_d0   the rest of draw 0 (the viewer's "one draw" source)
Per tree: age_known_bias (D79 flag), af_P (planted-model prior). Point summaries per tree are for viewing; population products use draws (D81).
Resumable: plots are processed in chunks written as parts; a rerun skips finished parts, then writes lineages.parquet and meta.json."""
import sys, os, json, argparse, time, glob
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, torch, pyarrow.parquet as pq
import nimiwae56 as M, nimiwae70 as A, nimiwae70_score as S

SLOT_COLS = ['plot_key', 'split', 'invyr', 'measdate', 'slot_kind']


@torch.no_grad()
def ages_q(m, B, dev, K, bs=512, qs=(0.1, 0.5, 0.9)):
    """total age at every slot [len(qs), n, T]: quantiles of z0 on the exact product grid, mapped through the model's age (D85 tail included)"""
    out = []
    for i in range(0, B['v'].shape[0], bs):
        s = {k: v.to(dev) for k, v in M.sub(B, slice(i, i + bs)).items()}
        g, p = A.age_posterior(m, s, K=K, **A.PRODUCT_GRID); zq = A.z_quantiles(g.cpu(), p.cpu(), list(qs))
        z = torch.zeros(len(qs), zq.shape[1], M.DZ, device=dev); z[..., 0] = zq.to(dev)
        out.append(m.ages(z, s).cpu())
    return torch.cat(out, 1)


@torch.no_grad()
def complete(m, rows, dev, K, seed, n_draws=9):
    """one chunk of plots -> one row per slot of every lineage in it"""
    B, _, sq = A.build(rows, m.vocab); torch.manual_seed(seed)
    R = M.impute(m, B, K=K, age='grid'); torch.manual_seed(seed); Q = ages_q(m, B, dev, K)
    torch.manual_seed(seed); Ld = M.sample_lineages(m, B, n_draws=n_draws, K=K)                 # D88 am. 1: coherent lineage draws (the network on dev, the rest on the CPU)
    ti, po = sq._tid.to_numpy(), sq._pos.to_numpy()
    o = sq[M.K_ + SLOT_COLS].copy().reset_index(drop=True)
    for k in ('pE', 'pDie', 'pCut', 'lD', 'lH', 'q10', 'q90', 'BA', 'in_span'): o[k] = R[k].numpy()[ti, po]
    o['age_q10'], o['age_q50'], o['age_q90'] = (Q[j].numpy()[ti, po] for j in range(3))
    for k, c in (('real', 'real'), ('sampled', 'sampled'), ('mD', 'mD'), ('lD_obs', 'lD'), ('mH', 'mH'), ('lH_obs', 'lH')): o[k] = B[c].numpy()[ti, po]
    o['age_known_bias'] = B['age_known_bias'].numpy()[ti] > 0; o['af_P'] = B['af_P'].numpy()[ti] > 0; o['l0'] = B['l0'].numpy()[ti]   # l0: years to breast height (D78)
    o['slot'] = po; o['first_real'] = B['f'].numpy()[ti] == po; o['last_real'] = B['l'].numpy()[ti] == po
    for j in range(n_draws):
        o[f'dia_d{j}'] = Ld['dia'][ti, j, po].astype(np.float32); o[f'age_d{j}'] = Ld['age'][ti, j, po].astype(np.float32)
    o['ht_d0'] = Ld['ht'][ti, 0, po].astype(np.float32); o['ex_d0'] = Ld['exists'][ti, 0, po].astype(np.float32)
    o['end_d0'] = Ld['end'][ti, 0]; o['cause_d0'] = Ld['cause'][ti, 0]
    return o


def main(a):
    os.makedirs(f'{a.out}/parts', exist_ok=True)
    states = [int(x) for x in a.states.split(',')]; splits = a.splits.split(',')
    assert 'test' not in splits or a.allow_test, 'TEST plots stay out of products until the final evaluation (D88); --allow-test to override'
    m, ck = S.load(f'{a.run}/f{a.fold}_age1', f'model_e{a.epoch}.pt'); m.to(a.device)
    kc = pq.read_table(f'{a.data}/seq.parquet', columns=['plot_key', 'statecd', 'split']).to_pandas()
    keys = sorted(kc[kc.statecd.isin(states) & kc.split.isin(splits)].plot_key.unique()); del kc
    ht = pd.read_parquet(f'{a.data}/ht_refs.parquet') if m.height == 't' else None          # the inputs the model trained with
    def rows_of(ks):                                                                     # one chunk's rows, read on demand (memory stays small)
        r = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('plot_key', 'in', list(ks))])
        return r.merge(ht, on=M.K_ + ['invyr'], how='left') if ht is not None else r
    if a.plots: keys = keys[:a.plots]                                                    # tests only
    chunks = [keys[i:i + a.chunk] for i in range(0, len(keys), a.chunk)]
    setting = dict(run=os.path.abspath(a.run), fold=a.fold, epoch=a.epoch, states=states, splits=splits, plots=len(keys), first=keys[0], last=keys[-1],
                   chunk=a.chunk, k=a.k, draws=a.draws, seed=a.seed)
    sp = f'{a.out}/parts/setting.json'                                                     # finished parts are reused only under the same setting
    if os.path.exists(sp): assert json.load(open(sp)) == setting, f'{a.out}/parts was written under another setting ({sp}); use another --out or remove it'
    else: json.dump(setting, open(sp, 'w'), indent=1)
    print(f'{len(keys):,} plots ({", ".join(splits)}) of states {states}: {len(chunks)} chunks of <= {a.chunk}; model {a.run} epoch {a.epoch}; K {a.k}', flush=True)
    for i, ck_keys in enumerate(chunks):
        part = f'{a.out}/parts/part_{i:04d}.parquet'
        if os.path.exists(part): continue
        t0 = time.time(); o = complete(m, rows_of(ck_keys), a.device, a.k, a.seed + i, n_draws=a.draws)
        o.to_parquet(part + '.tmp'); os.replace(part + '.tmp', part)                      # a part exists only when complete
        print(f'chunk {i + 1}/{len(chunks)}: {o.plot_key.nunique()} plots, {len(o):,} slots in {time.time() - t0:.0f} s', flush=True)
    parts = sorted(glob.glob(f'{a.out}/parts/part_*.parquet')); assert len(parts) == len(chunks), f'{len(parts)} parts for {len(chunks)} chunks'
    L = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    assert L.plot_key.nunique() == len(keys), 'plots missing from the parts'
    assert not L.duplicated(M.K_ + ['invyr', 'slot']).any(), 'a slot appears twice in the parts'
    L.to_parquet(f'{a.out}/lineages.parquet')
    meta = dict(run=a.run, fold=a.fold, epoch=a.epoch, cfg=ck['cfg'], states=states, splits=splits, plots=len(keys), slots=len(L), draws=a.draws,
                trees=int(L[M.K_].drop_duplicates().shape[0]), k=a.k, seed=a.seed, grid='product', frame='d78+' if 'l0' in pq.read_schema(f'{a.data}/seq.parquet').names else 'pre-d78',
                calibrations={x: ck['vocab'].get(x) for x in ('miss_eps', 'miss_rho', 'age_tail')}, written=time.strftime('%Y-%m-%d %H:%M:%S'))
    json.dump(meta, open(f'{a.out}/meta.json', 'w'), indent=1, default=str)
    print(f'done: {meta["plots"]:,} plots, {meta["trees"]:,} trees, {meta["slots"]:,} slots -> {a.out}/lineages.parquet', flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--data', required=True); ap.add_argument('--run', required=True); ap.add_argument('--epoch', type=int, default=60)
    ap.add_argument('--fold', type=int, default=0); ap.add_argument('--states', default='13'); ap.add_argument('--splits', default='train,val'); ap.add_argument('--allow-test', action='store_true')
    ap.add_argument('--out', default='out/layer_ga'); ap.add_argument('--k', type=int, default=100); ap.add_argument('--chunk', type=int, default=300); ap.add_argument('--seed', type=int, default=0)
    ap.add_argument('--draws', type=int, default=9, help='coherent lineage draws kept per tree (draw 0 = the viewer\'s one-draw source; all of them = the triple-goal ensemble)')
    ap.add_argument('--plots', type=int, default=0, help='first N plots only (tests)'); ap.add_argument('--device', default='cpu'); ap.add_argument('--threads', type=int, default=8)
    a = ap.parse_args(); torch.set_num_threads(a.threads); main(a)
