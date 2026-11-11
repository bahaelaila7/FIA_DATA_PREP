"""nimiwae90_check.py — D90's product checks on a layer (DECISIONS.md D90, bars pre-registered; am. 1 defines the median bar's slots).

  python -I nimiwae90_check.py --layer ../nimiwae_r8/out_d86/layer_ga_d90 --data ../nimiwae_r8/d90

Light (reads the layer's lineages.parquet and the frame's columns for the same slots). Bars:
  cutoff    at cutoff slots (d90_cut under the rule), at most 5 % of (slot, draw) pairs exist at or above thr_subp
  median    at imputed in-span slots where all draws exist, the per-slot median lies within the draws' range (+-5 %) at >= 99 % of them
  closure   every sized closure's DIA is kept exactly: median and every draw equal the recorded DIA there
Reported: ess / ess_k (all trees, closed trees), the death / cut split at cutoff slots whose counted neighbours died mostly by fire, tree
13_1_179_28 4-3. Writes <layer>/d90_check.json; exits 1 when a bar fails."""
import sys, os, json, argparse
import numpy as np, pandas as pd

K6 = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
NF = [f'nf_{g}_{l}' for l in ('s', 't') for g in ('fire', 'wthr', 'biot', 'othr', 'cut')] + ['nf_n_s', 'nf_n_t']


def run(a):
    L = pd.read_parquet(f'{a.layer}/lineages.parquet'); meta = json.load(open(f'{a.layer}/meta.json'))
    nd = int(meta['draws']); dc = [f'dia_d{j}' for j in range(nd)]
    F = pd.read_parquet(f'{a.data}/seq.parquet', columns=K6 + ['invyr', 's0_dia', 'thr_subp', 'dst_s30'] + NF,
                        filters=[('plot_key', 'in', sorted(L.plot_key.unique()))])
    L = L.merge(F, on=K6 + ['invyr'], how='left', validate='one_to_one')
    D = L[dc].to_numpy(float); ex = D > 0
    R = dict(layer=os.path.abspath(a.layer), model=meta.get('run'), epoch=meta.get('epoch'), k=meta.get('k'), draws=nd, frame_rules=meta.get('frame_rules'),
             trees=int(L[K6].drop_duplicates().shape[0]), slots=len(L))
    # bar 1: cutoff slots
    cut = (L.d90_cut.fillna(False).to_numpy(bool) & (L['mode'].to_numpy() == 0)) if 'd90_cut' in L else np.zeros(len(L), bool)
    big = ex[cut] & (D[cut] >= L.thr_subp.to_numpy(float)[cut, None])
    R['cutoff'] = dict(slots=int(cut.sum()), pairs=int(big.size), share_ge_subplot_level=float(big.mean()) if big.size else None)
    R['cutoff']['pass'] = bool(big.size > 0 and big.mean() <= 0.05)
    # bar 2: the median within its draws' range, imputed in-span slots where every draw exists (am. 1)
    imp = (L.real.to_numpy() == 0) & (L.in_span.to_numpy() > 0) & L.lD.notna().to_numpy() & ex.all(1)
    med = np.exp(L.lD.to_numpy(float)[imp]); lo, hi = D[imp].min(1), D[imp].max(1)
    inside = (med >= 0.95 * lo) & (med <= 1.05 * hi)
    R['median'] = dict(slots=int(imp.sum()), share_inside=float(inside.mean()) if imp.any() else None, pass_=bool(imp.any() and inside.mean() >= 0.99))
    R['median']['pass'] = R['median'].pop('pass_')
    # bar 3: sized closures kept exactly
    me = L.d90_meas.fillna(False).to_numpy(bool) if 'd90_meas' in L else np.zeros(len(L), bool)
    rec = L.s0_dia.to_numpy(float)[me]
    ok_med = np.isclose(np.exp(L.lD.to_numpy(float)[me]), rec, rtol=1e-4) & (L.real.to_numpy()[me] == 1)
    ok_draw = np.isclose(D[me], rec[:, None], rtol=1e-4).all(1)
    R['closure'] = dict(slots=int(me.sum()), median_exact=int(ok_med.sum()), draws_exact=int(ok_draw.sum()), pass_=bool(me.any() and ok_med.all() and ok_draw.all()))
    R['closure']['pass'] = R['closure'].pop('pass_')
    # reported
    t = L.drop_duplicates(K6); cl = L.groupby(K6).d90_meas.any().reindex(pd.MultiIndex.from_frame(t[K6])).fillna(False).to_numpy() if 'd90_meas' in L else np.zeros(len(t), bool)
    R['ess_k'] = {nm: dict(n=int(m_.sum()), median=float(np.median(t.ess_k[m_])) if m_.any() else None, share_lt10=float((t.ess_k[m_] < 10).mean()) if m_.any() else None,
                           share_lt50=float((t.ess_k[m_] < 50).mean()) if m_.any() else None) for nm, m_ in (('all', np.ones(len(t), bool)), ('closed', cl), ('other', ~cl))}
    L = L.sort_values(K6 + ['slot']); g = L.groupby(K6, sort=False)
    L['d_die'] = L.pDie - g.pDie.shift(1).fillna(0); L['d_cut'] = L.pCut - g.pCut.shift(1).fillna(0)
    n = (L.nf_n_s + L.nf_n_t).fillna(0); fire = (n > 0) & ((L.nf_fire_s + L.nf_fire_t) >= 0.5 * n)
    cutL =(L.d90_cut.fillna(False) & (L['mode'] == 0)) if 'd90_cut' in L else pd.Series(False, index=L.index)
    fz = L[cutL & fire]
    R['fire_cutoff_split'] = dict(slots=int(len(fz)), mean_new_death=float(fz.d_die.mean()) if len(fz) else None, mean_new_cut=float(fz.d_cut.mean()) if len(fz) else None)
    t43 = L[(L.statecd == 13) & (L.unitcd == 1) & (L.countycd == 179) & (L.plot == 28) & (L.subp == 4) & (L.tree == 3)]
    R['tree_13_1_179_28_4_3'] = t43[['invyr', 'real', 'pE', 'pDie', 'pCut', 'lD', 'ess_k'] + dc].to_dict('records')
    R['pass'] = bool(R['cutoff']['pass'] and R['median']['pass'] and R['closure']['pass'])
    json.dump(R, open(f'{a.layer}/d90_check.json', 'w'), indent=1, default=float)
    print(json.dumps({k: v for k, v in R.items() if k != 'tree_13_1_179_28_4_3'}, indent=1, default=float))
    return R['pass']


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--layer', required=True); ap.add_argument('--data', required=True)
    sys.exit(0 if run(ap.parse_args()) else 1)
