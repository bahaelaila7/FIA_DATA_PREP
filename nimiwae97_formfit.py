"""nimiwae97_formfit.py — which growth FORM can follow real trees? (DECISIONS.md D97 am. 7)

  python -I nimiwae97_formfit.py FRAME_DIR [--trees 3000] [--out formfit.json]      # the reading
  python -I nimiwae97_formfit.py --selftest

No network and no latents: only curve families with one rate per tree, fitted tree by tree. Trees of the training rows with at least 4 measured
diameters that never shrink. Each form is fitted by least squares on log DIA to the records AFTER the first and then asked for the first
record: the size benchmark's task (an earlier size from later ones). Forms: no growth; a constant growth rate (linear); growth proportional to
size^b without a ceiling; Chapman-Richards (shape 1.65) toward a ceiling fixed at a multiple of the species' reference size (the D97 am. 5
anchor: nimiwae56.ceil_reference, the 99th percentile of the species' measured sizes). Reported: the fit's rms on the records used, and the
mean |log error| of the prediction of the first record, for all trees, by the first record's size, and by how close the tree's last record is
to the species' reference."""
import sys, os, json, argparse; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd
from scipy.optimize import least_squares
import nimiwae56 as M

MULTS, POWS, P_CR = (1.0, 1.5, 2.0, 3.0, 5.0), (0.0, 0.3, 0.5, 0.7, 1.0), 1.65


def cr_path(D0, A, k, p, tt):
    """Chapman-Richards in state form from size D0 at time 0 to times tt (years, either sign) under ceiling A, rate k, shape p"""
    v0 = np.clip(D0 / A, 1e-6, 1 - 1e-6) ** (1 / p); return A * np.clip(1 - (1 - v0) * np.exp(-k * tt), 1e-6, 1 - 1e-6) ** p


def pow_path(D0, k, b, tt):
    """dD/dt = k D^b from size D0 at time 0 (b = 0: a constant rate; b = 1: exponential)"""
    if abs(b - 1) < 1e-9: return D0 * np.exp(k * tt)
    return np.maximum(D0 ** (1 - b) + (1 - b) * k * tt, 1e-6) ** (1 / (1 - b))


def fit_tree(t, d, path, q0):
    """least squares of log DIA on the records after the first (time 0 = the second record) -> (rms of the fit, the prediction of the first)"""
    tt, y, tb = t[1:] - t[1], np.log(d[1:]), t[0] - t[1]
    r = least_squares(lambda q: np.log(np.maximum(path(q, tt), 1e-3)) - y, q0)
    return float(np.sqrt(np.mean(r.fun ** 2))), float(max(path(r.x, np.array([tb]))[0], 1e-3))


def forms(d, t, A):
    """{name: (path(q, times), start)} for one tree with records d at times t and species reference A"""
    D1 = d[1]; s0 = max((d[-1] - d[1]) / max(t[-1] - t[1], 1.0), 1e-3); F = {}
    for b in POWS: F[f'no ceiling, growth ~ size^{b:g}'] = (lambda q, x, b=b: pow_path(np.exp(q[0]), np.exp(q[1]), b, x), [np.log(D1), np.log(s0 / D1 ** b)])
    for m in MULTS: F[f'ceiling {m:g} x reference'] = (lambda q, x, m=m: cr_path(np.exp(q[0]), max(m * A, np.exp(q[0]) + 1e-3), np.exp(q[1]), P_CR, x), [np.log(D1), np.log(0.02)])
    return F


def reading(frame, n_trees, seed=0):
    sq = pd.read_parquet(f'{frame}/seq.parquet', columns=M.K_ + ['measdate', 'slot_kind', 'dia', 'ht', 'spcd', 'spgrpcd', 'split'])
    sq = sq[(sq.split == 'train') & (sq.slot_kind == 'real') & sq.dia.notna()].sort_values(M.K_ + ['measdate'])
    ref = M.ceil_reference(sq.spcd.to_numpy(float), sq.spgrpcd.to_numpy(float), sq.dia.to_numpy(float), sq.ht.to_numpy(float), np.ones(len(sq), bool), sq.ht.notna().to_numpy())
    sq['t'] = (pd.to_datetime(sq.measdate) - pd.Timestamp('2000-01-01')).dt.days / 365.25; g = sq.groupby(M.K_, sort=False)
    sq['n'] = g.dia.transform('size'); sq['mono'] = g.dia.transform(lambda x: (np.diff(x) >= -0.05).all())
    pool = sq[(sq.n >= 4) & sq.mono]; keys = pool[M.K_].drop_duplicates().sort_values(M.K_)
    pool = pool.merge(keys.sample(min(n_trees, len(keys)), random_state=seed), on=M.K_); rows = []
    for _, x in pool.groupby(M.K_, sort=False):
        t, d = x.t.to_numpy(), x.dia.to_numpy(); A = float(np.exp(M.ceil_lookup(ref, x.spcd.to_numpy(float)[:1], x.spgrpcd.to_numpy(float)[:1])[0, 0]))
        out = dict(d0=d[0], dmax=d[-1], A=A, yrs=t[1] - t[0]); out['no growth'] = abs(np.log(d[1]) - np.log(d[0]))
        for name, (path, q0) in forms(d, t, A).items(): rms, pr = fit_tree(t, d, path, q0); out[name] = abs(np.log(pr) - np.log(d[0])); out[name + ' rms'] = rms
        rows.append(out)
    R = pd.DataFrame(rows); sm, near = R.d0 < 5, R.dmax >= 0.6 * R.A; names = ['no growth'] + [c for c in R.columns if c.startswith(('no ceiling', 'ceiling')) and not c.endswith('rms')]
    T = {c: dict(fit_rms=float(R[c + ' rms'].mean()) if c + ' rms' in R else None, all=float(R[c].mean()), first_below_5in=float(R[c][sm].mean()), first_5in_up=float(R[c][~sm].mean()),
                 near_reference=float(R[c][near].mean()), far_below_reference=float(R[c][~near].mean()), median=float(R[c].median())) for c in names}
    return dict(trees=int(len(R)), eligible_trees=int(len(keys)), first_below_5in=int(sm.sum()), near_reference_share=float(near.mean()), at_or_above_reference_share=float((R.dmax >= R.A).mean()),
                years_back_median=float(R.yrs.median()), first_dia_median=float(R.d0.median()), forms=T)


def selftest():
    ok = True
    def check(name, cond, detail=''):
        nonlocal ok; ok &= bool(cond); print(('PASS  ' if cond else 'FAIL  ') + name + (f'  {detail}' if detail else ''))
    t = np.array([0.0, 5.0, 10.0, 15.0, 20.0])
    d = 3.0 + 0.2 * t; F = forms(d, t, 20.0); rms, pr = fit_tree(t, d, *F['no ceiling, growth ~ size^0'])
    check('a tree that grows at a constant rate: the linear form returns its first record', rms < 1e-6 and abs(pr - 3.0) < 1e-4, f'{pr:.5f}')
    d = cr_path(3.0, 20.0, 0.04, P_CR, t); rms, pr = fit_tree(t, d, *forms(d, t, 20.0)['ceiling 1 x reference'])
    check('a tree on a Chapman-Richards curve under the reference: that form returns its first record', rms < 1e-5 and abs(pr - 3.0) < 1e-3, f'{pr:.5f}')
    check('the Chapman-Richards path composes in time and runs backward', abs(cr_path(cr_path(3.0, 20.0, 0.04, P_CR, np.array([7.0]))[0], 20.0, 0.04, P_CR, np.array([-7.0]))[0] - 3.0) < 1e-6)
    d = pow_path(3.0, 0.05, 0.5, t); rms, pr = fit_tree(t, d, *forms(d, t, 20.0)['no ceiling, growth ~ size^0.5'])
    check('a tree with growth ~ size^0.5: that form returns its first record; exponential growth is the limit b = 1', rms < 1e-6 and abs(pr - 3.0) < 1e-4 and abs(pow_path(3.0, 0.05, 1.0, np.array([10.0]))[0] - 3.0 * np.exp(0.5)) < 1e-9)
    d = 12.0 + 0.25 * t; e1 = abs(np.log(fit_tree(t, d, *forms(d, t, 20.0)['ceiling 1 x reference'])[1] / 12.0)); e3 = abs(np.log(fit_tree(t, d, *forms(d, t, 20.0)['ceiling 3 x reference'])[1] / 12.0))
    check('a steadily growing tree near the reference: a ceiling at the reference predicts its past worse than a ceiling three times as far', e1 > 3 * e3 and e3 < 0.02, f'{e1:.3f} against {e3:.3f}')
    print('selftest', 'PASS' if ok else 'FAIL'); sys.exit(0 if ok else 1)


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('frame', nargs='?'); ap.add_argument('--trees', type=int, default=3000); ap.add_argument('--out'); ap.add_argument('--selftest', action='store_true')
    a = ap.parse_args()
    if a.selftest: selftest()
    R = reading(a.frame, a.trees)
    print(f"trees {R['trees']} of {R['eligible_trees']} eligible; first DIA median {R['first_dia_median']:.1f} in; years back median {R['years_back_median']:.1f}; first DIA below 5 in: {R['first_below_5in']}; "
          f"last DIA at least 60 % of the species reference: {R['near_reference_share']:.3f}; at or above it: {R['at_or_above_reference_share']:.3f}")
    print(f"{'form (one rate per tree)':34s} {'fit rms':>8s} {'all':>8s} {'first < 5 in':>13s} {'>= 5 in':>8s} {'near the reference':>19s} {'far below':>10s} {'median':>8s}")
    for c, v in R['forms'].items(): print(f"{c:34s} {'' if v['fit_rms'] is None else format(v['fit_rms'], '.4f'):>8s} {v['all']:8.4f} {v['first_below_5in']:13.4f} {v['first_5in_up']:8.4f} {v['near_reference']:19.4f} {v['far_below_reference']:10.4f} {v['median']:8.4f}")
    if a.out: json.dump(R, open(a.out, 'w'), indent=1)
