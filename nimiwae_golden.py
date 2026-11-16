"""D99: the reference a restructuring of the NIMIWAE code is held to. It runs every growth form through the model, the rescoring, the
comparisons and a short training on a small frame, and keeps what came out; `diff` compares two such runs number by number.

  python -I nimiwae_golden.py data SRC DST            a small frame cut from SRC (240 TRAIN plots, 80 VAL plots)
  python -I nimiwae_golden.py make DATA OUT [--only models,score,compare,train,jax] [--jobs 6] [--g1 RUN_DIR ...]
  python -I nimiwae_golden.py diff REF NEW [--tol 0] [--tol-jax 1e-3]
  python -I nimiwae_golden.py selftest

models   every form under its frame rules: initial parameters, one batch's joint outputs and gradients, the age grid (PyTorch, one thread)
score    the same models saved as run folders, rescored through the command line (--rescore91; --rescore93 for the D93 runs)
compare  every comparison on those folders (--compare91 / 92 / 93 / 95 / 96 / 97 / 98)
train    one short epoch of every form with the PyTorch trainer; jax: the same with the JAX trainer (compared within --tol-jax)"""
import sys, os, json, math, shutil, subprocess, argparse
from concurrent.futures import ThreadPoolExecutor
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
P_ = dict(d90=True, pool=True, nohand=True)                      # the frame rules of the adopted setup (D91)
CEIL_ARMS, TRIG_ARMS = ('cra', 'cfa', 'csa'), ('crk', 'cfk', 'csk')
# run folder -> (growth form, frame rules). The names are the ones the comparisons read.
RUNS = {
    'd91_ref': ('flex', dict(d90=True, nbfate=True)), 'd90_nbfate': ('flex', dict(d90=True, nbfate=True)),
    'd91_pool': ('flex', P_), 'd91_pool_nf': ('flex', dict(d90=True, nbfate=True, pool=True)),
    **{f'd92_{g}': (g, P_) for g in ('crx', 'cr', 'cft', 'cftx', 'cfc', 'cfcx')},
    **{f'd92_{g}_yr': (g, dict(P_, evyr=True)) for g in ('crx', 'cftx', 'cfcx')},
    'd93_pp': ('flex', dict(P_, plotpool=True)), 'd93_pred': ('flex', P_), 'd93_pp_pred': ('flex', dict(P_, plotpool=True)),
    **{f'd95_{g}': (g, P_) for g in ('crp', 'cfp')}, **{f'd95_{g}': (g, dict(P_, evt=True)) for g in ('cre', 'cfe')},
    **{f'd96_{g}': (g, dict(P_, trig=True)) for g in ('crd', 'cfd')},
    **{f'd97_{g}': (g, dict(P_, ceil=True)) for g in CEIL_ARMS}, **{f'd97_{g}': (g, dict(P_, trig=True, ceil=True)) for g in TRIG_ARMS},
    **{f'd98_{g}': (g, dict(P_, hier=True)) for g in ('hir', 'hic')},
}
# model variants no run folder covers: the encoder / height / age options on the plain frame
VARIANTS = {f'v_age{int(a)}_{q}_{h}': dict(age=a, q=q, height=h)
            for a, q, h in ((True, 'gauss', 'gauss'), (True, 'flow', 'gauss'), (True, 'gauss', 't'), (False, 'gauss', 't'), (False, 'flow', 'gauss'))}
RUN93 = ('d92_cft', 'd93_pp', 'd93_pred', 'd93_pp_pred')        # the runs the D93 ruler is taken on (the first is the reference)
COMPARES = [['--compare91'], ['--compare92', '--ref92', 'd91_pool'], ['--compare93', '--ref93', 'd92_cft'], ['--compare95', '--ref95', 'd92_cft'],
            ['--compare96'], ['--compare97'], ['--compare98', '--ref98', 'd92_cft']]
CP = dict(delta={str(c): -0.17 for c in (1, 2, 3)} | {'4': -0.10, '5': -0.07}, w={str(c): 0.9 for c in (1, 2, 3)} | {'4': 1.0, '5': 1.0},
          m={str(c): -2.0 for c in range(1, 6)})
CONST = dict(age_coupling=CP, miss_eps=0.05, miss_rho=0.4, age_tail=dict(N=0.9, P=0.7))    # non-trivial calibrated constants, as the equivalence test
SKIP = ('run.log', 'done.json', 'q.json', 'model_e60.pt')         # not results (logs, timings) or inputs written by this script
TIME_KEYS = ('seconds', 'time', 'elapsed')
COMMAND = 'nimiwae70_cv.py'                                       # --legacy: the command of before D99 (nimiwae70_cv_legacy.py)


def cut_data(src, dst, n_train=240, n_val=80):
    """a small frame: every k-th plot of each split in sorted order (all states stay in), the other files as they are"""
    import pandas as pd
    os.makedirs(dst, exist_ok=True)
    s = pd.read_parquet(f'{src}/seq.parquet')
    keep = set()
    for split, n in (('train', n_train), ('val', n_val)):
        k = sorted(s[s.split == split].plot_key.unique())
        keep |= set(k[::max(len(k) // n, 1)][:n])
    s[s.plot_key.isin(keep)].to_parquet(f'{dst}/seq.parquet')
    for f in os.listdir(src):
        if f != 'seq.parquet' and os.path.isfile(f'{src}/{f}'): shutil.copy2(f'{src}/{f}', f'{dst}/{f}')
    print(f'{dst}: {len(keep)} plots, {int(s.plot_key.isin(keep).sum()):,} rows')


def _perturb(m, seed=1):
    """zero-initialised parameters moved off zero (flow weights a little, the others more), so that every branch has an effect; the
    disturbance gate and the tree effects are set so that both sides of each are exercised"""
    import torch
    g = torch.Generator().manual_seed(seed)
    with torch.no_grad():
        for k, p in m.named_parameters():
            if k.startswith('flow.'): p.add_(0.02 * torch.randn(p.shape, generator=g))
            elif p.abs().sum() == 0: p.add_(0.2 * torch.randn(p.shape, generator=g))
        if getattr(m, 'dist', False): m.g_net[-1].bias[0] = -0.3
        if getattr(m, 'ceil', False): m.c_net.bias[:2] = torch.tensor([0.4, -0.6])
        if getattr(m, 'hier', False):
            m.c_net.bias[:3] = torch.tensor([0.4, -0.6, 0.3]); m.h_ev.weight.add_(0.3 * torch.randn(m.h_ev.weight.shape, generator=g))
    return m


def make_models(data, out, names=None, package=False):
    """every run's and variant's model: the arrays -> OUT/models/NAME.npz, and (runs) the model as a checkpoint -> OUT/runs/NAME/f0_age1.
    package: the same parameters (the old model's, through the rename table) in the package's model on the package's tensors; its arrays
    are saved under the old names. Its initial values are not compared (D99 am. 4): the `init/` arrays are the old model's."""
    import torch, pandas as pd
    sys.path.insert(0, HERE)
    import nimiwae56 as M, nimiwae70 as A
    torch.set_num_threads(1); k = M.K_ + ['invyr']
    tr = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
    site = pd.read_parquet(f'{data}/site_refs.parquet'); ht = pd.read_parquet(f'{data}/ht_refs.parquet')
    plots = site.merge(tr[k + ['plot_key']].drop_duplicates(k), on=k).plot_key.drop_duplicates().sample(40, random_state=0)
    full = tr[tr.plot_key.isin(set(plots))].merge(ht, on=k, how='left')
    b = full.merge(site[k + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=k, how='left')
    b = b.merge(b[M.K_].drop_duplicates().sample(n=300, random_state=0), on=M.K_)
    M.set_context(full); os.makedirs(f'{out}/models', exist_ok=True)
    todo = {**{n: (g, f, {}) for n, (g, f) in RUNS.items()}, **{n: ('flex', {}, kw) for n, kw in VARIANTS.items()}}
    for name, (growth, frame, kw) in todo.items():
        if names and name not in names: continue
        _, v, _ = A.build(b, frame=dict(frame) or None); v.update(CONST)
        B, _, _ = A.build(b, v)                                   # the constants applied through the vocabulary, as every scoring build does
        torch.manual_seed(0); m = A.make_model(v, growth=growth, **{'age': True, 'q': 'flow', 'height': 't', **kw})
        arr = {f'init/{n}': t.detach().numpy().copy() for n, t in m.state_dict().items()}
        _perturb(m); m.eval()
        old_name = {n: n for n in m.state_dict()}
        if package:                                               # the same parameters in the package's model, on the package's tensors
            from nimiwae import tensors, records, legacy, model as package_model, posterior
            records.set_record_table(full)
            new = package_model.make_model(v, growth=growth, **{'age': True, 'q': 'flow', 'height': 't', **kw}); new.eval()
            new.load_state_dict(legacy.translate_state(m.state_dict(), growth))
            old_name = {legacy.parameter_name(n, growth): n for n in m.state_dict()}
            assert new.config == m.cfg, 'the package records another configuration'
            m, B = new, tensors.build_tensors(b, dict(v))[0]
        torch.manual_seed(0); o = m.joint(B, 4, dreg=True)
        if package: o = {old: o[new_key] for old, new_key in legacy.JOINT_KEYS.items() if new_key in o}
        arr.update({f'joint/{n}': t.detach().numpy() for n, t in o.items() if torch.is_tensor(t)})
        loss = -(torch.logsumexp(o['lw'], 0) - math.log(4)).mean() - (torch.softmax(o['lw'], 0).detach() ** 2 * o['lw_dreg']).sum(0).mean()
        loss.backward()
        arr.update({f'grad/{old_name[n]}': p.grad.numpy() for n, p in m.named_parameters() if p.grad is not None})
        if kw.get('age', True):
            torch.manual_seed(2)
            if package:
                with torch.no_grad(), posterior.AgeGrid(m, tensors.subset(B, slice(0, 64)), K=4, G=5) as ag: arr['grid/lw'] = ag.log_weights().numpy()
            else:
                with torch.no_grad(), A.AgeGrid(m, M.sub(B, slice(0, 64)), K=4, G=5) as ag: arr['grid/lw'] = ag.log_weights().numpy()
        np.savez(f'{out}/models/{name}.npz', **arr)
        if name in RUNS and not package:                          # the checkpoints are the reference's (old names), for every take
            d = f'{out}/runs/{name}/f0_age1'; os.makedirs(d, exist_ok=True)
            torch.save(dict(vocab=v, cfg=m.cfg, state=m.state_dict()), f'{d}/model_e60.pt')
            q = dict(q='flow', flow=m.cfg['flow'], d74=True, backend='jax', d76=True, d85=True, frame=dict(frame))
            if growth != 'flex': q['growth'] = growth
            json.dump(q, open(f'{d}/q.json', 'w'))
        print(f'model {name}: {growth}, frame {sorted(frame)}, {len(arr)} arrays', flush=True)


def _cli(args, log):
    """one command-line call, one thread; -> (exit code, number of tracebacks)"""
    env = dict(os.environ, OMP_NUM_THREADS='1', MKL_NUM_THREADS='1', XLA_PYTHON_CLIENT_PREALLOCATE='false')
    with open(log, 'w') as f: rc = subprocess.run([sys.executable, '-I', f'{HERE}/{COMMAND}'] + args, stdout=f, stderr=subprocess.STDOUT, env=env).returncode
    return rc, open(log).read().count('Traceback')


def _pool(tasks, jobs):
    """tasks: (label, args, log) -> all run; any failure stops the script after the batch"""
    def one(t):
        rc, tb = _cli(t[1], t[2]); print(f'{t[0]}: exit {rc}, tracebacks {tb}', flush=True); return rc == 0 and tb == 0
    with ThreadPoolExecutor(jobs) as ex: ok = list(ex.map(one, tasks))
    assert all(ok), f'{ok.count(False)} of {len(ok)} calls failed: see the logs under {os.path.dirname(tasks[0][2])}'


def make_score(data, out, jobs, g1):
    """the saved models rescored through the command line; the age rows the comparisons pair are copies of finished runs' (--g1)"""
    os.makedirs(f'{out}/log', exist_ok=True)
    for i, name in enumerate(RUNS): shutil.copy2(f'{g1[i % len(g1)]}', f'{out}/runs/{name}/f0_age1/g1_e60.parquet')
    common = ['--data', data, '--fold', '0', '--device', 'cpu', '--handle-trees', '150']
    _pool([(f'rescore91 {n}', common + ['--rescore91', f'{out}/runs/{n}'], f'{out}/log/rescore91_{n}.log') for n in RUNS], jobs)
    _pool([(f'rescore93 {n}', common + ['--rescore93', f'{out}/runs/{n}'], f'{out}/log/rescore93_{n}.log') for n in RUN93], jobs)


def make_compare(out):
    """every comparison, on copies of the run folders whose instance rows are cut to the instances every run scored: the models are
    untrained, so some give a tree no size at all, and a comparison refuses arms that score under 99.5 % of the reference's instances"""
    import pandas as pd
    key = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree', 'invyr', 'bench', 'plot_key']
    for rows, runs in (('rows91', list(RUNS)), ('rows93', list(RUN93))):
        tables = {n: pd.read_parquet(f'{out}/runs/{n}/f0_age1/{rows}_e60.parquet') for n in runs}
        common = None
        for t in tables.values():
            k = t[key].drop_duplicates(); common = k if common is None else common.merge(k, on=key)
        for n, t in tables.items():
            d = f'{out}/compare/{n}/f0_age1'; os.makedirs(d, exist_ok=True)
            t.merge(common, on=key).to_parquet(f'{d}/{rows}_e60.parquet')
            for f in os.listdir(f'{out}/runs/{n}/f0_age1'):
                if f.endswith('.json') or f.startswith(('g1_', 'design93_')): shutil.copy2(f'{out}/runs/{n}/f0_age1/{f}', f'{d}/{f}')
        print(f'{rows}: {len(common):,} instances scored by all {len(runs)} runs', flush=True)
    for c in COMPARES:
        rc, tb = _cli(['--out', f'{out}/compare'] + c, f'{out}/log/{c[0][2:]}.log'); print(f'{c[0]}: exit {rc}, tracebacks {tb}', flush=True)
        assert rc == 0 and tb == 0, f'{c[0]} failed: {out}/log/{c[0][2:]}.log'


def make_train(data, out, jobs, backend, names=None):
    """one short epoch of every form through the command line (checkpoint scoring included)"""
    os.makedirs(f'{out}/log', exist_ok=True); tasks, seen = [], set()
    for name, (growth, frame) in RUNS.items():
        if (growth, tuple(sorted(frame))) in seen or (names and name not in names): continue
        seen.add((growth, tuple(sorted(frame))))
        fl = [x for r in sorted(frame) if r not in ('ceil', 'hier') for x in (f'--{r}', '1')]      # ceil / hier follow the form
        args = ['--data', data, '--out', f'{out}/train_{backend}/{name}', '--fold', '0', '--age', '1', '--q', 'flow', '--d74', '1', '--d76', '1', '--trees', '150',
                '--ckpts', '1', '--curve-plots', '20', '--backend', backend, '--device', 'cpu', '--threads', '1', '--growth', growth] + fl
        tasks.append((f'train {backend} {name}', args, f'{out}/log/train_{backend}_{name}.log'))
    _pool(tasks, jobs)


def _load(p):
    """a result file as {key: array | scalar | string}"""
    if p.endswith('.npz'): return dict(np.load(p, allow_pickle=False))
    if p.endswith('.parquet'):
        import pandas as pd
        t = pd.read_parquet(p); o = {'__rows': len(t)}
        for c in t.columns: o[c] = t[c].to_numpy(float) if t[c].dtype.kind in 'fiub' else t[c].astype(str).to_numpy()
        return o
    if p.endswith('.json'):
        o = {}
        def walk(x, pre):
            if isinstance(x, dict):
                for k, v in x.items():
                    if k not in TIME_KEYS: walk(v, f'{pre}/{k}')
            elif isinstance(x, list):
                for i, v in enumerate(x): walk(v, f'{pre}[{i}]')
            else: o[pre] = x
        walk(json.load(open(p)), ''); return o
    if p.endswith('.pt') or p.endswith('.pkl'):
        import torch
        ck = torch.load(p, weights_only=False, map_location='cpu')
        return {f'state/{k}': v.numpy() for k, v in ck['state'].items()} if 'state' in ck else {}
    return {'__text': open(p).read()}


def _delta(a, b):
    """-> (largest absolute difference, largest relative difference) of two values of one key; inf where they cannot be compared"""
    if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
        a, b = np.asarray(a), np.asarray(b)
        if a.shape != b.shape: return math.inf, math.inf
        if a.dtype.kind not in 'fiub': return (0.0, 0.0) if (a == b).all() else (math.inf, math.inf)
        a, b = a.astype(np.float64), b.astype(np.float64)
        if not (np.isnan(a) == np.isnan(b)).all() or not (np.isinf(a) == np.isinf(b)).all(): return math.inf, math.inf
        ok = np.isfinite(a) & np.isfinite(b)
        if not (a[~ok & ~np.isnan(a)] == b[~ok & ~np.isnan(b)]).all(): return math.inf, math.inf
        if not ok.any(): return 0.0, 0.0
        d = np.abs(a[ok] - b[ok]); return float(d.max()), float(d.max() / (np.abs(a[ok]).max() + 1e-12))
    if isinstance(a, bool) or isinstance(b, bool) or a is None or b is None or isinstance(a, str) or isinstance(b, str):
        return (0.0, 0.0) if a == b and type(a) is type(b) else (math.inf, math.inf)
    a, b = float(a), float(b)
    if math.isnan(a) or math.isnan(b): return (0.0, 0.0) if math.isnan(a) and math.isnan(b) else (math.inf, math.inf)
    return abs(a - b), abs(a - b) / (abs(a) + 1e-12)


def diff(ref, new, tol=0.0, tol_jax=1e-3, tol_grad=None, log=print):
    """every result file of REF against the same file of NEW -> number of files that differ by more than the tolerance (relative; 0 = bit
    for bit). Files under train_jax are held to tol_jax; with tol_grad the gradients (`grad/` arrays) are held to it instead of tol
    (D99 am. 4). A file missing in NEW, or with other keys, differs."""
    bad, n = 0, 0
    for root, _, files in sorted(os.walk(ref)):
        for f in sorted(files):
            rel = os.path.relpath(f'{root}/{f}', ref)
            if f in SKIP or rel.startswith('log') or f.startswith('train_state') or f.endswith('.tmp'): continue
            n += 1; t = tol_jax if rel.startswith('train_jax') else tol
            if not os.path.exists(f'{new}/{rel}'): bad += 1; log(f'MISSING  {rel}'); continue
            a, b = _load(f'{root}/{f}'), _load(f'{new}/{rel}')
            if a.keys() != b.keys():
                bad += 1; log(f'KEYS     {rel}: only in the reference {sorted(a.keys() - b.keys())[:5]}, only in the new {sorted(b.keys() - a.keys())[:5]}'); continue
            limit = lambda k: tol_grad if tol_grad is not None and k.startswith('grad/') else t
            worst = max(((*_delta(a[k], b[k]), k) for k in a), key=lambda x: x[1] - limit(x[2]), default=(0.0, 0.0, None))
            if worst[2] is not None and worst[1] > limit(worst[2]): bad += 1; log(f'DIFFERS  {rel}: {worst[2]} by {worst[0]:.3g} (relative {worst[1]:.3g})')
    log(f'{n} files compared, {bad} differ' + ('' if bad else ': identical' if tol == 0 else f': within {tol:g}')); return bad


def selftest():
    """the comparison finds a changed number, a missing key, a missing file, a changed string and a NaN that moved, and passes on a copy"""
    import tempfile, pandas as pd
    with tempfile.TemporaryDirectory() as t:
        a, b = f'{t}/a', f'{t}/b'; os.makedirs(f'{a}/models'); os.makedirs(f'{a}/runs/x')
        np.savez(f'{a}/models/m.npz', w=np.arange(6, dtype=np.float32).reshape(2, 3), v=np.array([1.0, np.nan]))
        pd.DataFrame(dict(k=['p', 'q'], loss=[0.5, 0.25])).to_parquet(f'{a}/runs/x/rows.parquet')
        json.dump(dict(arms=dict(u=dict(size=0.1, ok=True, name='u')), seconds=3.0), open(f'{a}/runs/c.json', 'w'))
        quiet = lambda *x: None
        shutil.copytree(a, b); ok = diff(a, b, log=quiet) == 0
        json.dump(dict(arms=dict(u=dict(size=0.1, ok=True, name='u')), seconds=9.0), open(f'{b}/runs/c.json', 'w')); ok &= diff(a, b, log=quiet) == 0     # timings are not results
        np.savez(f'{b}/models/m.npz', w=np.arange(6, dtype=np.float32).reshape(2, 3) + np.float32(1e-6), v=np.array([1.0, np.nan]))
        ok &= diff(a, b, log=quiet) == 1 and diff(a, b, tol=1e-5, log=quiet) == 0
        np.savez(f'{b}/models/m.npz', w=np.arange(6, dtype=np.float32).reshape(2, 3), v=np.array([np.nan, 1.0])); ok &= diff(a, b, tol=1.0, log=quiet) == 1
        np.savez(f'{b}/models/m.npz', w=np.arange(6, dtype=np.float32).reshape(2, 3)); ok &= diff(a, b, log=quiet) == 1                                    # a key is gone
        shutil.copy2(f'{a}/models/m.npz', f'{b}/models/m.npz')
        json.dump(dict(arms=dict(u=dict(size=0.1, ok=True, name='w')), seconds=3.0), open(f'{b}/runs/c.json', 'w')); ok &= diff(a, b, tol=1.0, log=quiet) == 1
        shutil.copy2(f'{a}/runs/c.json', f'{b}/runs/c.json')
        pd.DataFrame(dict(k=['p', 'q'], loss=[0.5, 0.26])).to_parquet(f'{b}/runs/x/rows.parquet'); ok &= diff(a, b, log=quiet) == 1
        os.remove(f'{b}/runs/x/rows.parquet'); ok &= diff(a, b, log=quiet) == 1
    print('selftest:', 'PASS' if ok else 'FAIL'); return ok


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('cmd', choices=('data', 'make', 'diff', 'selftest')); ap.add_argument('a', nargs='?'); ap.add_argument('b', nargs='?')
    ap.add_argument('--only', default='models,score,compare,train'); ap.add_argument('--jobs', type=int, default=6); ap.add_argument('--g1', nargs='*', default=[])
    ap.add_argument('--names', default=''); ap.add_argument('--tol', type=float, default=0.0); ap.add_argument('--tol-jax', type=float, default=1e-3)
    ap.add_argument('--legacy', action='store_true', help='make: through the command of before D99'); ap.add_argument('--tol-grad', type=float, default=None); ap.add_argument('--package', action='store_true', help='make models: the package\'s model with the reference\'s parameters')
    a = ap.parse_args()
    if a.cmd == 'selftest': sys.exit(0 if selftest() else 1)
    if a.cmd == 'data': cut_data(a.a, a.b); sys.exit(0)
    if a.cmd == 'diff': sys.exit(1 if diff(a.a, a.b, a.tol, a.tol_jax, a.tol_grad) else 0)
    only = a.only.split(',')
    if a.legacy: COMMAND = 'nimiwae70_cv_legacy.py'
    chosen = set(a.names.split(',')) if a.names else None
    if 'models' in only: make_models(a.a, a.b, set(a.names.split(',')) if a.names else None, a.package)
    if 'score' in only: assert a.g1, '--g1 FILE ...: age rows of finished runs (g1_e*.parquet) for the comparisons to pair'; make_score(a.a, a.b, a.jobs, a.g1)
    if 'compare' in only: make_compare(a.b)
    if 'train' in only: make_train(a.a, a.b, a.jobs, 'torch', chosen)
    if 'jax' in only: make_train(a.a, a.b, a.jobs, 'jax', chosen)
