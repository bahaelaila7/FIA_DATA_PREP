"""D70 am. 15: cross-validation of the joint age model on TRAIN plots, self-contained for a GPU machine.
  python -I nimiwae70_cv.py --data data --out out/cv --fold 0 --age 1 --device cuda        one run: trains, tracks held-out plots by epoch, scores checkpoints
  python -I nimiwae70_cv.py --out out/cv --summary                                         pools the finished runs against the bars
Folds: crc32(plot_key|ncv) % 5, the D54 rule, on TRAIN plots. VAL carried design choices and TEST stays untouched. Monitor: 10 % of the fitting plots, crc32(plot_key|ncv-in) % 10 == 0, never trained on and never scored.
--d74 1 (D74): measured-age anchors on fit plots, the calibrated age-vigour coupling and the HTCD height model; its own --out (cv74).
--rescore-g1 SRC: score SRC's saved age-on checkpoints on both G1 sets (am. 17 and the D70 set), so cv72 and cv74 compare on the same trees.
--d76 1 (D76): a crew-miss rate for not-yet-listed trees at pre-debut subplot-level slots, fixed from the fit plots; its own --out (cv76flow).
--backend jax (D75; the default since D91 am. 1): train with nimiwae_jax (JAX / Flax NNX / optax), score with the same PyTorch code; its own --out.
--backend torch: the PyTorch trainer (needed for --censor mar, --layers / --width and --extend).
--q flow (D73): the proposal's non-age dimensions go through a conditional spline flow; give it its own --out, a run directory refuses a different q.
Schedule-Free AdamW, so the same run can be read at any epoch with no decay schedule tied to its length: epoch 12 of a 36-epoch run is a real 12-epoch model. The curve file answers overtraining directly: bound on fitted trees against bound on monitor trees."""
import sys, os, json, argparse, time, zlib, glob, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, torch
import nimiwae56 as M, nimiwae70 as A, nimiwae70_score as S

NF = 5
BARS = dict(G1_mae=9.4, G1_bias=2.0, G5=(0.75, 0.85), G6_size=1.05, G6_brier=0.005, G8=-0.005)

def split_plots(keys, fold):
    """-> held, monitor, fit: three disjoint lists of plot keys"""
    f = {k: zlib.crc32((k + '|ncv').encode()) % NF for k in keys}; i = {k: zlib.crc32((k + '|ncv-in').encode()) % 10 == 0 for k in keys}
    return [k for k in keys if f[k] == fold], [k for k in keys if f[k] != fold and i[k]], [k for k in keys if f[k] != fold and not i[k]]

@torch.no_grad()
def bound(m, B, k, dev, bs=512):
    """mean IWAE bound (nats per tree) and median ESS on one fixed tree set"""
    tot, n, ess = 0.0, 0, []
    for i in range(0, B['v'].shape[0], bs):
        o = m.joint({a: v.to(dev) for a, v in M.sub(B, slice(i, i + bs)).items()}, k); lw = o['lw']
        tot += (torch.logsumexp(lw, 0) - np.log(k)).sum().item(); n += lw.shape[1]; ess.append(1 / (torch.softmax(lw, 0) ** 2).sum(0))
    return tot / n, torch.cat(ess).median().item()

def run(a):
    d = f'{a.out}/f{a.fold}_age{a.age}'; os.makedirs(d, exist_ok=True)
    qc = dict(q=a.q, flow=dict(layers=a.flow_layers, hidden=a.flow_hidden, bins=a.flow_bins) if a.q == 'flow' else None, d74=bool(a.d74), backend=a.backend, d76=bool(a.d76))
    arch = A.arch_of(dict(layers=a.layers, d=a.width))
    if arch: qc['arch'] = arch                                                                # D82: recorded only off the default, so older run folders still match
    if a.d85: qc['d85'] = True                                                                 # D85: the same rule
    if a.censor != 'known': qc['censor'] = a.censor                                            # D89: recorded only off the default
    frame = {k: True for k, v in (('d90', a.d90), ('nbfate', a.nbfate), ('pool', a.pool), ('nohand', a.nohand), ('evyr', a.evyr), ('plotpool', a.plotpool), ('evt', a.evt), ('trig', a.trig), ('ceil', a.growth in M.CEIL), ('hier', a.growth in M.HIER)) if v}   # ceil (D97 am. 5): on with the forms that have a ceiling   # D90 / D91: frame rules, recorded only when on
    if frame: qc['frame'] = frame
    assert a.growth not in ('cre', 'cfe') or a.evt, '--growth cre / cfe needs --evt 1 (the event flag): without it no regime would ever change'
    assert not a.evt or a.growth in ('cre', 'cfe'), '--evt 1 is read only by --growth cre / cfe'   # D95: no unused rule in a run\'s record
    assert (a.growth in M.DIST) == bool(a.trig), f'--growth {" / ".join(M.DIST)} need --trig 1 (the event features the trigger\'s prior reads), and --trig 1 is read by nothing else'   # D96, D97
    if a.growth != 'flex': qc['growth'] = a.growth                                             # D92: recorded only off the default
    if a.k != 32: qc['k'] = a.k                                                               # D94: recorded only off the default
    if a.pred: qc['pred'] = True; assert a.backend == 'jax', 'the D93 predictive term is in the JAX trainer only'   # D93
    assert a.backend == 'torch' or arch is None, 'the JAX port covers the default network only (--backend torch for --layers / --width)'
    if os.path.exists(f'{d}/q.json'): assert {'d74': False, 'backend': 'torch', 'd76': False, **json.load(open(f'{d}/q.json'))} == qc, f'{d} holds a run with another setup: {open(f"{d}/q.json").read()}'
    elif os.path.exists(f'{d}/run.log'): assert a.q == 'gauss' and not a.d74 and a.backend == 'torch' and not a.d76, f'{d} holds a run from before D73 (Gaussian q, no D74, PyTorch)'
    json.dump(qc, open(f'{d}/q.json', 'w'))
    sp = f'{d}/train_state.{"pkl" if a.backend == "jax" else "pt"}'                         # resumable training state, saved after every epoch
    assert a.censor == 'known' or a.backend == 'torch', 'the JAX port covers the known design rule only'
    if a.extend:                                                                              # continue a finished (or stopped) run to max(ckpts): same setup, more epochs
        assert a.backend == 'torch' and os.path.exists(sp), f'--extend continues a saved PyTorch run: {sp} missing'
        done_ep = torch.load(sp, weights_only=False, map_location='cpu')['epoch'] + 1
        if done_ep >= max(int(x) for x in a.ckpts.split(',')): print('already done', d, f'({done_ep} epochs)'); return
        if os.path.exists(f'{d}/done.json'):                                                 # a finished run, extended now (an interrupted extension has no done.json)
            if not os.path.exists(f'{d}/train_state_e{done_ep}.pt'): shutil.copy2(sp, f'{d}/train_state_e{done_ep}.pt')   # the state the extension starts from, kept
            os.replace(f'{d}/done.json', f'{d}/done_e{done_ep}.json')
    if os.path.exists(f'{d}/done.json'): print('already done', d); return
    # a clean stop: `touch <arm folder>/STOP` (this run) or `touch <out's parent>/STOP` (every run under it), or SIGTERM: the epoch in progress
    # (and its scoring, at a checkpoint) finishes, the state is saved, and the same command resumes. Ctrl-C / SIGKILL stop at once and lose that epoch.
    stops = (f'{d}/STOP', os.path.join(os.path.dirname(os.path.abspath(a.out)), 'STOP')); asked = {'sig': False}
    for s_ in stops:                                                                          # a stop request still in place: say so and leave (75, as a stop), without a traceback
        if os.path.exists(s_): print(f'{d}: not started, {s_} exists (a stop request): remove it and rerun', flush=True); sys.exit(75)
    import signal; signal.signal(signal.SIGTERM, lambda *_: asked.update(sig=True))
    stop = lambda: asked['sig'] or any(os.path.exists(s_) for s_ in stops)
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')])       # TRAIN rows only: several runs load this at once
    site, planted = pd.read_parquet(f'{a.data}/site_refs.parquet'), pd.read_parquet(f'{a.data}/planted_refs.parquet'); site_old = pd.read_parquet(f'{a.data}/site_refs_d70.parquet')
    k = M.K_ + ['invyr']
    if a.d74: tr = tr.merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=k, how='left')        # HTCD for every slot it exists on (an input)
    held_k, mon_k, fit_k = split_plots(sorted(tr.plot_key.unique()), a.fold)
    if a.pool: M.set_context(tr)                                                              # D91: every tree reads its subplot's other records (fit, monitor and held plots alike)
    held, mon, fit = (tr[tr.plot_key.isin(set(x))] for x in (held_k, mon_k, fit_k))
    if a.d74 and a.age:                                                                       # anchors: fit plots only, age on only; held anchors are the G1 truth
        fit = fit.merge(site[k + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=k, how='left')
        assert 'anc_agedia' not in held and 'anc_agedia' not in mon
    log_f = open(f'{d}/run.log', 'a'); pr = lambda s: (print(f'[f{a.fold} age{a.age}] {s}', flush=True), log_f.write(s + '\n'), log_f.flush())
    pr(f'plots held {len(held_k):,}, monitor {len(mon_k):,}, fit {len(fit_k):,}')
    score_plots = held[held.plot_key.isin(pd.Series(held_k).sample(frac=a.score_frac, random_state=2))]; ckpts = sorted(int(x) for x in a.ckpts.split(',')); state = dict(curve=[], ckpt={}, Bm=None, Bt=None)
    if os.path.exists(sp):                                                                    # resuming: keep what earlier epochs wrote, append to it
        if os.path.exists(f'{d}/curve.json'): state['curve'] = json.load(open(f'{d}/curve.json'))
        if os.path.exists(f'{d}/scores.json'): state['ckpt'] = json.load(open(f'{d}/scores.json'))
        pr(f'resuming from {sp}: {len(state["curve"])} curve points and checkpoints {sorted(state["ckpt"])} kept')
    rng = np.random.default_rng(a.seed); mon_s = mon[mon.plot_key.isin(set(rng.permutation(mon_k)[:a.curve_plots]))]; fit_s = fit[fit.plot_key.isin(set(rng.permutation(fit_k)[:a.curve_plots]))]
    def hook(ep, m, h):
        if ep % a.curve_every and ep not in ckpts: return
        m.eval()
        if state['Bm'] is None: state['Bm'] = A.build(mon_s, m.vocab)[0]; state['Bt'] = A.build(fit_s.drop(columns=['anc_agedia'], errors='ignore'), m.vocab)[0]   # bounds without anchor terms, like the monitor
        dev = next(m.parameters()).device; lm, em = bound(m, state['Bm'], a.k, dev); lt, et = bound(m, state['Bt'], a.k, dev)
        state['curve'] = [c for c in state['curve'] if c['epoch'] != ep]                        # a resumed run may redo an epoch whose hook was cut short
        state['curve'].append(dict(epoch=ep, fit_bound=lt, monitor_bound=lm, gap=lt - lm, fit_ess=et, monitor_ess=em)); pr(json.dumps(state['curve'][-1])); json.dump(state['curve'], open(f'{d}/curve.json', 'w'), indent=0)
        if ep in ckpts:
            if 'age_coupling' in m.vocab and not os.path.exists(f'{d}/coupling.json'): json.dump(m.vocab['age_coupling'], open(f'{d}/coupling.json', 'w'), indent=1)
            if 'miss_eps' in m.vocab and not os.path.exists(f'{d}/miss.json'): json.dump(dict(eps=m.vocab['miss_eps']), open(f'{d}/miss.json', 'w'))   # D76: eps per fold (reported)
            if ('miss_rho' in m.vocab or 'age_tail' in m.vocab) and not os.path.exists(f'{d}/d85.json'): json.dump({x: m.vocab[x] for x in ('miss_rho', 'age_tail') if x in m.vocab}, open(f'{d}/d85.json', 'w'))   # D85: rho, sigma_L N / P
            ins = [] if frame else None                                                          # D90: end-benchmark instances for the paired bootstrap
            t0 = time.time(); o = dict(completion=S.completion(m, score_plots, inst=ins))
            if ins: pd.concat(ins).to_parquet(f'{d}/end_e{ep}.parquet')
            if a.age and ep == max(ckpts): o['completion_grid'] = S.completion(m, score_plots, age='grid')   # D77: as the products integrate age (reported)
            rows = []
            if a.age: o.update(S.age_scores(m, held, site, planted, planted_frac=a.planted_frac, site_old=site_old, rows=rows)); pd.concat(rows).to_parquet(f'{d}/g1_e{ep}.parquet')
            state['ckpt'][str(ep)] = o; json.dump(state['ckpt'], open(f'{d}/scores.json', 'w'), indent=1, default=float); pr(f'scored epoch {ep} in {time.time() - t0:.0f} s: {json.dumps(o, default=float)[:300]}')
            torch.save(dict(state={k: v.cpu() for k, v in m.state_dict().items()}, vocab=m.vocab, cfg=m.cfg), f'{d}/model_e{ep}.pt')
        m.train()
        if str(a.device).startswith('cuda'): torch.cuda.empty_cache()                         # PyTorch keeps freed scoring memory otherwise; JAX and other arms share the card
    if str(a.device).startswith('cuda'):                                                      # refuse to start on a card without room rather than fail at a checkpoint
        free, tot = (x / 2 ** 30 for x in torch.cuda.mem_get_info()); need = float(os.environ.get('NIMIWAE_MIN_FREE_GB', 10))
        pr(f'GPU memory: {free:.1f} of {tot:.1f} GB free (needs {need:g}; NIMIWAE_MIN_FREE_GB)')
        if free < need: pr(f'not started: {free:.1f} GB free on the GPU, {need:g} needed. Wait for the other run, or lower NIMIWAE_MIN_FREE_GB'); sys.exit(1)
    trainer = A.train
    if a.backend == 'jax':                                                                    # D75: the same training in JAX; scoring stays in PyTorch
        from nimiwae_jax import train as JT; trainer = JT.train
    t0 = time.time(); trainer(fit, epochs=max(ckpts), k=a.k, bs=a.bs, max_trees=a.trees, seed=a.seed, threads=a.threads, log=pr, age=bool(a.age), device=a.device, opt_name='sf', on_epoch=hook, q=qc['q'], flow=qc['flow'], d74=bool(a.d74), state_path=sp, d76=bool(a.d76), arch=arch, d85=bool(a.d85), **({'extend': True} if a.extend else {}), **({'censor': a.censor} if a.censor != 'known' else {}), **({'frame': frame} if frame else {}), **({'growth': a.growth} if a.growth != 'flex' else {}), **({'pred': True} if a.pred else {}), stop=stop)
    json.dump(dict(seconds=time.time() - t0), open(f'{d}/done.json', 'w')); pr(f'done {time.time() - t0:.0f} s')

def rescore(a):
    """score saved checkpoints of a finished run with the current code, without training: the age-off arm, which am. 16 does not change"""
    src, d = f'{a.rescore}/f{a.fold}_age{a.age}', f'{a.out}/f{a.fold}_age{a.age}'; os.makedirs(d, exist_ok=True)
    if os.path.exists(f'{d}/done.json'): print('already done', d); return
    assert not a.age, 'only the age-off arm is unchanged by am. 16; the age-on arm must be retrained'
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')]); held_k, _, _ = split_plots(sorted(tr.plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k))]
    score_plots = held[held.plot_key.isin(pd.Series(held_k).sample(frac=a.score_frac, random_state=2))]; out = {}
    for f in sorted(glob.glob(f'{src}/model_e*.pt'), key=lambda x: int(x.split('_e')[-1][:-3])):
        ep = f.split('_e')[-1][:-3]; m, _ = S.load(src, os.path.basename(f)); m.to(a.device); torch.manual_seed(0)
        out[ep] = dict(completion=S.completion(m, score_plots)); print(f'[f{a.fold} age0 rescore] epoch {ep}: {json.dumps(out[ep], default=float)[:200]}', flush=True)
    import shutil
    if os.path.exists(f'{src}/curve.json'): shutil.copy(f'{src}/curve.json', f'{d}/curve.json')
    json.dump(out, open(f'{d}/scores.json', 'w'), indent=1, default=float); json.dump(dict(rescored_from=src), open(f'{d}/done.json', 'w'))

def rescore_g1(a):
    """score the saved age-on checkpoints of a finished run on both G1 sets with the current code (no training): cv72 against cv74 on the same trees"""
    src, d = f'{a.rescore_g1}/f{a.fold}_age1', f'{a.out}/f{a.fold}_age1'; os.makedirs(d, exist_ok=True)
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')]); held_k, _, _ = split_plots(sorted(tr.plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k))]
    site, planted, site_old = (pd.read_parquet(f'{a.data}/{x}.parquet') for x in ('site_refs', 'planted_refs', 'site_refs_d70')); out = {}
    for f in sorted(glob.glob(f'{src}/model_e*.pt'), key=lambda x: int(x.split('_e')[-1][:-3])):
        ep = f.split('_e')[-1][:-3]; m, ck = S.load(src, os.path.basename(f)); m.to(a.device); rows = []
        assert not ck['cfg'].get('d74', False) and 'age_coupling' not in m.vocab, 'rescore-g1 is for runs without D74'
        out[ep] = S.age_scores(m, held, site, planted, planted_frac=a.planted_frac, site_old=site_old, rows=rows); pd.concat(rows).to_parquet(f'{d}/g1_e{ep}.parquet')
        print(f'[f{a.fold} rescore-g1] epoch {ep}: G1 {out[ep]["G1"]["mae_joint"]:.3f} (n {out[ep]["G1"]["n"]:,}), G1_d70 {out[ep]["G1_d70"]["mae_joint"]:.3f}', flush=True)
    json.dump(out, open(f'{d}/scores_g1.json', 'w'), indent=1, default=float); json.dump(dict(rescored_from=src), open(f'{d}/done_g1.json', 'w'))

def rescore_grid(a):
    """D77: completion with age on the exact grid (S.completion(age='grid'), what the products use) for the last saved age-on checkpoint of a finished
    run, on the same held inputs and score plots as its own scoring; written next to its scores as scores_grid.json (nothing else is touched)"""
    d = f'{a.rescore_grid}/f{a.fold}_age1'; qc = json.load(open(f'{d}/q.json')) if os.path.exists(f'{d}/q.json') else {}
    ep = str(max(int(x.split('_e')[-1][:-3]) for x in glob.glob(f'{d}/model_e*.pt'))); g = f'{d}/scores_grid.json'
    old = json.load(open(g)) if os.path.exists(g) else {}
    if ep in old: print('already scored', d, ep); return
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')]); k = M.K_ + ['invyr']
    if qc.get('d74'): tr = tr.merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=k, how='left')      # the inputs the run scored with
    held_k, _, _ = split_plots(sorted(tr.plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k))]
    score_plots = held[held.plot_key.isin(pd.Series(held_k).sample(frac=a.score_frac, random_state=2))]   # = run()'s score plots
    m, _ = S.load(d, f'model_e{ep}.pt'); m.to(a.device); t0 = time.time()
    old[ep] = S.completion(m, score_plots, age='grid'); json.dump(old, open(g, 'w'), indent=1, default=float)
    print(f'[f{a.fold} rescore-grid] epoch {ep} in {time.time() - t0:.0f} s: {json.dumps(old[ep], default=float)}', flush=True)

def grid_completion(run, f, e):
    """the D77 grid completion of run's age-on fold f at epoch e: from its own scoring, else from rescore_grid; None if neither"""
    s = json.load(open(f'{run}/f{f}_age1/scores.json')).get(str(e), {}) if os.path.exists(f'{run}/f{f}_age1/scores.json') else {}
    if 'completion_grid' in s: return s['completion_grid']
    g = f'{run}/f{f}_age1/scores_grid.json'
    return json.load(open(g)).get(str(e)) if os.path.exists(g) else None

D74_BARS = dict(g1_gain=0.2, g1_fold_worse=0.2, g1_bias=2.0, g5=(0.75, 0.85), resid_slope=0.5)

def compare(a):
    """D74's pre-registered bars: cv74 (a.out) against cv72 rescored on both G1 sets (a.compare), same folds, epoch by epoch. G6 / G8 come from
    cv74's own summary (age on vs age off, both with the D74 height model)."""
    R = {}
    for e in sorted({int(x) for f in glob.glob(f'{a.out}/f*_age1/scores.json') for x in json.load(open(f))}):
        fo = {}
        for f in range(NF):
            p74, p72 = f'{a.out}/f{f}_age1/scores.json', f'{a.compare}/f{f}_age1/scores_g1.json'
            if not (os.path.exists(p74) and os.path.exists(p72)): continue
            s74, s72 = json.load(open(p74)).get(str(e)), json.load(open(p72)).get(str(e))
            if s74 and s72: fo[f] = dict(g1_74=s74['G1']['mae_joint'], g1_72=s72['G1']['mae_joint'], bias_74=s74['G1']['bias_joint'], direct_74=s74['G1']['mae_direct'], g5_74=s74['G5']['cover80'],
                                       g1d70_74=s74['G1_d70']['mae_joint'], g1d70_72=s72['G1_d70']['mae_joint'])
        if not fo: continue
        rows = pd.concat([pd.read_parquet(x) for x in glob.glob(f'{a.out}/f*_age1/g1_e{e}.parquet')]); c = rows[rows.af_shift != 0]
        y = np.log(c.truth.to_numpy()) - np.log(c.q50.to_numpy()); X = np.column_stack([np.ones(len(c)), c.lrate.to_numpy()]); sl = float(np.linalg.lstsq(X, y, rcond=None)[0][1]) if len(c) > 50 else None
        cps = [json.load(open(x)) for x in glob.glob(f'{a.out}/f*_age1/coupling.json')]; dl = float(np.mean([cp['delta']['3'] for cp in cps])) if cps else None
        gain = np.mean([v['g1_72'] - v['g1_74'] for v in fo.values()])
        bars = dict(G1_gain=bool(gain >= D74_BARS['g1_gain'] and all(v['g1_74'] - v['g1_72'] <= D74_BARS['g1_fold_worse'] for v in fo.values())),
                    G1_bias=bool(abs(np.mean([v['bias_74'] for v in fo.values()])) <= D74_BARS['g1_bias']), G1_direct=bool(np.mean([v['g1_74'] for v in fo.values()]) <= np.mean([v['direct_74'] for v in fo.values()])),
                    G5=bool(D74_BARS['g5'][0] <= np.mean([v['g5_74'] for v in fo.values()]) <= D74_BARS['g5'][1]),
                    residual_slope=bool(sl is not None and dl is not None and abs(sl) <= D74_BARS['resid_slope'] * abs(dl)))
        R[e] = dict(folds=fo, mean_gain_G1=float(gain), residual_slope=sl, delta_c3=dl, n_coupled_G1=int(len(c)), bars=bars)
    json.dump(R, open(f'{a.out}/d74_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float)[:5000])
    print('G6 / G8: see the cv74 --summary (age on vs age off within cv74).')

D76_BARS = dict(primary=0.0010, g1_worse=0.05, g1_bias=2.0, g5=(0.75, 0.85), brier_worse=0.002, size_ratio=1.01, resid_slope=0.5)   # pre-registered in D76

def compare_d76(a):
    """D76's pre-registered bars: --out (cv76flow) against --d76-base (cv74flow), same folds, epoch by epoch.
    Primary: gatepull_e{epoch}.json of --out and of the base (nimiwae70_gatepull.py; only files over all held plots of all five folds, as trained,
    count): the pooled subplot share below -2 falls from the base's value to <= 0.10 %.
    No harm, on means over the age-on folds present in both runs (adoption needs all five): G1 mean MAE (both link sets) not worse by more than
    0.05 yr, |G1 median-bias mean| <= 2, G5 coverage 0.75-0.85, E1 / E2 / E3 Brier not worse by more than 0.002, size MAE not worse by more than 1 %,
    the D74 residual slope <= 0.5 |delta|. Reported: eps per fold, the same completion deltas for the age-off arm, the D70-set bias and coverage."""
    b = a.d76_base; R = {}
    for e in sorted({int(x) for f in glob.glob(f'{a.out}/f*_age1/scores.json') for x in json.load(open(f))}):
        fo = {}
        for f in range(NF):
            for arm in (1, 0):
                p6, p4 = f'{a.out}/f{f}_age{arm}/scores.json', f'{b}/f{f}_age{arm}/scores.json'
                if not (os.path.exists(p6) and os.path.exists(p4)): continue
                s6, s4 = json.load(open(p6)).get(str(e)), json.load(open(p4)).get(str(e))
                if not (s6 and s4): continue
                c6, c4 = s6['completion'], s4['completion']; r = dict(dE1=c6['E1'] - c4['E1'], dE2=c6['E2'] - c4['E2'], dE3=c6['E3'] - c4['E3'], size_ratio=c6['mae_lD'] / c4['mae_lD'])
                if arm: r.update(g1_76=s6['G1']['mae_joint'], g1_74=s4['G1']['mae_joint'], g1d70_76=s6['G1_d70']['mae_joint'], g1d70_74=s4['G1_d70']['mae_joint'],
                                 bias_76=s6['G1']['bias_joint'], g5_76=s6['G5']['cover80'], bias_d70_76=s6['G1_d70']['bias_joint'], g5_d70_76=s6['G5_d70']['cover80'])
                fo[f'f{f}_age{arm}'] = r
        on = {k: v for k, v in fo.items() if k.endswith('age1')}; off = {k: v for k, v in fo.items() if k.endswith('age0')}
        if not on: continue
        mean = lambda d, x: float(np.mean([v[x] for v in d.values()])) if d else None
        gf = [f'{a.out}/{k}/g1_e{e}.parquet' for k in sorted(on)]; gf = [x for x in gf if os.path.exists(x)]   # the same folds as the other bars
        rows = pd.concat([pd.read_parquet(x) for x in gf]) if gf else pd.DataFrame(dict(af_shift=[], truth=[], q50=[], lrate=[]))
        c = rows[rows.af_shift != 0]; y = np.log(c.truth.to_numpy()) - np.log(c.q50.to_numpy()); X = np.column_stack([np.ones(len(c)), c.lrate.to_numpy()])
        sl = float(np.linalg.lstsq(X, y, rcond=None)[0][1]) if len(c) > 50 else None
        cps = [json.load(open(f'{a.out}/{k}/coupling.json')) for k in sorted(on) if os.path.exists(f'{a.out}/{k}/coupling.json')]
        dl = float(np.mean([cp['delta']['3'] for cp in cps])) if cps else None
        gp = {r_: json.load(open(f'{r_}/gatepull_e{e}.json')) if os.path.exists(f'{r_}/gatepull_e{e}.json') else None for r_ in (a.out, b)}
        full = lambda g: g is not None and g['frac'] == 1.0 and sorted(g['folds']) == [str(f) for f in range(NF)] and g.get('eps_scale', 1.0) == 1.0 and g['epoch'] == e
        prim = {r_: (g['pooled']['subplot']['share_below_-2'] if full(g) else None) for r_, g in gp.items()}
        same_trees = bool(full(gp[a.out]) and full(gp[b]) and all(gp[a.out]['folds'][f]['subplot']['n'] == gp[b]['folds'][f]['subplot']['n'] for f in gp[b]['folds']))   # data-defined population
        g1w = mean(on, 'g1_76') - mean(on, 'g1_74'); g1dw = mean(on, 'g1d70_76') - mean(on, 'g1d70_74')
        bars = dict(complete=bool(len(on) == NF and len(gf) == NF and len(cps) == NF),
                    primary=bool(same_trees and prim[a.out] < prim[b] and prim[a.out] <= D76_BARS['primary']),
                    G1=bool(g1w <= D76_BARS['g1_worse'] and g1dw <= D76_BARS['g1_worse']), G1_bias=bool(abs(mean(on, 'bias_76')) <= D76_BARS['g1_bias']),
                    G5=bool(D76_BARS['g5'][0] <= mean(on, 'g5_76') <= D76_BARS['g5'][1]),
                    brier=bool(max(mean(on, 'dE1'), mean(on, 'dE2'), mean(on, 'dE3')) <= D76_BARS['brier_worse']), size=bool(mean(on, 'size_ratio') <= D76_BARS['size_ratio']),
                    residual_slope=bool(sl is not None and dl is not None and abs(sl) <= D76_BARS['resid_slope'] * abs(dl)))
        eps = {os.path.basename(os.path.dirname(x)): json.load(open(x))['eps'] for x in sorted(glob.glob(f'{a.out}/f*_age*/miss.json'))}
        gr = {f: (grid_completion(a.out, f, e), grid_completion(b, f, e)) for f in range(NF)}; gr = {f: v for f, v in gr.items() if None not in v}
        grid = dict(n_folds=len(gr), **{x: (float(np.mean([v[0][x] - v[1][x] for v in gr.values()])) if gr else None) for x in ('E1', 'E2', 'E3')},
                    size_ratio=float(np.mean([v[0]['mae_lD'] / v[1]['mae_lD'] for v in gr.values()])) if gr else None)   # D77, reported: deltas out - base
        R[e] = dict(grid_completion_reported=grid, folds=fo, n_folds_age1=len(on), n_folds_age0=len(off), primary_share_below_m2={'out': prim[a.out], 'base': prim[b]}, primary_same_trees=same_trees, G1_worse=g1w, G1_d70_worse=g1dw,
                    age_on={x: mean(on, x) for x in ('dE1', 'dE2', 'dE3', 'size_ratio', 'bias_76', 'g5_76', 'bias_d70_76', 'g5_d70_76')},
                    age_off_reported={x: mean(off, x) for x in ('dE1', 'dE2', 'dE3', 'size_ratio')}, residual_slope=sl, n_coupled_G1=int(len(c)), delta_c3=dl, eps=eps,
                    bars=bars, adopt=bool(all(bars.values())))
    json.dump(R, open(f'{a.out}/d76_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float)[:6000])
    for e in R:
        if None in R[e]['primary_share_below_m2'].values(): print(f'epoch {e}: the primary needs nimiwae70_gatepull.py --epoch {e} on --out and on the base (all folds, --frac 1)')
        if not R[e]['bars']['complete']: print(f'epoch {e}: {R[e]["n_folds_age1"]} of {NF} age-on folds in both runs: no adoption')

D82_ARMS = ('base', 'deep', 'wide', 'alltrees')
D82_RULE = dict(bound=0.05, e1=0.002, size=1.01, g1=0.05)       # pre-registered (D82): epoch 24, fold 0, against base

def _hist(d):
    """the per-epoch training records of a run (its run.log JSON lines with a loss)"""
    out = []
    for line in open(f'{d}/run.log'):
        if line.startswith('{') and '"loss"' in line: out.append(json.loads(line[:line.rindex('}') + 1]))
    return out

def compare82(a, epoch=24):
    """D82: the capacity / data probe. Each arm against base at `epoch` on fold 0: monitor bound gain >= 0.05 nats / tree, E1 not worse by more than
    0.002, size MAE ratio <= 1.01, G1 not worse by more than 0.05 yr. Reported: epoch 12, the all-trees arm at equal optimizer steps, seconds per epoch,
    peak GPU memory, the fit - monitor gap."""
    R, base = {}, None
    for arm in D82_ARMS:
        d = f'{a.out}/d82_{arm}/f0_age1'
        if not os.path.exists(f'{d}/scores.json'): R[arm] = None; continue
        sc, cu, hi = json.load(open(f'{d}/scores.json')), json.load(open(f'{d}/curve.json')), _hist(d)
        cb = {r['epoch']: r for r in cu}; e = str(epoch)
        r = dict(epochs_scored=sorted(sc, key=int), monitor_bound={k: cb[k]['monitor_bound'] for k in (12, epoch) if k in cb}, gap={k: cb[k]['gap'] for k in (12, epoch) if k in cb},
                 E1={k: sc[k]['completion']['E1'] for k in ('12', e) if k in sc}, size={k: sc[k]['completion']['mae_lD'] for k in ('12', e) if k in sc},
                 E2={k: sc[k]['completion']['E2'] for k in ('12', e) if k in sc}, E3={k: sc[k]['completion']['E3'] for k in ('12', e) if k in sc},
                 G1={k: sc[k]['G1']['mae_joint'] for k in ('12', e) if k in sc}, steps_per_epoch=hi[-1].get('steps') if hi else None,
                 seconds_per_epoch=float(np.median([h['seconds'] for h in hi if 'seconds' in h])) if any('seconds' in h for h in hi) else None,
                 gpu_mem_gb=max((h.get('gpu_mem_gb', 0) for h in hi), default=None), curve={k: cb[k]['monitor_bound'] for k in sorted(cb)})
        gp = f'{a.out}/d82_{arm}/gatepull_e24_probe.json'                                # reported: fold-0 gate pulls at epoch 24 (the tabled D76 question)
        if os.path.exists(gp): g = json.load(open(gp))['pooled']['subplot']; r['gatepull_fold0'] = dict(n=g['n'], below_2=g['below_-2'], share_below_2=g['share_below_-2'])
        R[arm] = r
    b = R.get('base'); e = str(epoch)
    if not b or epoch not in b['monitor_bound'] or e not in b['E1']: print(json.dumps(R, indent=1, default=float)); print(f'base has no epoch {epoch} yet'); return R
    wins = {}
    for arm in D82_ARMS[1:]:
        r = R[arm]
        if not r or epoch not in r['monitor_bound'] or e not in r['E1']: wins[arm] = None; continue
        c = dict(bound_gain=r['monitor_bound'][epoch] - b['monitor_bound'][epoch], e1_worse=r['E1'][e] - b['E1'][e], size_ratio=r['size'][e] / b['size'][e], g1_worse=r['G1'][e] - b['G1'][e])
        c['wins'] = bool(c['bound_gain'] >= D82_RULE['bound'] and c['e1_worse'] <= D82_RULE['e1'] and c['size_ratio'] <= D82_RULE['size'] and c['g1_worse'] <= D82_RULE['g1'])
        wins[arm] = c
    at = R.get('alltrees')
    if at and at['steps_per_epoch'] and b['steps_per_epoch']:                           # reported: all trees at the base's optimizer steps
        eq = epoch * b['steps_per_epoch'] / at['steps_per_epoch']; ce = min(at['curve'], key=lambda k: abs(k - eq))
        R['alltrees_equal_steps'] = dict(equivalent_epoch=eq, nearest_curve_epoch=ce, monitor_bound=at['curve'][ce], base_monitor_bound=b['monitor_bound'][epoch])
    ok = {k: v for k, v in wins.items() if v and v['wins']}
    R['rule'] = wins; R['winners'] = sorted(ok, key=lambda k: -ok[k]['bound_gain'])
    R['chosen'] = (['alltrees'] if 'alltrees' in ok else []) + [x for x in R['winners'] if x != 'alltrees'][:1]
    R['note'] = 'both data and a capacity arm won: their combination is untested' if len(R['chosen']) == 2 else ''
    R['gatepull_fold0'] = {k: (R[k] or {}).get('gatepull_fold0') for k in D82_ARMS}
    json.dump(R, open(f'{a.out}/d82_compare.json', 'w'), indent=1, default=float); print(json.dumps({k: R[k] for k in ('rule', 'winners', 'chosen', 'note', 'gatepull_fold0')} | ({'alltrees_equal_steps': R['alltrees_equal_steps']} if 'alltrees_equal_steps' in R else {}), indent=1, default=float))
    return R

D86_ARMS = ('alltrees', 'deep', 'wide', 'deepwide')
D86_RULE = dict(bound=0.05, e1=0.002, size=1.01, g1=0.05, gap=0.05, prefer=0.05)   # pre-registered (D86): epoch 48, fold 0, against alltrees

def compare86(a, epoch=48, prev=36):
    """D86: capacity round 2. Each arm against alltrees at `epoch` on fold 0: D82's rule (monitor bound gain >= 0.05 nats / tree, E1 not worse by more
    than 0.002, size MAE ratio <= 1.01, G1 not worse by more than 0.05 yr) and no overfitting (monitor bound at `epoch` >= at `prev`, fit - monitor gap
    at most 0.05 above the reference's). Choice: the largest gain; a winner with fewer parameters within 0.05 nats of it is preferred. Reported: gains
    24 -> 36 -> 48, seconds / steps / GPU memory, G5 per checkpoint, fold-0 gate pulls at `epoch` (tag d86), eps / rho / sigma_L (identical across arms).
    Epoch 48 is the D86 rule; any other epoch (an extended run) is a reading against the reference's previous scored checkpoint: arms without the
    epoch are left out, no choice, 'meets_criteria' instead of 'wins', written to d86_compare_e{epoch}.json."""
    reading = epoch != 48
    if reading:                                                                               # prev = the reference's last scored checkpoint before `epoch`
        rs = f'{a.out}/d86_alltrees/f0_age1/scores.json'
        if not os.path.exists(rs): sys.exit('D86: no alltrees scores: no reading')
        before = [int(x) for x in json.load(open(rs)) if int(x) < epoch]
        if not before: sys.exit(f'D86: alltrees has no checkpoint before {epoch}')
        prev = max(before)
    R, e = {}, str(epoch)
    for arm in D86_ARMS:
        d = f'{a.out}/d86_{arm}/f0_age1'
        if not os.path.exists(f'{d}/scores.json'): R[arm] = None; continue
        sc, cu, hi = json.load(open(f'{d}/scores.json')), json.load(open(f'{d}/curve.json')), _hist(d); cb = {r['epoch']: r for r in cu}
        ck = f'{d}/model_e{epoch}.pt' if os.path.exists(f'{d}/model_e{epoch}.pt') else f'{d}/model_e48.pt'   # parameter count: any checkpoint of the arm
        npar = sum(v.numel() for v in torch.load(ck, weights_only=False, map_location='cpu')['state'].values()) if os.path.exists(ck) else None
        r = dict(epochs_scored=sorted(sc, key=int), monitor_bound={k: cb[k]['monitor_bound'] for k in (24, 36, 48, prev, epoch) if k in cb}, gap={k: cb[k]['gap'] for k in (24, 36, 48, prev, epoch) if k in cb},
                 E1={k: sc[k]['completion']['E1'] for k in sc}, E2={k: sc[k]['completion']['E2'] for k in sc}, E3={k: sc[k]['completion']['E3'] for k in sc},
                 size={k: sc[k]['completion']['mae_lD'] for k in sc}, G1={k: sc[k]['G1']['mae_joint'] for k in sc}, G5={k: sc[k]['G5']['cover80'] for k in sc},
                 params=npar, steps_per_epoch=hi[-1].get('steps') if hi else None,
                 seconds_per_epoch=float(np.median([h['seconds'] for h in hi if 'seconds' in h])) if any('seconds' in h for h in hi) else None,
                 gpu_mem_gb=max((h.get('gpu_mem_gb', 0) for h in hi), default=None), curve={k: cb[k]['monitor_bound'] for k in sorted(cb)})
        mb = r['monitor_bound']; r['gain_24_36'] = mb[36] - mb[24] if 24 in mb and 36 in mb else None; r['gain_36_48'] = mb[48] - mb[36] if 36 in mb and 48 in mb else None
        if reading: r['gain_prev_epoch'] = dict(prev=prev, epoch=epoch, gain=mb[epoch] - mb[prev] if prev in mb and epoch in mb else None)
        r['calibrated'] = {**(json.load(open(f'{d}/miss.json')) if os.path.exists(f'{d}/miss.json') else {}), **(json.load(open(f'{d}/d85.json')) if os.path.exists(f'{d}/d85.json') else {})}
        gp = f'{a.out}/d86_{arm}/gatepull_e{epoch}_d86.json'
        if os.path.exists(gp): g = json.load(open(gp))['pooled']['subplot']; r['gatepull_fold0'] = dict(n=g['n'], below_2=g['below_-2'], share_below_2=g['share_below_-2'])
        R[arm] = r
    b = R.get('alltrees')
    if not b or epoch not in b['monitor_bound'] or e not in b['E1']: print(json.dumps(R, indent=1, default=float)); sys.exit(f'D86: alltrees has no epoch {epoch} yet: no comparison')
    cal = [json.dumps(R[x]['calibrated'], sort_keys=True) for x in D86_ARMS if R[x]]
    R['calibration_identical'] = len(set(cal)) == 1
    wins = {}
    for arm in D86_ARMS[1:]:
        r = R[arm]
        if not r or epoch not in r['monitor_bound'] or prev not in r['monitor_bound'] or e not in r['E1']: wins[arm] = None; continue
        c = dict(bound_gain=r['monitor_bound'][epoch] - b['monitor_bound'][epoch], e1_worse=r['E1'][e] - b['E1'][e], size_ratio=r['size'][e] / b['size'][e], g1_worse=r['G1'][e] - b['G1'][e],
                 still_rising=r['monitor_bound'][epoch] >= r['monitor_bound'][prev], gap_excess=r['gap'][epoch] - b['gap'][epoch])
        c['wins'] = bool(c['bound_gain'] >= D86_RULE['bound'] and c['e1_worse'] <= D86_RULE['e1'] and c['size_ratio'] <= D86_RULE['size'] and c['g1_worse'] <= D86_RULE['g1']
                         and c['still_rising'] and c['gap_excess'] <= D86_RULE['gap'])
        if reading: c['meets_criteria'] = c.pop('wins')                                     # a reading, not a verdict
        wins[arm] = c
    if any(v is None for v in wins.values()) and not reading: print(json.dumps(R, indent=1, default=float)); sys.exit(f'D86: arms without epochs {prev} and {epoch} scored: {[k for k, v in wins.items() if v is None]}: no comparison')
    ok = {k: v for k, v in wins.items() if v and v.get('wins')}; R['rule'] = wins
    if reading: ok = {}                                                                       # a reading: the verdict is D86's at 48
    if reading: R['chosen'] = None; R['note'] = f'reading at epoch {epoch} (extended run), not the D86 rule (epoch 48)'
    elif ok:
        best = max(ok.values(), key=lambda v: v['bound_gain'])['bound_gain']
        near = [k for k in ok if ok[k]['bound_gain'] >= best - D86_RULE['prefer']]
        R['chosen'] = min(near, key=lambda k: (R[k]['params'] if R[k]['params'] is not None else float('inf'), -ok[k]['bound_gain']))
    elif not reading: R['chosen'] = 'alltrees'
    R['winners'] = sorted(ok, key=lambda k: -ok[k]['bound_gain'])
    R['readings'] = {k: dict(params=(R[k] or {}).get('params'), gain_24_36=(R[k] or {}).get('gain_24_36'), gain_36_48=(R[k] or {}).get('gain_36_48'), gain_prev_epoch=(R[k] or {}).get('gain_prev_epoch'), G5=(R[k] or {}).get('G5'),
                             seconds_per_epoch=(R[k] or {}).get('seconds_per_epoch'), gpu_mem_gb=(R[k] or {}).get('gpu_mem_gb'), gatepull_fold0=(R[k] or {}).get('gatepull_fold0')) for k in D86_ARMS}
    json.dump(R, open(f'{a.out}/d86_compare' + (f'_e{epoch}' if reading else '') + '.json', 'w'), indent=1, default=float)
    print(json.dumps({k: R[k] for k in ('rule', 'winners', 'chosen', 'calibration_identical', 'readings') + (('note',) if reading else ())}, indent=1, default=float))
    return R

D90_NOHARM = dict(brier=0.002, size_ratio=1.01, g1=0.05)          # D90: the D86 no-harm bars

def _brier(p, y): return float(np.mean((np.asarray(p, float) - np.asarray(y, float)) ** 2)) if len(p) else float('nan')

def boot_gain(a, b, pa, pb, y, rng, n=1000):
    """paired plot bootstrap of Brier(a) - Brier(b) (positive = b better): the point gain and its 5 / 95 % over resampled plots"""
    keys = a.plot_key.to_numpy(); u, inv = np.unique(keys, return_inverse=True)
    da = (a[pa].to_numpy(float) - a[y].to_numpy(float)) ** 2; db = (b[pb].to_numpy(float) - b[y].to_numpy(float)) ** 2
    sa, sb, cnt = np.bincount(inv, da, len(u)), np.bincount(inv, db, len(u)), np.bincount(inv, minlength=len(u)).astype(float)
    gains = []
    for _ in range(n):
        w = np.bincount(rng.integers(0, len(u), len(u)), minlength=len(u)).astype(float)
        gains.append(((w * sa).sum() - (w * sb).sum()) / max((w * cnt).sum(), 1.0))
    return dict(gain=float((sa.sum() - sb.sum()) / max(cnt.sum(), 1.0)), p05=float(np.quantile(gains, 0.05)), p95=float(np.quantile(gains, 0.95)), n=int(cnt.sum()), plots=int(len(u)))

def compare90(a, epoch=60):
    """D90's pre-registered bars (fold 0, epoch 60): `frame` vs `d86_alltrees` no harm; `nbfate` vs `frame`: E2 on fire instances and E3 on
    instances whose counted neighbours were at least half recorded dead or cut improve (paired plot bootstrap, 1,000 resamples, 5th percentile of
    the Brier gain > 0), and no harm. Writes OUT/d90_compare.json."""
    e = str(epoch); sc = {}
    for arm in ('d86_alltrees', 'd90_frame', 'd90_nbfate'):
        p = f'{a.out}/{arm}/f0_age1/scores.json'
        assert os.path.exists(p) and e in json.load(open(p)), f'{p} has no epoch {e}'
        s = json.load(open(p))[e]; c = s['completion']
        sc[arm] = dict(E1=c['E1'], E2=c['E2'], E3=c['E3'], size=c['mae_lD'], G1=s['G1']['mae_joint'], **{k: c.get(k) for k in ('E2_fire', 'E2_fire_n', 'E3_fire', 'E3_fire_n', 'E2_nbgone', 'E2_nbgone_n', 'E3_nbgone', 'E3_nbgone_n')})
    def noharm(new, ref):
        r = dict(e1_worse=new['E1'] - ref['E1'], e2_worse=new['E2'] - ref['E2'], e3_worse=new['E3'] - ref['E3'], size_ratio=new['size'] / ref['size'], g1_worse=new['G1'] - ref['G1'])
        r['pass'] = bool(max(r['e1_worse'], r['e2_worse'], r['e3_worse']) <= D90_NOHARM['brier'] and r['size_ratio'] <= D90_NOHARM['size_ratio'] and r['g1_worse'] <= D90_NOHARM['g1'])
        return r
    K = M.K_ + ['invyr']
    fr, nb = (pd.read_parquet(f'{a.out}/{arm}/f0_age1/end_e{e}.parquet') for arm in ('d90_frame', 'd90_nbfate'))
    j = fr.merge(nb[K + ['nim_pE', 'nim_pDie', 'nim_pCut']], on=K, suffixes=('_a', '_b'))
    assert len(j) == len(fr) == len(nb), f'the two arms scored different instances ({len(fr)}, {len(nb)}, joined {len(j)})'
    for s_ in ('a', 'b'): j[f'sh_{s_}'] = j[f'nim_pCut_{s_}'] / (j[f'nim_pCut_{s_}'] + j[f'nim_pDie_{s_}']).clip(lower=1e-9)
    rng = np.random.default_rng(0)
    f2 = j[j.fire & j.truth_E.notna()]; g3 = j[j.nbgone & (j.truth_E == 0) & j.truth_cut.notna()]
    prim = dict(E2_fire=boot_gain(f2, f2, 'nim_pE_a', 'nim_pE_b', 'truth_E', rng), E3_nbgone=boot_gain(g3, g3, 'sh_a', 'sh_b', 'truth_cut', rng))
    for v in prim.values(): v['pass'] = bool(v['n'] > 0 and v['p05'] > 0)
    R = dict(epoch=epoch, scores=sc, frame_vs_d86=noharm(sc['d90_frame'], sc['d86_alltrees']), nbfate_vs_frame_noharm=noharm(sc['d90_nbfate'], sc['d90_frame']),
             nbfate_primary=prim, bars=D90_NOHARM)
    R['verdict'] = dict(frame_no_harm=R['frame_vs_d86']['pass'], nbfate_adopt=bool(prim['E2_fire']['pass'] and prim['E3_nbgone']['pass'] and R['nbfate_vs_frame_noharm']['pass']))
    if a.data:                                                                                  # reported: held trees whose inputs the frame rule changed
        tr = pd.read_parquet(f'{a.data}/seq.parquet', columns=['plot_key', 'split', 'statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree', 'd90_meas', 'd90_cut'], filters=[('split', '==', 'train')])
        held_k = set(split_plots(sorted(tr.plot_key.unique()), 0)[0]); h = tr[tr.plot_key.isin(held_k)]
        R['held_trees_changed'] = int(h[h.d90_meas | h.d90_cut][M.K_].drop_duplicates().shape[0]); R['held_trees'] = int(h[M.K_].drop_duplicates().shape[0])
    json.dump(R, open(f'{a.out}/d90_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))
    return R

def rescore_e1(a):
    """D90 am. 3 (no training): E1 instance rows of a finished run's checkpoint, on the held plots the run scored ('scored') and on the held plots
    it never scored ('unused'), for several scoring seeds -> RUN/f0_age1/e1_e{epoch}.parquet"""
    ep = a.compare_epoch or 60; d = f'{a.rescore_e1}/f{a.fold}_age1'; out = f'{d}/e1_e{ep}.parquet'
    if os.path.exists(out): print('already done', out); return
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')])
    tr = tr.merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=M.K_ + ['invyr'], how='left')      # as run() with D74
    held_k, _, _ = split_plots(sorted(tr.plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k))]
    sk = set(pd.Series(held_k).sample(frac=a.score_frac, random_state=2)); m, _ = S.load(d, f'model_e{ep}.pt'); m.to(a.device); rows = []
    for part, pl in (('scored', held[held.plot_key.isin(sk)]), ('unused', held[~held.plot_key.isin(sk)])):
        for seed in (0, 1, 2):
            r = S.e1_rows(m, pl, seed=seed).assign(part=part); rows.append(r)
            print(f'[rescore-e1 {a.rescore_e1}] {part} seed {seed}: n {len(r):,}, Brier {float(((r.nim_pE - r.truth_E) ** 2).mean()):.4f}', flush=True)
    pd.concat(rows).to_parquet(out + '.tmp'); os.replace(out + '.tmp', out)

def compare_e1(a):
    """D90 am. 3: the E1 difference nbfate - frame with its noise: per part and pooled, the mean over scoring seeds, the spread across seeds, and
    a paired plot bootstrap (1,000 resamples) of the seed-averaged squared errors. Writes OUT/d90_e1.json. Harm is established when the pooled
    5th percentile is above 0; this reading does not change D90's verdict."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'part', 'seed']
    f, n = (pd.read_parquet(f'{a.out}/{arm}/f0_age1/e1_e{ep}.parquet') for arm in ('d90_frame', 'd90_nbfate'))
    j = f.merge(n[K + ['nim_pE']], on=K, suffixes=('_f', '_n')); assert len(j) == len(f) == len(n), 'the two arms scored different E1 instances'
    j['se_f'] = (j.nim_pE_f - j.truth_E) ** 2; j['se_n'] = (j.nim_pE_n - j.truth_E) ** 2; rng = np.random.default_rng(0); R = {}
    for nm, x in (('scored', j[j.part == 'scored']), ('unused', j[j.part == 'unused']), ('pooled', j)):
        by_seed = x.groupby('seed').apply(lambda g: float(g.se_n.mean() - g.se_f.mean()), include_groups=False)
        t = x.groupby(M.K_ + ['invyr', 'part', 'plot_key'], as_index=False)[['se_f', 'se_n']].mean()        # seed-averaged, per instance
        u, inv = np.unique(t.plot_key.to_numpy(), return_inverse=True); dd = np.bincount(inv, (t.se_n - t.se_f).to_numpy(), len(u)); cnt = np.bincount(inv, minlength=len(u)).astype(float)
        g = [];
        for _ in range(1000):
            w = np.bincount(rng.integers(0, len(u), len(u)), minlength=len(u)).astype(float); g.append((w * dd).sum() / max((w * cnt).sum(), 1.0))
        R[nm] = dict(n=int(len(t)), plots=int(len(u)), frame=float(t.se_f.mean()), nbfate=float(t.se_n.mean()), diff=float(dd.sum() / cnt.sum()),
                     p05=float(np.quantile(g, 0.05)), p95=float(np.quantile(g, 0.95)), diff_by_seed=by_seed.round(5).tolist(), seed_sd=float(by_seed.std()))
    R['harm_established'] = bool(R['pooled']['p05'] > 0); R['epoch'] = ep
    json.dump(R, open(f'{a.out}/d90_e1.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def rescore91(a):
    """D91 (no training): the run's checkpoint scored on ALL held plots with 3 scoring seeds; instance rows with losses -> RUN/f0_age1/rows91_e{epoch}.parquet"""
    ep = a.compare_epoch or 60; d = f'{a.rescore91}/f{a.fold}_age1'; out = f'{d}/rows91_e{ep}.parquet'
    import pyarrow.parquet as pq
    rd = f'{d}/readings92_e{ep}.json'; gr_ = json.load(open(f'{d}/q.json')).get('growth'); dist, ceil, hier = gr_ in M.DIST, gr_ in M.CEIL, gr_ in M.HIER
    rows_done = os.path.exists(out) and os.path.getmtime(out) >= os.path.getmtime(f'{d}/model_e{ep}.pt') and 'yrs_back' in pq.read_schema(out).names   # rows older than the checkpoint, or without the D92 columns, are redone
    def cur(p):                                                                               # readings taken with latents from the model's prior (D92 am. 13); a D96 run needs its handle readings
        r = json.load(open(p)); return r.get('latents') == S.READ_LATENTS and (not dist or 'handle' in r) and (not ceil or 'ceiling' in r) and (not hier or 'prior' in r)   # a D97 run needs its ceiling readings, a D98 run its prior readings
    read_done = rows_done and os.path.exists(rd) and os.path.getmtime(rd) >= os.path.getmtime(out) and cur(rd)   # the readings follow the rows
    if read_done: print('already done', out); return
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=M.K_ + ['invyr'], how='left')
    held_k, _, _ = split_plots(sorted(tr.plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k))]; del tr
    m, _ = S.load(d, f'model_e{ep}.pt'); m.to(a.device)
    if M.pool_rules(m.vocab)[0]: M.set_context(held)
    if rows_done: rows = pd.read_parquet(out); print(f'[rescore91 {a.rescore91}] rows kept, readings redone', flush=True)   # a run that stopped between the rows and the readings
    else:
        rows = []
        for seed in (0, 1, 2):
            r = S.rows91(m, held, seed=seed); rows.append(r)
            print(f'[rescore91 {a.rescore91}] seed {seed}: ' + ', '.join(f'{b} {v:.4f}' for b, v in r.groupby('bench').loss.mean().items()), flush=True)
        rows = pd.concat(rows); rows.to_parquet(out + '.tmp'); os.replace(out + '.tmp', out)
    R = dict(latents=S.READ_LATENTS, size_by_distance=S.size_by_distance(rows[rows.bench == 'size']), growth=S.growth_readings(m, held))   # D92 readings (the first: the registered diagnostic)
    if m.dist: R['handle'] = S.readings96(m, held, n_trees=a.handle_trees)                  # D96: the handle bar's quantity and the trigger's readings
    if m.ceil: R['ceiling'] = S.readings97(m, held, n_trees=a.handle_trees)                 # D97: the ceilings and their tree effect
    if m.hier: R['prior'] = S.readings98(m, held, n_trees=a.handle_trees)                   # D98: the population's parts, the caps, the tree effects, the responses
    json.dump(R, open(rd + '.tmp', 'w'), indent=1, default=float); os.replace(rd + '.tmp', rd); print(json.dumps(R, indent=1, default=float))

def rescore93(a):
    """D93 ruler (no training): the run's checkpoint on the fold's held plots AND the VAL plots, 3 scoring seeds -> RUN/f0_age1/rows93_e{epoch}.parquet
    (the labelled benchmarks' instance rows), design93_e{epoch}.parquet (the pre-debut slots of subplot-level trees: P(exists), sharpness, width)
    and ruler93_e{epoch}.json (the design check by distance, the D92 readings)."""
    ep = a.compare_epoch or 60; d = f'{a.rescore93}/f{a.fold}_age1'; out, des = f'{d}/rows93_e{ep}.parquet', f'{d}/design93_e{ep}.parquet'
    import pyarrow.parquet as pq
    if (all(os.path.exists(x) and os.path.getmtime(x) >= os.path.getmtime(f'{d}/model_e{ep}.pt') for x in (out, des, f'{d}/ruler93_e{ep}.json'))
            and 'val' in pq.read_schema(out).names and 'bound_k100' in json.load(open(f'{d}/ruler93_e{ep}.json'))): print('already done', out); return   # files of an earlier ruler version are redone
    tr = pd.read_parquet(f'{a.data}/seq.parquet', filters=[('split', 'in', ['train', 'val'])]).merge(pd.read_parquet(f'{a.data}/ht_refs.parquet'), on=M.K_ + ['invyr'], how='left')
    held_k, _, _ = split_plots(sorted(tr[tr.split == 'train'].plot_key.unique()), a.fold); held = tr[tr.plot_key.isin(set(held_k)) | (tr.split == 'val')]; del tr
    assert not (set(held[held.split == 'val'].plot_key) & set(held[held.split == 'train'].plot_key)), 'a plot is in two splits'
    m, _ = S.load(d, f'model_e{ep}.pt'); m.to(a.device)
    if M.pool_rules(m.vocab)[0]: M.set_context(held)
    print(f'[rescore93 {a.rescore93}] plots: held {held[held.split == "train"].plot_key.nunique():,}, val {held[held.split == "val"].plot_key.nunique():,}', flush=True)
    rows = []
    for seed in (0, 1, 2):
        r = S.rows91(m, held, seed=seed); rows.append(r)
        print(f'[rescore93 {a.rescore93}] seed {seed}: ' + ', '.join(f'{b} {v:.4f}' for b, v in r.groupby('bench').loss.mean().items()), flush=True)
    vk = set(held[held.split == 'val'].plot_key); rows = pd.concat(rows); rows['val'] = rows.plot_key.isin(vk)   # which plots are VAL: the comparison also reports the fold's held plots alone
    rows.to_parquet(out + '.tmp'); os.replace(out + '.tmp', out)
    slots, R = S.design_rows(m, held); slots.to_parquet(des + '.tmp'); os.replace(des + '.tmp', des)
    # the held-out bound at one K for every run (the training curve's bound uses the run's own K, so runs trained at different K cannot be compared on it)
    hs = held[held.split == 'train']; kb = hs[M.K_].drop_duplicates().sample(min(20000, hs[M.K_].drop_duplicates().shape[0]), random_state=0)
    Bb, _, _ = m.build(hs.merge(kb, on=M.K_), m.vocab); torch.manual_seed(0); lb, eb = bound(m, Bb, 100, a.device)
    R = dict(design=R, bound_k100=dict(trees=int(Bb['v'].shape[0]), bound=lb, median_effective_draws=eb), size_by_distance=S.size_by_distance(rows[rows.bench == 'size']), growth=S.growth_readings(m, held), latents=S.READ_LATENTS)
    json.dump(R, open(f'{d}/ruler93_e{ep}.json', 'w'), indent=1, default=float); print(json.dumps(R['design'], indent=1, default=float))

def _growth(rd):
    """the growth readings of a rescoring file, if they were taken with latents from the model's prior; readings from before D92 am. 13 used
    z ~ N(0, 1), latents the model does not use, and are withdrawn (a rerun of the POST step redoes them, the rows are kept)"""
    if not os.path.exists(rd): return None
    r = json.load(open(rd)); return r.get('growth') if r.get('latents') == S.READ_LATENTS else dict(withdrawn='taken with z ~ N(0, 1), not the model\'s prior (D92 am. 13): rerun the POST step to redo the readings')

def compare95(a):
    """D95 bars (registered): the constrained forms OUT/d95_{crp,cfp,cre,cfe} against the base and control --ref95 (d92_cft) at epoch 60, paired plot
    bootstrap over seed-averaged instance losses (rows91). NO HARM is the bar (a gain is not required: the constraint is the aim). Walk crp, cfp,
    cre, cfe: the first arm without harm is the incumbent; a later arm without harm replaces it only if it beats it (5th percentile of the gain
    above 0 on E1 or size). None without harm: the base stays. Writes OUT/d95_compare.json (`winner`: the run D94 goes on with)."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); refn = a.ref95; assert refn, '--ref95 RUN (the base run folder name under OUT, d92_cft)'
    def rows(arm):
        r = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet')
        return r.groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'))
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    ref, gref = rows(refn), g1(refn); ORDER = ('d95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe'); R = dict(epoch=ep, bars=D91_BARS, base=refn, arms={})
    for arm in ORDER:
        if not os.path.exists(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet'): continue
        x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the base\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(gref, g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        m_['E2_fire'] = _boot91(x[(x.bench == 'E2') & (x.fire_a > 0)], rng); m_['E3_nbgone'] = _boot91(x[(x.bench == 'E3') & (x.nbgone_a > 0)], rng)
        hi = {b: m_[b]['diff_p95'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p95']}; bar = {'E1': D91_BARS['brier'], 'E2': D91_BARS['brier'], 'E3': D91_BARS['brier'], 'size': D91_BARS['size'], 'G1': D91_BARS['g1']}
        harmed = sorted(b for b in bar if hi[b] > bar[b]); gains = {'E1': bool(m_['E1']['diff_p95'] < 0), 'size': bool(m_['size']['ratio_p95'] < 0)}
        xs = x[x.bench == 'size'].merge(pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet', columns=K + ['plot_key', 'yrs_back', 'yrs_next']).drop_duplicates(K + ['plot_key']), on=K + ['plot_key'])
        rd = f'{a.out}/{arm}/f0_age1/readings92_e{ep}.json'
        R['arms'][arm] = dict(no_harm=not harmed, passes=not harmed, harmed_bars=harmed, gains=gains, measures=m_, size_by_distance=S.size_by_distance(xs.rename(columns={'la': 'base', 'lb': 'arm'}), cols=('base', 'arm')),
                              growth=_growth(rd), instances_both=int(len(x)), instances_base=int(len(ref)))
    ok = [k for k in ORDER if k in R['arms'] and R['arms'][k]['no_harm']]; R['winner'] = ok[0] if ok else refn; R['challenges'] = {}
    for arm in ok[1:]:
        x = pair(rows(R['winner']), rows(arm), K + ['plot_key']); c_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'size')}
        won = bool(c_['E1']['diff_p95'] < 0 or c_['size']['ratio_p95'] < 0); R['challenges'][f'{arm}_vs_{R["winner"]}'] = dict(measures=c_, replaces=won)
        if won: R['winner'] = arm
    R['adopt'] = R['winner']                                                                    # the key the watcher and the bundle read
    json.dump(R, open(f'{a.out}/d95_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def compare96(a):
    """D96 bars (registered): OUT/d96_crd against its control --ref96-cr (d92_cr) and OUT/d96_cfd against --ref96-cf (d92_cft) at epoch 60:
    no harm on the D91 ruler (paired plot bootstrap over seed-averaged instance losses), and the handle bar (the posterior share with g > 0 on
    intervals with no recorded event at most S.HANDLE_BAR, from the arm's rescoring). An arm that meets both is the form D94 goes on with; if
    both do, the one with the lower size error (paired; cfd if the interval includes 0). An arm that meets the handle bar but not the accuracy
    bars is listed as `undecided`: the cost is the finding and the decision is taken separately. Writes OUT/d96_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); CTRL = {'d96_crd': a.ref96_cr or 'd92_cr', 'd96_cfd': a.ref96_cf or 'd92_cft'}
    have = lambda r: os.path.exists(f'{a.out}/{r}/f0_age1/rows91_e{ep}.parquet')
    def rows(arm):
        r = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet')
        return r.groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'))
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    bar = {'E1': D91_BARS['brier'], 'E2': D91_BARS['brier'], 'E3': D91_BARS['brier'], 'size': D91_BARS['size'], 'G1': D91_BARS['g1']}
    R = dict(epoch=ep, bars=D91_BARS, handle_bar=S.HANDLE_BAR, controls=CTRL, arms={})
    for arm, ctl in CTRL.items():
        if not have(arm): continue
        assert have(ctl), f'{arm}: its control {ctl} is not rescored (rows91_e{ep}.parquet)'
        ref = rows(ctl); x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the control\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(g1(ctl), g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        m_['E2_fire'] = _boot91(x[(x.bench == 'E2') & (x.fire_a > 0)], rng); m_['E3_nbgone'] = _boot91(x[(x.bench == 'E3') & (x.nbgone_a > 0)], rng)
        hi = {b: m_[b]['diff_p95'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p95']}; harmed = sorted(b for b in bar if hi[b] > bar[b])
        against = {}
        for o in ('d92_cft', 'd92_cr', 'd95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe'):                # reported: the same paired differences against the other forms
            if o != ctl and have(o): y = pair(rows(o), rows(arm), K + ['plot_key']); against[o] = {b: _boot91(y[y.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}
        xs = x[x.bench == 'size'].merge(pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet', columns=K + ['plot_key', 'yrs_back', 'yrs_next']).drop_duplicates(K + ['plot_key']), on=K + ['plot_key'])
        rdp = f'{a.out}/{arm}/f0_age1/readings92_e{ep}.json'; rd = json.load(open(rdp)); hd = rd.get('handle'); assert hd is not None, f'{arm}: its rescoring carries no handle readings (rescore it with this code)'
        hok = bool(hd['handle_ok']); nh = not harmed
        R['arms'][arm] = dict(control=ctl, no_harm=nh, harmed_bars=harmed, handle_ok=hok, quiet_on_share=hd['quiet_on_share'], passes=nh and hok,
                              status='pass' if nh and hok else 'handle holds, accuracy bars not met' if hok else 'handle bar not met', measures=m_, against=against,
                              size_by_distance=S.size_by_distance(xs.rename(columns={'la': 'control', 'lb': 'arm'}), cols=('control', 'arm')), growth=_growth(rdp), handle=hd,
                              instances_both=int(len(x)), instances_control=int(len(ref)))
    ok = [k for k, v in R['arms'].items() if v['passes']]; R['winner'] = ok[0] if len(ok) == 1 else None
    if len(ok) == 2:
        y = pair(rows('d96_cfd'), rows('d96_crd'), K + ['plot_key']); c_ = _boot91(y[y.bench == 'size'], rng); R['crd_against_cfd_size'] = c_
        R['winner'] = 'd96_crd' if c_['ratio_p95'] < 0 else 'd96_cfd'
    R['adopt'] = R['winner']; R['undecided'] = [k for k, v in R['arms'].items() if v['handle_ok'] and not v['no_harm']]
    json.dump(R, open(f'{a.out}/d96_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def compare98(a):
    """D98 bars (registered): OUT/d98_hir and OUT/d98_hic against the control --ref98 (d92_cft) at epoch 60: no harm on the D91 ruler (paired
    plot bootstrap over seed-averaged instance losses). An arm that meets the bars is the form D94 goes on with; both: hir, the simpler,
    unless hic is clearly lower on size (paired). An arm that misses only the size bar is listed as `undecided` with its cost (decided
    separately). Writes OUT/d98_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); ctl = a.ref98 or 'd92_cft'
    have = lambda r: os.path.exists(f'{a.out}/{r}/f0_age1/rows91_e{ep}.parquet'); cache = {}; assert have(ctl), f'the control {ctl} is not rescored (rows91_e{ep}.parquet)'
    def rows(arm):
        if arm not in cache: cache[arm] = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet').groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'))
        return cache[arm]
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    bar = {'E1': D91_BARS['brier'], 'E2': D91_BARS['brier'], 'E3': D91_BARS['brier'], 'size': D91_BARS['size'], 'G1': D91_BARS['g1']}
    R = dict(epoch=ep, bars=D91_BARS, control=ctl, arms={}); ref = rows(ctl)
    for arm in ('d98_hir', 'd98_hic'):
        if not have(arm): continue
        x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the control\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(g1(ctl), g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        m_['E2_fire'] = _boot91(x[(x.bench == 'E2') & (x.fire_a > 0)], rng); m_['E3_nbgone'] = _boot91(x[(x.bench == 'E3') & (x.nbgone_a > 0)], rng)
        hi = {b: m_[b]['diff_p95'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p95']}; harmed = sorted(b for b in bar if hi[b] > bar[b])
        against = {}
        for o in ('d92_cr', 'd95_crp', 'd95_cre', 'd96_crd', 'd97_csa', 'd97_cra', 'd97_cfa', 'd97_csk', 'd97_crk', 'd97_cfk'):
            if have(o): y = pair(rows(o), rows(arm), K + ['plot_key']); against[o] = {b: _boot91(y[y.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}
        xs = x[x.bench == 'size'].merge(pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet', columns=K + ['plot_key', 'yrs_back', 'yrs_next']).drop_duplicates(K + ['plot_key']), on=K + ['plot_key'])
        rd = json.load(open(f'{a.out}/{arm}/f0_age1/readings92_e{ep}.json')); pr = rd.get('prior'); assert pr is not None, f'{arm}: its rescoring lacks the prior readings (rescore it with this code)'
        R['arms'][arm] = dict(no_harm=not harmed, passes=not harmed, harmed_bars=harmed, status='pass' if not harmed else 'size bar only' if harmed == ['size'] else 'accuracy bars not met', measures=m_, against=against,
                              size_error=m_['size']['arm'], size_cost=m_['size']['ratio'], size_by_distance=S.size_by_distance(xs.rename(columns={'la': 'control', 'lb': 'arm'}), cols=('control', 'arm')), prior=pr,
                              instances_both=int(len(x)), instances_control=int(len(ref)))
    ok = [k for k, v in R['arms'].items() if v['passes']]; R['passing'] = ok; R['winner'] = ok[0] if ok else None
    if len(ok) == 2:
        c_ = _boot91((lambda t: t[t.bench == 'size'])(pair(rows('d98_hir'), rows('d98_hic'), K + ['plot_key'])), rng); R['hic_against_hir_size'] = c_; R['winner'] = 'd98_hic' if c_['ratio_p95'] < 0 else 'd98_hir'
    R['adopt'] = R['winner']; R['undecided'] = [k for k, v in R['arms'].items() if v['harmed_bars'] == ['size']]
    json.dump(R, open(f'{a.out}/d98_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

D97_ARMS = dict(d97_csk='cr', d97_crk='cr', d97_cfk='cf', d97_csa='cr', d97_cra='cr', d97_cfa='cf')   # arm -> its control's family; the three with the trigger first

def compare97(a):
    """D97 bars (registered): the forms with one ceiling per tree, each against the free control of its family (--ref97-cr, d92_cr: csk, crk, csa,
    cra; --ref97-cf, d92_cft: cfk, cfa) at epoch 60: no harm on the D91 ruler and, for the three arms with the trigger, the handle bar. Among
    the arms that meet their bars: one with the trigger before one without, then the lowest size error (their paired differences reported).
    Against D96's winner, if OUT/d96_compare.json names one: the lower size error, the D97 arm if the paired interval includes 0. An arm with
    the trigger that meets the handle bar but not the accuracy bars is listed as `undecided` (decided separately). Writes OUT/d97_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); ctl_of = dict(cr=a.ref97_cr or 'd92_cr', cf=a.ref97_cf or 'd92_cft')
    have = lambda r: os.path.exists(f'{a.out}/{r}/f0_age1/rows91_e{ep}.parquet'); cache = {}
    def rows(arm):
        if arm not in cache: cache[arm] = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet').groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'))
        return cache[arm]
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    bar = {'E1': D91_BARS['brier'], 'E2': D91_BARS['brier'], 'E3': D91_BARS['brier'], 'size': D91_BARS['size'], 'G1': D91_BARS['g1']}
    R = dict(epoch=ep, bars=D91_BARS, handle_bar=S.HANDLE_BAR, controls={k: ctl_of[v] for k, v in D97_ARMS.items()}, arms={})
    for arm, fam in D97_ARMS.items():
        if not have(arm): continue
        ctl = ctl_of[fam]; trig = arm[-1] == 'k'; assert have(ctl), f'{arm}: its control {ctl} is not rescored (rows91_e{ep}.parquet)'
        ref = rows(ctl); x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the control\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(g1(ctl), g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        m_['E2_fire'] = _boot91(x[(x.bench == 'E2') & (x.fire_a > 0)], rng); m_['E3_nbgone'] = _boot91(x[(x.bench == 'E3') & (x.nbgone_a > 0)], rng)
        hi = {b: m_[b]['diff_p95'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p95']}; harmed = sorted(b for b in bar if hi[b] > bar[b])
        against = {}
        for o in ('d92_cft', 'd92_cr', 'd95_crp', 'd95_cfp', 'd95_cre', 'd95_cfe', 'd96_crd', 'd96_cfd'):
            if o != ctl and have(o): y = pair(rows(o), rows(arm), K + ['plot_key']); against[o] = {b: _boot91(y[y.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}
        xs = x[x.bench == 'size'].merge(pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet', columns=K + ['plot_key', 'yrs_back', 'yrs_next']).drop_duplicates(K + ['plot_key']), on=K + ['plot_key'])
        rdp = f'{a.out}/{arm}/f0_age1/readings92_e{ep}.json'; rd = json.load(open(rdp)); hd = rd.get('handle'); cl = rd.get('ceiling')
        assert cl is not None and (hd is not None or not trig), f'{arm}: its rescoring lacks the ceiling or the handle readings (rescore it with this code)'
        hok = bool(hd['handle_ok']) if trig else None; nh = not harmed; passes = nh and (hok is not False)
        R['arms'][arm] = dict(control=ctl, trigger=trig, no_harm=nh, harmed_bars=harmed, handle_ok=hok, quiet_on_share=hd['quiet_on_share'] if trig else None, passes=passes,
                              status='pass' if passes else 'accuracy bars not met' if not trig else 'handle holds, accuracy bars not met' if hok else 'handle bar not met', measures=m_, against=against,
                              size_error=m_['size']['arm'], size_by_distance=S.size_by_distance(xs.rename(columns={'la': 'control', 'lb': 'arm'}), cols=('control', 'arm')), growth=_growth(rdp), handle=hd, ceiling=cl,
                              instances_both=int(len(x)), instances_control=int(len(ref)))
    ok = [k for k, v in R['arms'].items() if v['passes']]; pool = [k for k in ok if R['arms'][k]['trigger']] or ok
    R['passing'] = ok; R['winner97'] = min(pool, key=lambda k: R['arms'][k]['size_error']) if pool else None; R['winner'] = R['winner97']
    R['paired_size_among_passing'] = {f'{y_}_against_{x_}': _boot91((lambda t: t[t.bench == 'size'])(pair(rows(x_), rows(y_), K + ['plot_key'])), rng) for i, x_ in enumerate(pool) for y_ in pool[i + 1:]}
    p96 = f'{a.out}/d96_compare.json'; w96 = json.load(open(p96)).get('winner') if os.path.exists(p96) else None
    if w96 and have(w96):                                                                        # D96's winner: the lower size error; the D97 arm if the paired interval includes 0
        if R['winner97'] is None: R['winner'] = w96
        else:
            c_ = _boot91((lambda t: t[t.bench == 'size'])(pair(rows(w96), rows(R['winner97']), K + ['plot_key'])), rng); R['against_d96_winner'] = dict(d96=w96, size=c_)
            if c_['ratio_p05'] > 0: R['winner'] = w96
    R['adopt'] = R['winner']; R['undecided'] = [k for k, v in R['arms'].items() if v['trigger'] and v['handle_ok'] and not v['no_harm']]
    json.dump(R, open(f'{a.out}/d97_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def compare93(a):
    """D93 bars (registered): arms OUT/d93_{pp,pred,pp_pred} against the reference run --ref93 at epoch 60 on the D93 ruler (rows93: held + VAL
    plots). No harm as D91 (G1 from the checkpoints' age rows); gain: 5th percentile of the gain above 0 on E1 or size. Walk pp, pred, pp_pred.
    Readings: sharpness and width on the pre-debut slots of subplot-level trees (paired), the design check. An arm that passes while its
    P(exists) leaves the microplot range where the reference's does not is flagged and not adopted here. Writes OUT/d93_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); refn = a.ref93; assert refn, '--ref93 RUN (the reference run folder name under OUT)'
    # --arms NAME[@EPOCH],...: the arms in their walk order, each at its own epoch (default: the reference's, --compare-epoch); D94 uses it
    spec = [x.split('@') for x in (a.arms or 'd93_pp,d93_pred,d93_pp_pred').split(',')]; ORDER = tuple(x[0] for x in spec); AEP = {x[0]: int(x[1]) if len(x) > 1 else ep for x in spec}; AEP[refn] = ep
    P = lambda arm, f: f'{a.out}/{arm}/f0_age1/{f}_e{AEP[arm]}'
    rows = lambda arm: pd.read_parquet(P(arm, 'rows93') + '.parquet').groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), val=('val', 'first'))
    def g1(arm):
        g = pd.read_parquet(P(arm, 'g1') + '.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    des = lambda arm: pd.read_parquet(P(arm, 'design93') + '.parquet'); rul = lambda arm: json.load(open(P(arm, 'ruler93') + '.json'))['design']; bnd = lambda arm: json.load(open(P(arm, 'ruler93') + '.json')).get('bound_k100')
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    ref, gref, dref, rref = rows(refn), g1(refn), des(refn), rul(refn)
    R = dict(epoch=ep, arm_epochs={k: AEP[k] for k in ORDER}, bars=D91_BARS, reference=refn, reference_design=rref, reference_bound_k100=bnd(refn), arms={})
    for arm in ORDER:
        if not os.path.exists(P(arm, 'rows93') + '.parquet'): continue
        x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the reference\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(gref, g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        noharm = bool(all(m_[b]['diff_p95'] <= D91_BARS['brier'] for b in ('E1', 'E2', 'E3')) and m_['size']['ratio_p95'] <= D91_BARS['size'] and m_['G1']['diff_p95'] <= D91_BARS['g1'])
        gains = {'E1': bool(m_['E1']['diff_p95'] < 0), 'size': bool(m_['size']['ratio_p95'] < 0)}
        d_ = dref.merge(des(arm), on=M.K_ + ['invyr', 'plot_key'], suffixes=('_a', '_b')); ra = rul(arm)
        read = {c: _boot91(d_.rename(columns={f'{c}_a': 'la', f'{c}_b': 'lb'})[['plot_key', 'la', 'lb']].dropna(), rng) for c in ('sharp', 'width')}
        left = sorted(k for k, v in ra['by_lag'].items() if v.get('inside') is False and rref['by_lag'].get(k, {}).get('inside') is True)
        xh = x[~x.val_a.astype(bool)]; held_only = {b: _boot91(xh[xh.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}   # a reading: the same on the fold's held plots alone (VAL plots served earlier design choices)
        R['arms'][arm] = dict(measures=m_, measures_held_plots_only=held_only, bound_k100=bnd(arm), no_harm=noharm, gains=gains, passes=bool(noharm and any(gains.values())), readings=read, design=ra, leaves_microplot_range=left,
                              instances_both=int(len(x)), instances_reference=int(len(ref)))
    ok = [k for k in ORDER if k in R['arms'] and R['arms'][k]['passes'] and not R['arms'][k]['leaves_microplot_range']]
    R['flagged'] = [k for k in ORDER if k in R['arms'] and R['arms'][k]['passes'] and R['arms'][k]['leaves_microplot_range']]
    R['adopt'] = ok[0] if ok else None; R['challenges'] = {}
    for arm in ok[1:]:
        x = pair(rows(R['adopt']), rows(arm), K + ['plot_key']); c_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'size')}
        won = bool(c_['E1']['diff_p95'] < 0 or c_['size']['ratio_p95'] < 0); R['challenges'][f'{arm}_vs_{R["adopt"]}'] = dict(measures=c_, replaces=won)
        if won: R['adopt'] = arm
    json.dump(R, open(f'{a.out}/{a.cmp_name or "d93_compare.json"}', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

D91_BARS = dict(brier=0.002, size=0.01, g1=0.05)

def _boot91(t, rng, n=1000):
    """t: per-instance seed-averaged losses la (reference) and lb (arm) with plot_key -> the difference arm - reference (and arm / reference - 1)
    with paired plot bootstrap 5 / 95 %"""
    u, inv = np.unique(t.plot_key.to_numpy(), return_inverse=True); sa, sb = np.bincount(inv, t.la.to_numpy(float), len(u)), np.bincount(inv, t.lb.to_numpy(float), len(u)); cnt = np.bincount(inv, minlength=len(u)).astype(float)
    d, r = [], []
    for _ in range(n):
        w = np.bincount(rng.integers(0, len(u), len(u)), minlength=len(u)).astype(float); A_, B_, C_ = (w * sa).sum(), (w * sb).sum(), max((w * cnt).sum(), 1.0)
        d.append((B_ - A_) / C_); r.append(B_ / max(A_, 1e-12) - 1)
    return dict(n=int(cnt.sum()), plots=int(len(u)), ref=float(sa.sum() / cnt.sum()), arm=float(sb.sum() / cnt.sum()), diff=float((sb.sum() - sa.sum()) / cnt.sum()),
                diff_p05=float(np.quantile(d, 0.05)), diff_p95=float(np.quantile(d, 0.95)), ratio=float(sb.sum() / sa.sum() - 1), ratio_p05=float(np.quantile(r, 0.05)), ratio_p95=float(np.quantile(r, 0.95)))

def compare91(a):
    """D91 stage A bars (registered): each arm against OUT/d91_ref (the adopted nbfate setup trained with the same backend, am. 1) at epoch 60, every measure with a paired plot bootstrap over seed-averaged
    instance losses. No harm: 95th percentile of (arm - reference) <= +0.002 Brier (E1, E2, E3), <= +1 % size MAE, <= +0.05 yr G1. Gain: 5th
    percentile of the gain above 0 on at least one of E2 on fire instances, E3 on neighbour-gone instances, E1, size MAE. Writes OUT/d91_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0)
    def rows(arm):
        r = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet')
        return r.groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'), seeds=('seed', 'nunique'))
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    ref, gref = rows('d91_ref'), g1('d91_ref'); R = dict(epoch=ep, bars=D91_BARS, reference='d91_ref', arms={})
    noisy = []                                                                                  # am. 4: no-harm bars the backend reading itself moves past, either way
    for arm in ('d90_nbfate', 'd91_pool', 'd91_pool_nf'):                                      # d90_nbfate first: the PyTorch-trained twin of the reference (the backend reading, am. 1)
        if not os.path.exists(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet'): continue
        x = ref.merge(rows(arm), on=K + ['plot_key'], suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
        assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the reference\'s {len(ref)} instances are scored by both'      # a size row is dropped where a model's median is undefined
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}
        m_['E2_fire'] = _boot91(x[(x.bench == 'E2') & (x.fire_a > 0)], rng); m_['E3_nbgone'] = _boot91(x[(x.bench == 'E3') & (x.nbgone_a > 0)], rng)
        gx = gref.merge(g1(arm), on=M.K_ + ['invyr', 'plot_key'], suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'}); m_['G1'] = _boot91(gx, rng)
        hi = {b: m_[b]['diff_p95'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p95']}; lo = {b: m_[b]['diff_p05'] for b in ('E1', 'E2', 'E3', 'G1')} | {'size': m_['size']['ratio_p05']}
        bar = {'E1': D91_BARS['brier'], 'E2': D91_BARS['brier'], 'E3': D91_BARS['brier'], 'size': D91_BARS['size'], 'G1': D91_BARS['g1']}
        if arm == 'd90_nbfate': noisy = sorted(b for b in bar if hi[b] > bar[b] or lo[b] < -bar[b])
        failed = sorted(b for b in bar if hi[b] > bar[b]); noharm = not failed
        gains = {b: bool(m_[b]['diff_p95'] < 0) for b in ('E2_fire', 'E3_nbgone', 'E1', 'size')}                 # gain 5th percentile > 0 = difference 95th percentile < 0
        # am. 4: an arm that fails only bars the backend reading moves past is inconclusive: not adopted by this script, left open
        status = 'pass' if noharm and any(gains.values()) else 'inconclusive' if failed and set(failed) <= set(noisy) and any(gains.values()) else 'fail'
        R['arms'][arm] = dict(measures=m_, no_harm=noharm, failed_bars=failed, gains=gains, passes=status == 'pass', status=status, instances_both=int(len(x)), instances_reference=int(len(ref)))
    R['backend_reading'] = R['arms'].pop('d90_nbfate', None); R['inconclusive_bars'] = noisy   # PyTorch vs JAX on the same setup: a reading, not an arm
    R['undecided'] = [k for k, v in R['arms'].items() if v['status'] == 'inconclusive']
    ok = [k for k, v in R['arms'].items() if v['passes']]
    if len(ok) == 2:                                                                            # both pass: pool unless pool_nf beats it on a gain measure
        p, q_ = (rows(k) for k in ('d91_pool', 'd91_pool_nf')); x = p.merge(q_, on=K + ['plot_key'], suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
        hh = {'E2_fire': x[(x.bench == 'E2') & (x.fire_a > 0)], 'E3_nbgone': x[(x.bench == 'E3') & (x.nbgone_a > 0)], 'E1': x[x.bench == 'E1'], 'size': x[x.bench == 'size']}
        R['pool_nf_vs_pool'] = {k: _boot91(v, rng) for k, v in hh.items()}
        R['adopt'] = 'd91_pool_nf' if any(v['diff_p95'] < 0 for v in R['pool_nf_vs_pool'].values()) else 'd91_pool'
    else: R['adopt'] = ok[0] if ok else None
    json.dump(R, open(f'{a.out}/d91_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def compare92(a):
    """D92 bars (registered): arms OUT/d92_cr and OUT/d92_cfc against the reference run --ref92 (the adopted D91 arm, flex) at epoch 60, every
    measure with a paired plot bootstrap over seed-averaged instance losses (rows91 files). No harm as D91. Gain: 5th percentile of the gain
    above 0 on E1 or on size MAE. Arms and adoption as am. 3 (crx, crx_yr, cr, cfc). Writes OUT/d92_compare.json."""
    ep = a.compare_epoch or 60; K = M.K_ + ['invyr', 'bench']; rng = np.random.default_rng(0); refn = a.ref92; assert refn, '--ref92 RUN (the adopted D91 run folder name under OUT, e.g. d91_pool)'
    def rows(arm):
        r = pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet')
        return r.groupby(K + ['plot_key'], as_index=False).agg(loss=('loss', 'mean'), fire=('fire', 'max'), nbgone=('nbgone', 'max'))
    def g1(arm):
        g = pd.read_parquet(f'{a.out}/{arm}/f0_age1/g1_e{ep}.parquet'); g['plot_key'] = g[M.K_[:4]].astype(int).astype(str).agg('_'.join, axis=1)
        return g.assign(loss=(g.q50 - g.truth).abs())[M.K_ + ['invyr', 'plot_key', 'loss']]
    pair = lambda x, y, on: x.merge(y, on=on, suffixes=('_a', '_b')).rename(columns={'loss_a': 'la', 'loss_b': 'lb'})
    ref, gref = rows(refn), g1(refn); R = dict(epoch=ep, bars=D91_BARS, reference=refn, arms={})
    ORDER = ('d92_crx', 'd92_crx_yr', 'd92_cr', 'd92_cft', 'd92_cftx', 'd92_cftx_yr', 'd92_cfc', 'd92_cfcx', 'd92_cfcx_yr')   # am. 3 / 5 / 8 / 10: most constrained first; a _yr arm after its twin (it needs more inputs)
    for arm in ORDER:
        if not os.path.exists(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet'): continue
        x = pair(ref, rows(arm), K + ['plot_key']); assert len(x) >= 0.995 * len(ref), f'{arm}: only {len(x)} of the reference\'s {len(ref)} instances are scored by both'
        m_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'E2', 'E3', 'size')}; m_['G1'] = _boot91(pair(gref, g1(arm), M.K_ + ['invyr', 'plot_key']), rng)
        noharm = bool(all(m_[b]['diff_p95'] <= D91_BARS['brier'] for b in ('E1', 'E2', 'E3')) and m_['size']['ratio_p95'] <= D91_BARS['size'] and m_['G1']['diff_p95'] <= D91_BARS['g1'])
        gains = {b: bool(m_[b]['diff_p95'] < 0) for b in ('E1', 'size')}
        xs = x[x.bench == 'size'].merge(pd.read_parquet(f'{a.out}/{arm}/f0_age1/rows91_e{ep}.parquet', columns=K + ['plot_key', 'yrs_back', 'yrs_next']).drop_duplicates(K + ['plot_key']), on=K + ['plot_key'])
        rd = f'{a.out}/{arm}/f0_age1/readings92_e{ep}.json'
        R['arms'][arm] = dict(size_by_distance=S.size_by_distance(xs.rename(columns={'la': 'reference', 'lb': 'arm'}), cols=('reference', 'arm')), growth=_growth(rd),
                              measures=m_, no_harm=noharm, gains=gains, passes=bool(noharm and any(gains.values())), instances_both=int(len(x)), instances_reference=int(len(ref)))
    # am. 3: walk the order; the first passing arm is the incumbent; a later passing arm replaces it only if it beats it (5th percentile of the gain above 0 on E1 or size)
    ok = [k for k in ORDER if k in R['arms'] and R['arms'][k]['passes']]; R['adopt'] = ok[0] if ok else None; R['challenges'] = {}
    for arm in ok[1:]:
        x = pair(rows(R['adopt']), rows(arm), K + ['plot_key']); c_ = {b: _boot91(x[x.bench == b], rng) for b in ('E1', 'size')}
        won = bool(any(v['diff_p95'] < 0 for v in c_.values())); R['challenges'][f'{arm}_vs_{R["adopt"]}'] = dict(measures=c_, replaces=won)
        if won: R['adopt'] = arm
    json.dump(R, open(f'{a.out}/d92_compare.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))

def summary(a):
    """fold means per epoch of every score and the D70 bars; with --data also the G1 lookup baselines on the same folds and trees
    (nimiwae70_score.baselines), and per epoch the joint model's G1 MAE next to them"""
    BL = S.baselines(a.data, range(NF), NF) if a.data else None
    R = {}
    for f in sorted(glob.glob(f'{a.out}/f*_age*/scores.json')):
        n = os.path.basename(os.path.dirname(f)); R[n] = json.load(open(f))
    eps = sorted({int(e) for v in R.values() for e in v}); out = {}
    ms = lambda v: dict(mean=float(np.mean(v)), sd=float(np.std(v, ddof=1)) if len(v) > 1 else None, n=len(v)) if v else None
    for e in map(str, eps):
        on = {n[:n.index('_')]: v[e] for n, v in R.items() if n.endswith('age1') and e in v}; off = {n[:n.index('_')]: v[e] for n, v in R.items() if n.endswith('age0') and e in v}
        pair = sorted(set(on) & set(off)); g = lambda p: ms([p(v) for v in on.values()])
        gs = lambda nm, x: ms([v[nm][x] for v in on.values() if nm in v])                    # sets older runs do not have (G1_d70) are skipped
        o = dict(folds_age1=len(on), folds_age0=len(off), G1_mae=g(lambda v: v['G1']['mae_joint']), G1_bias=g(lambda v: v['G1']['bias_joint']), G1_direct=g(lambda v: v['G1']['mae_direct']), G1_prior=g(lambda v: v['G1']['mae_prior']), G1_current=g(lambda v: v['G1']['mae_current']), G5=g(lambda v: v['G5']['cover80']),
                 size_ratio=ms([on[f]['completion']['mae_lD'] / off[f]['completion']['mae_lD'] for f in pair]), dE1=ms([on[f]['completion']['E1'] - off[f]['completion']['E1'] for f in pair]), dE2=ms([on[f]['completion']['E2'] - off[f]['completion']['E2'] for f in pair]), dE3=ms([on[f]['completion']['E3'] - off[f]['completion']['E3'] for f in pair]),
                 size_age1=g(lambda v: v['completion']['mae_lD']), E1_age1=g(lambda v: v['completion']['E1']),
                 G1_d70_mae=gs('G1_d70', 'mae_joint'), G1_d70_bias=gs('G1_d70', 'bias_joint'), G5_d70=gs('G5_d70', 'cover80'))
        o['planted_bias'] = {c: ms([v['planted_field'][c]['bias'] for v in on.values() if c in v['planted_field']]) for c in sorted({c for v in on.values() for c in v['planted_field']})}
        o['planted_cover'] = {c: ms([v['planted_field'][c]['cover80'] for v in on.values() if c in v['planted_field']]) for c in o['planted_bias']}
        gc = {f: grid_completion(a.out, int(f[1:]), e) for f in on}; gc = {f: v for f, v in gc.items() if v}
        o['grid_completion'] = {x: ms([v[x] for v in gc.values()]) for x in ('mae_lD', 'E1', 'E2', 'E3')} if gc else None   # D77, reported
        if a.data:                                                                        # D81: the documented old-tree limitation, re-measured every run
            gf = [f'{a.out}/{f}_age1/g1_e{e}.parquet' for f in sorted(on)]; gf = [x for x in gf if os.path.exists(x)]
            if gf: o['age_limits'] = S.age_limits(pd.concat([pd.read_parquet(x) for x in gf]), a.data)
        if BL:                                                                            # the same folds as the joint scores, and the same trees (checked)
            o['baselines'] = {}
            for nm in ('G1', 'G1_d70'):
                fs = [f for f in on if nm in on[f]]
                if not fs: continue
                bad = [f for f in fs if BL[nm][f[1:]]['n'] != on[f][nm]['n']]
                o['baselines'][nm] = dict(joint=ms([on[f][nm]['mae_joint'] for f in fs]), same_trees=not bad, folds_n_mismatch=bad,
                                          **{x: ms([BL[nm][f[1:]][x] for f in fs]) for x in ('training_mean', 'training_median', 'species_median', 'species_dia_median', 'direct_prior', 'current_ages')})
        if o['G1_mae'] and pair:
            o['bars'] = dict(G1=bool(o['G1_mae']['mean'] <= BARS['G1_mae'] and abs(o['G1_bias']['mean']) <= BARS['G1_bias'] and o['G1_mae']['mean'] <= o['G1_direct']['mean']), G5=bool(BARS['G5'][0] <= o['G5']['mean'] <= BARS['G5'][1]),
                             G6=bool(o['size_ratio']['mean'] <= BARS['G6_size'] and o['dE2']['mean'] <= BARS['G6_brier'] and o['dE3']['mean'] <= BARS['G6_brier']), G8=bool(o['dE1']['mean'] <= BARS['G8']))
        out[e] = o
    c = {}
    for f in sorted(glob.glob(f'{a.out}/f*_age*/curve.json')):
        for r in json.load(open(f)): c.setdefault((os.path.basename(os.path.dirname(f)).split('_')[1], r['epoch']), []).append(r)
    cu = {f'{k[0]} e{k[1]}': {x: float(np.mean([r[x] for r in v])) for x in ('fit_bound', 'monitor_bound', 'gap', 'monitor_ess')} for k, v in sorted(c.items())}
    json.dump(dict(by_epoch=out, curve=cu, baselines_by_fold=BL), open(f'{a.out}/cv_summary.json', 'w'), indent=1); print(json.dumps(out, indent=0)[:6000]); [print(k, {x: round(y, 3) for x, y in v.items()}) for k, v in cu.items()]
    names = ('training_mean', 'training_median', 'species_median', 'species_dia_median', 'current_ages', 'direct_prior', 'joint')
    for e, o in out.items():                                                              # the G1 table: lookups, today's ages, the direct prior, the joint model
        for nm, bl in (o.get('baselines') or {}).items():
            print(f'G1 MAE (yr), epoch {e}, {nm} ({bl["joint"]["n"]} folds{"" if bl["same_trees"] else ", TREE COUNTS DIFFER: " + str(bl["folds_n_mismatch"])}): '
                  + ' | '.join(f'{x.replace("_", " ")} {bl[x]["mean"]:.2f}' for x in names))

def selftest():
    keys = [f'1_1_{i}_{j}' for i in range(40) for j in range(40)]; seen = set()
    for f in range(NF):
        h, m, t = split_plots(keys, f); assert not (set(h) & set(m)) and not (set(h) & set(t)) and not (set(m) & set(t)) and len(h) + len(m) + len(t) == len(keys) and not (seen & set(h)); seen |= set(h)
    assert seen == set(keys); print('selftest: folds partition the plots PASS')

if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--data'); ap.add_argument('--out'); ap.add_argument('--fold', type=int, default=0); ap.add_argument('--age', type=int, default=1); ap.add_argument('--device', default='cpu')
    ap.add_argument('--trees', type=int, default=400000); ap.add_argument('--ckpts', default='12,24,36'); ap.add_argument('--curve-every', type=int, default=2); ap.add_argument('--curve-plots', type=int, default=500); ap.add_argument('--score-frac', type=float, default=0.5); ap.add_argument('--planted-frac', type=float, default=0.25)
    ap.add_argument('--k', type=int, default=32); ap.add_argument('--bs', type=int, default=512); ap.add_argument('--threads', type=int, default=8); ap.add_argument('--seed', type=int, default=0)
    ap.add_argument('--d74', type=int, default=0); ap.add_argument('--d76', type=int, default=0); ap.add_argument('--backend', choices=('torch', 'jax'), default='jax'); ap.add_argument('--compare', help='cv72 rescored with --rescore-g1: evaluate the D74 bars of --out against it'); ap.add_argument('--rescore-g1', help='a finished run without D74: score its age-on checkpoints on both G1 sets'); ap.add_argument('--q', choices=('gauss', 'flow'), default='gauss'); ap.add_argument('--flow-layers', type=int, default=6); ap.add_argument('--flow-hidden', type=int, default=64); ap.add_argument('--flow-bins', type=int, default=8)
    ap.add_argument('--summary', action='store_true'); ap.add_argument('--d85', type=int, default=0); ap.add_argument('--layers', type=int, default=2); ap.add_argument('--width', type=int, default=64); ap.add_argument('--compare82', action='store_true', help='D82: compare out/d82_* (fold 0)'); ap.add_argument('--compare86', action='store_true', help='D86: compare out/d86_* (fold 0)'); ap.add_argument('--compare-epoch', type=int, default=None, help='--compare86 at another epoch: a reading (extended runs)')
    ap.add_argument('--censor', choices=('known', 'mar'), default='known', help='D89: mar drops the FIA design-rule term (torch only)')
    ap.add_argument('--d90', type=int, default=0, help='D90 items 1-2 in training: sized closures measured, graduation cutoff (needs the d90 frame)')
    ap.add_argument('--nbfate', type=int, default=0, help='D90 item 4: the neighbour-fate channels as model inputs (needs the d90 frame)')
    ap.add_argument('--rescore-e1', help='D90 am. 3: a finished run dir; E1 instance rows of its checkpoint (--compare-epoch, default 60)'); ap.add_argument('--compare-e1', action='store_true', help='D90 am. 3: E1 nbfate - frame with bootstrap, from OUT/d90_frame and OUT/d90_nbfate')
    ap.add_argument('--growth', choices=('flex', 'cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx', 'crp', 'cre', 'cfp', 'cfe', 'crd', 'cfd') + M.CEIL + M.HIER, default='flex', help='D92: the decoder\'s growth law: free increments, Chapman-Richards in state form, a closed-form continuous-time cell, or Chapman-Richards with a persistent regime and one change point per interval (am. 3)')
    ap.add_argument('--plotpool', type=int, default=0, help='D93: the subplot level also reads the records of the plot\'s other subplots (needs --pool)'); ap.add_argument('--pred', type=int, default=0, help='D93: the predictive term on practice copies of microplot lineages (JAX)')
    ap.add_argument('--evt', type=int, default=0, help='D95: build the per-slot event flag (needed by --growth cre / cfe)')
    ap.add_argument('--trig', type=int, default=0, help='D96: build the recorded event features of every interval (needed by --growth crd / cfd: the prior of the tree-level disturbance latent)')
    ap.add_argument('--compare96', action='store_true', help='D96 bars: OUT/d96_crd against OUT/<--ref96-cr> and OUT/d96_cfd against OUT/<--ref96-cf>'); ap.add_argument('--ref96-cr', default=None); ap.add_argument('--ref96-cf', default=None)
    ap.add_argument('--compare97', action='store_true', help='D97 bars: OUT/d97_{csk,crk,cfk,csa,cra,cfa} against OUT/<--ref97-cr> (cs*, cr*) and OUT/<--ref97-cf> (cf*)'); ap.add_argument('--ref97-cr', default=None); ap.add_argument('--ref97-cf', default=None)
    ap.add_argument('--compare98', action='store_true', help='D98 bars: OUT/d98_hir and OUT/d98_hic against OUT/<--ref98>'); ap.add_argument('--ref98', default=None)
    ap.add_argument('--handle-trees', type=int, default=20000, help='D96: held trees the handle readings are taken on')
    ap.add_argument('--evyr', type=int, default=0, help='D92 am. 3: the recorded disturbance / treatment years as model inputs (needs the d92 frame)')
    ap.add_argument('--pool', type=int, default=0, help='D91 stage A: the subplot level (trees read the other records of their subplot)'); ap.add_argument('--nohand', type=int, default=0, help='D91: zero the hand-built neighbour covariates (needs --pool, excludes --nbfate)')
    ap.add_argument('--rescore91', help='D91: a finished run dir; instance rows of every completion benchmark at --compare-epoch (default 60), all held plots, 3 scoring seeds'); ap.add_argument('--compare91', action='store_true', help='D91 stage A bars: OUT/d91_pool and OUT/d91_pool_nf against OUT/d91_ref; OUT/d90_nbfate as the backend reading')
    ap.add_argument('--rescore93', help='D93 ruler: a finished run dir, scored on the held and VAL plots with the design check'); ap.add_argument('--compare93', action='store_true', help='D93 bars: OUT/d93_{pp,pred,pp_pred} against OUT/<--ref93>'); ap.add_argument('--ref93', help='the reference run folder name under OUT for --compare93'); ap.add_argument('--arms', help='--compare93: NAME[@EPOCH],... in walk order (default the D93 arms)'); ap.add_argument('--cmp-name', help='--compare93: the output file name under OUT (default d93_compare.json)')
    ap.add_argument('--compare95', action='store_true', help='D95 bars: OUT/d95_{crp,cfp,cre,cfe} against the base OUT/<--ref95>'); ap.add_argument('--ref95', help='the base run folder name under OUT for --compare95 (d92_cft)')
    ap.add_argument('--compare92', action='store_true', help='D92 bars: OUT/d92_{crx,crx_yr,cr,cfc} against OUT/<--ref92>'); ap.add_argument('--ref92', help='the reference run folder name under OUT for --compare92 (the adopted D91 arm)')
    ap.add_argument('--compare90', action='store_true', help='D90 bars from OUT/d90_frame, OUT/d90_nbfate and OUT/d86_alltrees (fold 0, epoch 60)')
    ap.add_argument('--extend', action='store_true', help='continue a saved run of the same setup to max(--ckpts) (Schedule-Free: no length-tied schedule)')
    ap.add_argument('--rescore-grid', help='a finished run: D77 grid completion of its last age-on checkpoint (scores_grid.json)'); ap.add_argument('--d76-base', help='cv74flow: evaluate the D76 bars of --out (cv76flow) against it'); ap.add_argument('--rescore', help='old out/cv: rescore its saved age-off checkpoints'); ap.add_argument('--selftest', action='store_true'); a = ap.parse_args()
    try: selftest() if a.selftest else compare98(a) if a.compare98 else compare97(a) if a.compare97 else compare96(a) if a.compare96 else compare95(a) if a.compare95 else rescore93(a) if a.rescore93 else compare93(a) if a.compare93 else compare92(a) if a.compare92 else rescore91(a) if a.rescore91 else compare91(a) if a.compare91 else rescore_e1(a) if a.rescore_e1 else compare_e1(a) if a.compare_e1 else compare90(a, epoch=a.compare_epoch or 60) if a.compare90 else compare82(a) if a.compare82 else compare86(a, epoch=a.compare_epoch or 48) if a.compare86 else rescore_grid(a) if a.rescore_grid else compare_d76(a) if a.d76_base else compare(a) if a.compare else summary(a) if a.summary else rescore_g1(a) if a.rescore_g1 else rescore(a) if a.rescore else run(a)
    except A.Stopped as e: print(f'stopped on request after epoch {e.args[0]}: rerun the same command to resume', flush=True); sys.exit(75)   # 75 = EX_TEMPFAIL: not finished, not broken
