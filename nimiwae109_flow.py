"""D109: how extreme is a trained flow, and how large is each side's gradient? Saved checkpoints, one fixed sample of fitting trees,
PyTorch on the CPU; nothing is trained. The reading that limits on the flow (D108, R3) are set from, and the evidence for a clip per side.

Per run and checkpoint:
  the flow        at K draws from the proposal, by layer: the splines' raw parameters as the conditioner gives them (the largest, the
                  99.9th percentile), the smallest bin width and height (in the latent's unit; the floor is 0.01), the smallest and
                  largest knot slope, the smallest and largest slope of the spline at the draws inside the box. The whole flow: its log
                  determinant (smallest, median, largest), the share of coordinates outside the box before and after it
  the round trip  e -> z -> e with the analytic inverse (what DReG's fixed density does as built), in float32 and with the same weights in
                  float64: the largest error, its 99.9th percentile, the share of coordinates off by more than 1e-3 and by more than
                  0.1, and what is not finite (z, the log determinants, the inverse)
  the gradients   as the trainer takes a step (batches of 512 fitting trees, K 32): the norm of the generative side's gradient (the
                  bound's; less the predictive term's times its weight where the run has the term, on 64 practice copies) and of the
                  proposal's (DReG), the joint norm, the factor the joint clip at 5 applies, the proposal's share of the squared joint
                  norm, the factor a clip per side would apply to each side, and the entries that are not finite. The bound is taken
                  without the measured-age anchors' terms, as the curve's bounds are.

The checkpoints hold Schedule-Free's averaged weights, not the iterate the trainer takes its gradients at: this reads the trained flow,
not a step of the training. --file reads one saved model instead, e.g. RUN/f0_age1/model_nonfinite.pt: the weights a stopped training
kept, of just before the step that was not finite (those are the iterate).

  python -I nimiwae109_flow.py DATA OUT [--runs d92_cft d93_s1 d105_stand d93_pred d93_pp_pred d93_pd101] [--epochs 12,24,36,48,60] [--file RUN/FOLD/NAME.pt]
                                       [--plots 300] [--trees 2048] [--draws 16] [--batches 4] [--fold 0] [--threads 8] [--json FILE]
  python -I nimiwae109_flow.py --selftest"""
import copy, json, math, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))      # python -I leaves the script's folder out
import numpy as np, torch
import torch.nn.functional as F
import nimiwae_flow

K_TRAIN, TREE_BATCH, CLIP = 32, 512, 5.0          # the trainer's draws, trees a step and clip
RUNS = ['d92_cft', 'd93_s1', 'd105_stand', 'd93_pred', 'd93_pp_pred', 'd93_pd101']


def quantile(x, q):
    """a quantile of a tensor of any size (torch.quantile takes 16 million entries at most: an even thinning beyond that)"""
    x = x.reshape(-1)
    if x.numel() > 4_000_000: x = x[::x.numel() // 4_000_000 + 1]
    return float(torch.quantile(x.double(), q))


def layer_readings(flow, e, c):
    """the flow layer by layer at the points e [K, trees, dim] with the context c [trees, ctx] -> (per-layer dicts, z, the log determinant).
    A layer is taken as nimiwae_flow.Coupling.forward takes it, with the splines' parameters kept."""
    x, total, layers = e, torch.zeros(e.shape[:-1], dtype=e.dtype), []
    for layer in flow.layers:
        K, B = layer.K, layer.B
        xa, xb = x[..., ~layer.mask], x[..., layer.mask]
        p = layer.net(torch.cat([xa, c.expand(*xa.shape[:-1], c.shape[-1])], -1)).view(*xb.shape, 3 * K - 1)
        uw, uh, ud = p[..., :K], p[..., K:2 * K], p[..., 2 * K:] + nimiwae_flow.D_ID
        width = (nimiwae_flow.MIN_W + (1 - nimiwae_flow.MIN_W * K) * F.softmax(uw, -1)) * 2 * B
        height = (nimiwae_flow.MIN_H + (1 - nimiwae_flow.MIN_H * K) * F.softmax(uh, -1)) * 2 * B
        knot_slope = nimiwae_flow.MIN_D + F.softplus(ud)
        yb, log_slope = nimiwae_flow.rq_spline(xb, uw, uh, ud, inverse=False, B=B)
        inside = xb.abs() < B
        at_draws = log_slope[inside] if bool(inside.any()) else torch.zeros(1, dtype=e.dtype)
        layers.append(dict(raw_largest=float(p.abs().max()), raw_p999=quantile(p.abs(), 0.999), smallest_width=float(width.min()), smallest_height=float(height.min()),
                           knot_slope_smallest=float(knot_slope.min()), knot_slope_largest=float(knot_slope.max()),
                           slope_at_draws_smallest=float(torch.exp(at_draws.min())), slope_at_draws_largest=float(torch.exp(at_draws.max())), inside_box=float(inside.float().mean()),
                           not_finite=int((~torch.isfinite(p)).sum())))
        x = x.clone(); x[..., layer.mask] = yb
        total = total + log_slope.sum(-1)
    return layers, x, total


def errors(back, e):
    error = (back - e).abs()
    finite = error[torch.isfinite(error)]
    if not finite.numel(): return dict(largest=None, p999=None, off_by_1e3=None, off_by_01=None)
    return dict(largest=float(finite.max()), p999=quantile(finite, 0.999), off_by_1e3=float((finite > 1e-3).float().mean()), off_by_01=float((finite > 0.1).float().mean()))


def round_trip(flow, e, c):
    """e -> z -> e with the analytic inverse, as given (float32) and with the same weights and points in float64"""
    out = {}
    for name, f, x, context in (('float32', flow, e, c), ('float64', copy.deepcopy(flow).double(), e.double(), c.double())):
        z, log_det = f(x, context)
        back, log_det_back = f(z, context, inverse=True)
        count = lambda t: int((~torch.isfinite(t)).sum())
        out[name] = dict(errors(back, x), z_not_finite=count(z), log_det_not_finite=count(log_det), inverse_not_finite=count(back), inverse_log_det_not_finite=count(log_det_back),
                         log_dets_disagree=float((log_det + log_det_back).abs()[torch.isfinite(log_det + log_det_back)].max()) if bool(torch.isfinite(log_det + log_det_back).any()) else None)
    return out


def flow_reading(model, batch, K, seed=0):
    """the flow of a model at K draws of the proposal's Gaussian for the trees of `batch`"""
    torch.manual_seed(seed)
    with torch.no_grad():
        mean, log_var = model.encode(batch, use_cache=False)
        c, n = model.tree_state, model.n_gaussian
        e = (mean[None] + torch.exp(0.5 * log_var)[None] * torch.randn(K, *mean.shape))[..., n:]
        layers, z, log_det = layer_readings(model.flow, e, c)
        direct, direct_log_det = model.flow(e, c)
        assert torch.equal(z, direct) and torch.allclose(log_det, direct_log_det, rtol=1e-5, atol=1e-5), 'the flow taken layer by layer is not the flow the model applies'
        box = float(model.flow.layers[0].B)
        finite = log_det[torch.isfinite(log_det)]
        whole = dict(box=box, outside_before=float((e.abs() >= box).float().mean()), outside_after=float((z.abs() >= box).float().mean()),
                     log_det_smallest=float(finite.min()), log_det_median=float(finite.median()), log_det_largest=float(finite.max()), draws=int(e.shape[0] * e.shape[1]))
        return dict(layers=layers, whole=whole, round_trip=round_trip(model.flow, e, c))


def sides(generative, proposal, clip=CLIP):
    """what the clips do to a step whose two sides have these gradient norms"""
    joint = math.sqrt(generative ** 2 + proposal ** 2)
    factor = lambda norm: min(1.0, clip / norm) if norm > 0 else 1.0
    return dict(generative=generative, proposal=proposal, joint=joint, joint_factor=factor(joint), proposal_share=proposal ** 2 / joint ** 2 if joint > 0 else None,
                generative_factor_alone=factor(generative), proposal_factor_alone=factor(proposal))


def gradient_reading(model, trees, n_batches, weight=None, copies=None, seed=0):
    """the two sides' gradients as the trainer takes a step, over n_batches batches of TREE_BATCH trees -> one dict a batch"""
    from nimiwae.tensors import subset
    proposal = {id(p) for p in model.encoder_parameters()}
    named = [(name, p) for name, p in model.named_parameters() if p.requires_grad]
    generative_side, proposal_side = [p for _, p in named if id(p) not in proposal], [p for _, p in named if id(p) in proposal]
    norm = lambda gradients: math.sqrt(sum(float((g[torch.isfinite(g)] ** 2).sum()) for g in gradients if g is not None))
    bad = lambda gradients: sum(int((~torch.isfinite(g)).sum()) for g in gradients if g is not None)
    n, rng, out = trees['valid'].shape[0], np.random.default_rng(seed), []
    order = rng.permutation(n)
    for i in range(n_batches):
        batch = subset(trees, torch.as_tensor(order[i * TREE_BATCH:(i + 1) * TREE_BATCH] if (i + 1) * TREE_BATCH <= n else rng.choice(n, min(TREE_BATCH, n), replace=False)))
        torch.manual_seed(seed + i)
        joint = model.joint(batch, K_TRAIN, dreg=True)
        bound = -(torch.logsumexp(joint['log_weight'], 0) - math.log(K_TRAIN)).mean()
        dreg = -(torch.softmax(joint['log_weight'], 0).detach() ** 2 * joint['log_weight_dreg']).sum(0).mean()
        g_bound = torch.autograd.grad(bound, generative_side, retain_graph=True, allow_unused=True)
        g_dreg = torch.autograd.grad(dreg, proposal_side, allow_unused=True)
        result = dict(bound=norm(g_bound), dreg=norm(g_dreg), not_finite=bad(g_bound) + bad(g_dreg))
        g_generative = g_bound
        if weight and copies is not None:
            from nimiwae93_diag import score_parts                     # the trainer's score in PyTorch (checked there against the trainer's own form)
            from nimiwae.constants import PRACTICE_BATCH
            some = subset(copies, torch.as_tensor(rng.integers(0, copies['valid'].shape[0], PRACTICE_BATCH)))
            g_score = torch.autograd.grad(score_parts(model, some, K_TRAIN, seed + i)['score'].mean(), generative_side, allow_unused=True)
            g_generative = [None if b is None and s is None else (0.0 if b is None else b) - weight * (0.0 if s is None else s) for b, s in zip(g_bound, g_score)]
            result.update(score_times_weight=weight * norm(g_score), not_finite=result['not_finite'] + bad(g_score))
        out.append(dict(result, **sides(norm(g_generative), norm(g_dreg))))
    return out


def show(run, epoch, r):
    flow, trip = r['flow'], r['flow']['round_trip']
    worst = lambda key, pick: pick(layer[key] for layer in flow['layers'])
    number = lambda x, form='.1e': 'none' if x is None else format(x, form)
    print(f'{run:13s} e{epoch!s:<3} flow: raw parameters largest {worst("raw_largest", max):.2f} (99.9 %: {worst("raw_p999", max):.2f}); smallest width {worst("smallest_width", min):.3f}, height '
          f'{worst("smallest_height", min):.3f}; knot slopes {worst("knot_slope_smallest", min):.3g} to {worst("knot_slope_largest", max):.3g}; slope at the draws {worst("slope_at_draws_smallest", min):.3g} to '
          f'{worst("slope_at_draws_largest", max):.3g}; log det {flow["whole"]["log_det_smallest"]:.1f} / {flow["whole"]["log_det_median"]:.1f} / {flow["whole"]["log_det_largest"]:.1f}; outside the box '
          f'{100 * flow["whole"]["outside_before"]:.1f} % before, {100 * flow["whole"]["outside_after"]:.1f} % after', flush=True)
    for precision in ('float32', 'float64'):
        t = trip[precision]
        print(f'{"":18s} round trip {precision}: largest {number(t["largest"])}, 99.9 %: {number(t["p999"])}, off by > 1e-3: {number(t["off_by_1e3"], ".2%")}, by > 0.1: {number(t["off_by_01"], ".2%")}; '
              f'not finite: z {t["z_not_finite"]}, inverse {t["inverse_not_finite"]}, log dets {t["log_det_not_finite"] + t["inverse_log_det_not_finite"]}', flush=True)
    if r.get('gradients'):
        g = r['gradients']
        median, low, high = (lambda key: float(np.median([b[key] for b in g]))), (lambda key: min(b[key] for b in g)), (lambda key: max(b[key] for b in g))
        print(f'{"":18s} gradients over {len(g)} batches (median, range): generative {median("generative"):.3g} ({low("generative"):.3g} to {high("generative"):.3g}), proposal {median("proposal"):.3g} '
              f'({low("proposal"):.3g} to {high("proposal"):.3g})' + (f', of which the score x its weight {median("score_times_weight"):.3g}' if 'score_times_weight' in g[0] else '')
              + f'; the proposal\'s share of the joint norm squared {100 * median("proposal_share"):.0f} % ({100 * low("proposal_share"):.0f} to {100 * high("proposal_share"):.0f} %); the joint clip scales by '
              f'{median("joint_factor"):.2e}, a clip per side by {median("generative_factor_alone"):.2e} (generative) and {median("proposal_factor_alone"):.2e} (proposal); not finite: {sum(b["not_finite"] for b in g)}', flush=True)


def selftest():
    ok = True
    def check(name, passed):
        nonlocal ok
        ok &= passed
        print(('PASS ' if passed else 'FAIL ') + name)
    torch.manual_seed(0)
    flow = nimiwae_flow.CondFlow(15, 8, layers=6, hidden=64, bins=8, B=5.0)
    e, c = torch.randn(16, 40, 15) * 2.5, torch.randn(40, 8)
    with torch.no_grad():
        layers, z, log_det = layer_readings(flow, e, c)
        check('S1 a flow at the identity: every slope 1, raw parameters 0, the points unmoved and the round trip exact up to float32\'s rounding',
              float((z - e).abs().max()) < 1e-6 and all(l['raw_largest'] == 0 and abs(l['knot_slope_smallest'] - 1) < 1e-6 and abs(l['slope_at_draws_smallest'] - 1) < 1e-5 for l in layers)
              and abs(layers[0]['smallest_width'] - 10 / 8) < 1e-5 and round_trip(flow, e, c)['float32']['largest'] < 1e-5)
        for layer in flow.layers: layer.net[-1].weight.add_(0.02 * torch.randn(layer.net[-1].weight.shape))
        layers, z, log_det = layer_readings(flow, e, c)
        direct, direct_log_det = flow(e, c)
        trip = round_trip(flow, e, c)
        check('S2 a flow near the identity: layer by layer is the flow itself; the round trip holds in float32',
              torch.equal(z, direct) and torch.allclose(log_det, direct_log_det, atol=1e-5) and trip['float32']['largest'] < 1e-3 and trip['float64']['largest'] < 1e-9
              and all(l['slope_at_draws_smallest'] >= nimiwae_flow.MIN_D * 0.9 and 0 < l['inside_box'] < 1 for l in layers) and trip['float64']['log_dets_disagree'] < 1e-8)
        for layer in flow.layers: layer.net[-1].weight.add_(0.5 * torch.randn(layer.net[-1].weight.shape))
        trip, layers = round_trip(flow, e, c), layer_readings(flow, e, c)[0]
        check('S3 a flow far from the identity is told apart: the float32 round trip is off by more than 0.1 somewhere, the slopes are extreme',
              trip['float32']['off_by_01'] > 0 and min(l['slope_at_draws_smallest'] for l in layers) < 0.01 and max(l['raw_largest'] for l in layers) > 3)
    s = sides(30.0, 40.0)
    check('S4 the clips\' arithmetic: norms 30 and 40 -> joint 50 scaled by 0.1; the proposal holds 64 %; alone they scale by 1/6 and 1/8',
          abs(s['joint'] - 50) < 1e-12 and abs(s['joint_factor'] - 0.1) < 1e-12 and abs(s['proposal_share'] - 0.64) < 1e-12 and abs(s['generative_factor_alone'] - 1 / 6) < 1e-12
          and abs(s['proposal_factor_alone'] - 0.125) < 1e-12 and sides(3.0, 4.0)['joint_factor'] == 1.0 and sides(0.0, 0.0)['proposal_share'] is None)
    check('S5 a quantile of a tensor too large for torch.quantile', abs(quantile(torch.linspace(0, 1, 20_000_001), 0.5) - 0.5) < 1e-3)
    print('selftest', 'PASS' if ok else 'FAIL')
    sys.exit(0 if ok else 1)


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    from nimiwae import records, scoring
    from nimiwae.cli import _held
    from nimiwae.constants import TREE_KEY
    from nimiwae.tensors import build_tensors
    from nimiwae.training import practice_tensors
    from nimiwae93_diag import log_series
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, out = arguments[0], arguments[1]
    runs = RUNS
    if '--runs' in arguments:
        rest = arguments[arguments.index('--runs') + 1:]
        runs = rest[:next((i for i, r in enumerate(rest) if r.startswith('--')), len(rest))]
    epochs, n_plots, n_trees, draws, n_batches, fold = [int(e) for e in option('--epochs', '12,24,36,48,60').split(',')], int(option('--plots', 300)), int(option('--trees', 2048)), int(option('--draws', 16)), int(option('--batches', 4)), int(option('--fold', 0))
    torch.set_num_threads(int(option('--threads', 8)))
    folder = lambda run: f'{out}/{run}/f{fold}_age1'
    targets = [(run, folder(run), epoch, f'model_e{epoch}.pt') for run in runs for epoch in epochs]
    if '--file' in arguments:
        path = option('--file', None)
        targets = [(os.path.basename(os.path.dirname(os.path.dirname(os.path.abspath(path)))), os.path.dirname(os.path.abspath(path)), os.path.basename(path)[:-3], os.path.basename(path))]
    rows, (_, _, fit_plots) = _held(data, fold)
    records.set_record_table(rows)
    rng = np.random.default_rng(0)
    sample_rows = rows[rows.plot_key.isin(set(rng.permutation(fit_plots)[:n_plots]))]
    print(f'{sample_rows.plot_key.nunique():,} fitting plots; the flow at {draws} draws a tree, the gradients over {n_batches} batches of {TREE_BATCH} trees at K {K_TRAIN}', flush=True)
    results, samples = {}, {}
    for run, where, epoch, name in targets:
        results.setdefault(run, [])
        if not os.path.exists(f'{where}/{name}'): continue
        model, _ = scoring.load_model(where, name)
        if not all(bool(torch.isfinite(p).all()) for p in model.parameters()):
            print(f'{run} {epoch}: the saved model is not finite (NaN): not read', flush=True); results[run].append(dict(epoch=epoch, finite=False)); continue
        if model.q_family != 'flow': print(f'{run} {epoch}: the proposal has no flow: not read', flush=True); continue
        if run not in samples:                                        # one vocabulary per run: every checkpoint shares it
            some = sample_rows[TREE_KEY].drop_duplicates()
            trees = build_tensors(sample_rows.merge(some.sample(min(n_trees, some.shape[0]), random_state=0), on=TREE_KEY), model.vocabulary)[0]
            weight, _ = log_series(where)
            samples[run] = dict(trees=trees, weight=weight, copies=practice_tensors(sample_rows, model.vocabulary, log=lambda *x: None) if weight else None)
            print(f'{run}: {trees["valid"].shape[0]} fitting trees' + (f'; the predictive term\'s weight {weight}, {samples[run]["copies"]["valid"].shape[0]} practice copies' if weight else ''), flush=True)
        sample = samples[run]
        from nimiwae.tensors import subset
        result = dict(epoch=epoch, finite=True, flow=flow_reading(model, subset(sample['trees'], slice(0, min(1024, sample['trees']['valid'].shape[0]))), draws),
                      gradients=gradient_reading(model, sample['trees'], n_batches, sample['weight'], sample['copies']) if n_batches else None)
        results[run].append(result); show(run, epoch, result)
    missing = [run for run in results if not results[run]]
    if missing: print('no saved checkpoint read of: ' + ', '.join(missing), flush=True)
    if '--json' in arguments:
        strict = lambda x: ({k: strict(v) for k, v in x.items()} if isinstance(x, dict) else [strict(v) for v in x] if isinstance(x, (list, tuple))
                            else None if isinstance(x, float) and (x != x or abs(x) == float('inf')) else x)
        json.dump(strict(dict(runs=results, setup=dict(K=K_TRAIN, draws=draws, plots=n_plots, trees=n_trees, batches=n_batches, tree_batch=TREE_BATCH, clip=CLIP, epochs=epochs))), open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
