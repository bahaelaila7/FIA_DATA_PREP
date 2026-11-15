"""D70 verification. Independent of the training path; synthetic lineages, so no frame is needed. Usage: python -I nimiwae70_verify.py [DATA_DIR]; with a frame, checks 14 use real trees."""
import sys, os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import math
import numpy as np, pandas as pd, torch, torch.nn.functional as F
import nimiwae56 as M, nimiwae70 as A
_float = float
def float(x):                                                 # tensors are read as values here; gradients are tested separately
    return x.detach().item() if torch.is_tensor(x) else _float(x)

RES = []
def check(name, ok, detail=''):
    RES.append((name, bool(ok))); print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}", flush=True)

def batch(n=6):
    T = M.T_MAX; B = {}
    v = torch.zeros(n, T); v[:, :5] = 1
    for k in ('lD', 'lH', 'mD', 'mH', 'cr', 'mcr', 'cc', 'mcc', 'hid', 'real', 'fmp', 'psamp', 'sampled', 'in_span', 'm_dmg', 'brk', 'm_brk', 'm_cl'): B[k] = torch.zeros(n, T)
    B['v'] = v; B['llim'] = torch.full((n, T), math.log(0.95)); B['llo'] = torch.full((n, T), -20.0); B['lex'] = torch.full((n, T), math.log(0.95))
    B['psamp'][:] = 1; B['sampled'][:] = 1; B['in_span'] = v.clone(); B['real'][:, 2:4] = 1; B['mD'][:, 2:4] = 1; B['lD'][:, 2] = math.log(2.0); B['lD'][:, 3] = math.log(3.0)
    B['ev'] = torch.zeros(n, T, dtype=torch.long); B['ev'][:, 2:4] = M.EV['true_hard']; B['mode'] = torch.zeros(n, T, dtype=torch.long); B['cl'] = torch.zeros(n, T, dtype=torch.long)
    cov = torch.zeros(n, T, M.NCOV); yrs = torch.tensor([1.3, 6.7, 11.1, 17.4, 21.9, 0, 0, 0])[None].expand(n, -1)   # irregular intervals
    cov[..., A.ITYR] = yrs / 20; B['cov'] = cov; B['dmg'] = torch.zeros(n, T, 9)
    for k in ('sp', 'l3', 'maj', 'fty', 'spc', 'moved', 'ndef', 'cause', 'scl', 'phy', 'rcd'): B[k] = torch.ones(n, dtype=torch.long)
    B['moved'][:] = 0; B['ndef'][:] = 0; B['f'] = torch.full((n,), 2, dtype=torch.long); B['l'] = torch.full((n,), 3, dtype=torch.long)
    B['snum'] = torch.zeros(n, 9); B['summ'] = torch.zeros(n, M.NSUMM)
    B['soil'] = torch.randn(n, A.NSOIL); B['af_mu'] = torch.full((n,), math.log(30.0)); B['af_sd'] = torch.full((n,), 0.4); B['la'] = torch.full((n,), 3, dtype=torch.long); B['af_has'] = torch.ones(n); B['l0'] = torch.full((n,), 2.0)
    return B

def model(age=True):
    torch.manual_seed(0)
    return A.NIMIWAE70(3, 3, 3, 3, 3, age=age)

m = model(); B = batch(); z = torch.randn(4, 6, M.DZ)
# 1. your constraint: age advances exactly with elapsed time, for every sample and tree
a = m.ages(z, B).detach(); t = B['cov'][..., A.ITYR] * 20
d = (a - a[..., :1]) - (t - t[:, :1])[None]
check('age step = elapsed years at every slot', float(d[..., :5].abs().max()) < 1e-4, f'max |error| {float(d[..., :5].abs().max()):.1e} yr')
check('one birth date: t - a_t is constant over slots', float(((t[None] - a)[..., :5].std(-1)).max()) < 1e-4)
# 2. the age prior is exact: z0 ~ N(0, 1) under p(z) and log a_l = af_mu + af_sd z0
mp2, lp2 = m.p_z(B); check('z0 has a standard normal prior', float(mp2[:, 0].abs().max()) == 0.0 and float(lp2[:, 0].abs().max()) == 0.0)
check('other dimensions keep their learned prior', float(mp2[:, 1:].abs().max()) > 0)
zs_ = torch.randn(4000, 6, M.DZ); az = m.ages(zs_, B).detach()[:, :, 3]; la_ = torch.log(az)
check('age at the prior slot follows the direct model: mean and sd of log age', abs(float(la_.mean()) - math.log(30)) < 0.01 and abs(float(la_.std()) - 0.4) < 0.01, f'{float(la_.mean()):.3f} {float(la_.std()):.3f}')
check('no learned parameter moves the age prior', not any('bhead' in k or 'curve' in k for k in dict(m.named_parameters())))
# 3. existence gate against the written formula
lp1 = F.logsigmoid(40 * (torch.randn(4, 6, M.T_MAX))); lp0 = torch.log(-torch.expm1(lp1.clamp(max=-1e-6)))
with torch.no_grad():
    l1, l0, born = m.born_gate(lp1, lp0, z, B)
    e = torch.exp(lp1) * torch.sigmoid(A.KAPPA_B * (m.ages(z, B) - B['l0'][None, :, None]))
check('P(exists) = P(size step) x sigma(kappa (a_t - l0)): breast height first', float((torch.exp(l1) - e).abs().max()) < 1e-5)
check('P(exists) + P(not) = 1', float((torch.exp(l1) + torch.exp(l0) - 1).abs().max()) < 1e-4)
late = (m.ages(z, B).detach() < -2)
if late.any(): check('no existence 2 yr before birth', float(torch.exp(l1)[late].max()) < 0.02)
# 4. age off = the base model: same draws, same log weights
torch.manual_seed(1); b0 = model(age=False); B0 = batch()
class Base(M.NIMIWAE56): pass
torch.manual_seed(5); o = b0.joint(B0, 8)
o2 = None
b0.born_gate = M.NIMIWAE56.born_gate.__get__(b0); b0.extra_lw = M.NIMIWAE56.extra_lw.__get__(b0)
torch.manual_seed(5); o2 = b0.joint(B0, 8)
with torch.no_grad(): check('hooks are inert when age is off', float((o['lw'] - o2['lw']).abs().max()) == 0.0)
torch.manual_seed(5); oa = m.joint(B0, 8)
with torch.no_grad(): check('hooks act when age is on', float((oa['lw'] - o['lw']).abs().max()) > 0)
# 6. the decoder never reads z0
torch.manual_seed(2); zd = torch.randn(2, 6, M.DZ); zd2 = zd.clone(); zd2[..., 0] += 2.0; zd3 = zd.clone(); zd3[..., 1] += 2.0
with torch.no_grad():
    D1 = m.decode(zd, B)[0]; D2 = m.decode(zd2, B)[0]; D3 = m.decode(zd3, B)[0]
check('z0 does not reach the size path', float((D1 - D2).abs().max()) == 0.0); check('the other dimensions do', float((D1 - D3).abs().max()) > 0)
check('decode does not change z in place', float((zd[..., 0]).abs().max()) > 0)
b0d = model(age=False); check('age off keeps every dimension in the size path', float((b0d.decode(zd, B)[0] - b0d.decode(zd2, B)[0]).abs().max()) > 0)
# 6b. gradient routing
m.zero_grad(); torch.manual_seed(2); oo = m.joint(batch(), 4); (-oo['lw'].mean()).backward()
check('lineages train the encoder and decoder', sum(float(p.grad.abs().sum()) for p in m.enc_params() if p.grad is not None) > 0 and m.dout.weight.grad.abs().sum() > 0)
# 7. no leak: age depends on z and the prior's own slot, not on the tree's other records or where they end
Bb = batch(); Bc = {k: v.clone() for k, v in Bb.items()}; Bc['lD'] = Bc['lD'] + 1.0; Bc['mD'] = torch.zeros_like(Bc['mD']); Bc['l'][:] = 2; Bc['f'][:] = 1; torch.manual_seed(3); zz = torch.randn(2, 6, M.DZ)
check('birth date depends on z and the prior only', float((m.ages(zz, Bb) - m.ages(zz, Bc)).abs().max()) == 0.0)
Bq = batch(); Bq2 = {k: v.clone() for k, v in Bq.items()}; Bq2['af_mu'] = Bq2['af_mu'] + 1.0
with torch.no_grad():
    check('the decoder and prior do not read the age prior', float((m.p_z(Bq)[0] - m.p_z(Bq2)[0]).abs().max()) == 0.0 and float((m.decode(zd, Bq)[0] - m.decode(zd, Bq2)[0]).abs().max()) == 0.0)
    check('the encoder does', float((m.st_q(Bq) - m.st_q(Bq2)).abs().max()) > 0); check('age off: the encoder does not', float((b0d.st_q(Bq) - b0d.st_q(Bq2)).abs().max()) == 0.0)
# 8. birth can fall inside the lineage: slots before it have no existence, in probabilities and in sampled lineages
young = model(); B8 = batch(); B8['lD'][:] = 0; B8['ev'][:] = 0; B8['real'][:] = 0; B8['mD'][:] = 0
B8['real'][:, 4] = 1; B8['mD'][:, 4] = 1; B8['lD'][:, 4] = math.log(1.5); B8['ev'][:, 4] = M.EV['true_hard']; B8['f'][:] = 4; B8['l'][:] = 4
B8['la'][:] = 4; B8['af_mu'][:] = math.log(3.0); B8['af_sd'][:] = 1e-3
with torch.no_grad(): young.dout.bias[0] = 3.0
aY = young.ages(torch.zeros(1, 6, M.DZ), B8)[0, 0]
check('birth can fall after the first slots', float(aY[0]) < 0 and float(aY[3]) < 0 and float(aY[4]) > 0, f'ages {[round(float(x), 1) for x in aY[:5]]}')
L = M.sample_lineages(young, B8, n_draws=5, K=8)
check('sampled lineages have no tree before birth', float(np.nansum(L['exists'][:, :, :4])) == 0.0)
Pr = M.impute(young, B8, K=16, nsamp=20)
lim = torch.sigmoid(A.KAPPA_B * (aY[:4].detach() - B8['l0'][0]))
check('P(exists) never exceeds the birth step before birth', bool((Pr['pE'][:, :4] <= lim + 1e-5).all()), f'limit by slot {[round(float(x), 5) for x in lim]}')
# 9. D72: the cut-off term is log(1 - p_s g sigma(x)); age off it is the D55 term; no other age factor remains
tall = model(); B9 = batch(); B9['af_mu'][:] = math.log(3.0); B9['af_sd'][:] = 0.5
zz9 = torch.randn(2, 6, M.DZ); xt9 = torch.randn(2, 6, M.T_MAX) * 3; ps9 = torch.rand(6, M.T_MAX)[None].expand(2, -1, -1).clone(); ps9[..., 0] = 1.0
with torch.no_grad():
    g9 = torch.sigmoid(A.KAPPA_B * (tall.ages(zz9, B9) - B9['l0'][None, :, None])); want9 = torch.log(1 - ps9 * g9 * torch.sigmoid(xt9))
    check('cut-off term = log(1 - p_s g sigma(x))', float((tall.cutoff_term(xt9, ps9, zz9, B9) - want9).abs().max()) < 1e-4, f'{float((tall.cutoff_term(xt9, ps9, zz9, B9) - want9).abs().max()):.1e}')
    b09 = model(age=False); base9 = M.NIMIWAE56.cutoff_term(b09, xt9, ps9, zz9, B9)
    check('age off: the cut-off term is the D55 one', float((b09.cutoff_term(xt9, ps9, zz9, B9) - base9).abs().max()) == 0.0)
    check('surely past breast height: the gated term equals the D55 one', float((tall.cutoff_term(xt9, ps9, torch.full_like(zz9, 6.0), B9) - base9).abs().max()) < 1e-3)
    check('before breast height a sampled spot without a record costs nothing', float(tall.cutoff_term(xt9.abs() + 5, ps9, torch.full_like(zz9, -6.0), {**B9, 'af_mu': torch.full((6,), math.log(0.5)), 'l0': torch.full((6,), 5.0)})[..., :4].abs().max()) < 1e-3)   # slots 0-3 lie before breast height for this tree
    check('no separate age factor in the weights', tall.extra_lw(torch.zeros(1, 6, M.T_MAX), zz9[:1], B9, None, None) == 0.0)
zg = torch.zeros(1, 6, M.DZ, requires_grad=True); tall.cutoff_term(torch.full((1, 6, M.T_MAX), 2.0), torch.ones(1, 6, M.T_MAX), zg, B9).sum().backward()
check('the gated cut-off term reaches z0', float(zg.grad[..., 0].abs().sum()) > 0)
# 15. the exact age posterior: no slot before the first record means the prior, whatever the draws; a limit moves it
mx = model(); Bx = batch(); Bx['la'][:] = 0; Bx['f'][:] = 0; Bx['af_mu'][:] = math.log(60.0); Bx['af_sd'][:] = 0.3; mx.eval()
torch.manual_seed(4); ox = mx.joint(Bx, 6); zx = ox['z'].detach()
torch.manual_seed(9); oy = mx.joint(Bx, 6, z=zx)
check('joint scores given draws: same draws, same weights', float((ox['lw'] - oy['lw']).abs().max()) < 1e-3, f"{float((ox['lw'] - oy['lw']).abs().max()):.1e}")
gx, px = A.age_posterior(mx, Bx, K=16); zq = A.z_quantiles(gx, px, [0.1, 0.5, 0.9])
check('no birth limit: the grid posterior is the prior for every tree', float((zq[1]).abs().max()) < 0.02 and float((zq[2] - 1.2816).abs().max()) < 0.03 and float((zq[0] + 1.2816).abs().max()) < 0.03, f'{[round(float(zq[i, 0]), 3) for i in range(3)]}')
check('the grid leaves no state behind', getattr(mx, '_cache', None) is None)
Bl = batch(); Bl['la'][:] = 4; Bl['f'][:] = 4; Bl['af_mu'][:] = math.log(4.0); Bl['af_sd'][:] = 0.5; Bl['ev'][:, 2:4] = M.EV['true_soft']; Bl['real'][:, 2:4] = 0; Bl['mD'][:, 2:4] = 0
Bl['real'][:, 4] = 1; Bl['mD'][:, 4] = 1; Bl['lD'][:, 4] = math.log(3.0); Bl['ev'][:, 4] = M.EV['true_hard']
gl, pl_ = A.age_posterior(mx, Bl, K=16); zl = A.z_quantiles(gl, pl_, [0.1, 0.5, 0.9])
check('a birth limit moves the posterior older', float(zl[1].min()) > 0.2, f'median z0 {float(zl[1].min()):.2f}')
tq = A.z_quantiles(torch.linspace(-1, 1, 3), torch.tensor([[0.25, 0.5, 0.25]]), [0.25, 0.5, 0.75]); check('grid quantiles against a hand case', float((tq[:, 0] - torch.tensor([-0.5, 0.0, 0.5])).abs().max()) < 1e-5, f'{tq[:, 0].tolist()}')
s10 = pd.DataFrame({'statecd': 1, 'unitcd': 1, 'countycd': 1, 'plot': 1, 'subp': 1, 'tree': [1, 1, 1], 'invyr': [2002, 2007, 2012], 'slot_kind': ['real', 'real', 'real'], 'hidden': [True, False, False], 'move_invyr': [2007, 2007, 2007]})
check('E1 mask reads visible records only', A.e1_mask(s10).tolist() == [True, False, False], str(A.e1_mask(s10).tolist()))
# 10. E1 mask: only slots before the move, only trees first recorded at or after it
s_ = pd.DataFrame({'statecd': 1, 'unitcd': 1, 'countycd': 1, 'plot': 1, 'subp': 1, 'tree': [1, 1, 1, 2, 2, 2, 3, 3], 'invyr': [2002, 2007, 2012, 2002, 2007, 2012, 2002, 2007],
                   'slot_kind': ['pre', 'pre', 'real', 'real', 'real', 'post', 'pre', 'real'], 'move_invyr': [2007, 2007, 2007, 2007, 2007, 2007, np.nan, np.nan]})
check('E1 mask: post-move debut only, slots before the move only', A.e1_mask(s_).tolist() == [True, False, False, False, False, False, False, False])
# 11. the joint model routes prediction through its own build
check('prediction uses the joint build', getattr(young, 'build', None) is not M.build and 'build' in A.NIMIWAE70.__dict__)
# 13. Schedule-Free AdamW
torch.manual_seed(1); p0 = torch.nn.Parameter(torch.tensor([3.0, -2.0])); sf = A.ScheduleFreeAdamW([p0], lr=0.1, beta=0.9, wd=0.0, warmup=1); zs = []; ws = []
for t_ in range(1, 6):
    sf.zero_grad(); (0.5 * (p0 ** 2).sum()).backward(); sf.step(); zs.append(sf.z[0].clone()); ws.append(0.1 ** 2)
xm = sum(w * z_ for w, z_ in zip(ws, zs)) / sum(ws)
check('x is the weighted average of the z iterates', float((sf.x[0] - xm).abs().max()) < 1e-5, f"{float((sf.x[0] - xm).abs().max()):.1e}")
check('parameters hold y = beta x + (1 - beta) z while training', float((p0.detach() - (0.9 * sf.x[0] + 0.1 * sf.z[0])).abs().max()) < 1e-6)
p1 = torch.nn.Parameter(torch.tensor([3.0, -2.0])); p2 = torch.nn.Parameter(torch.tensor([3.0, -2.0])); s1 = A.ScheduleFreeAdamW([p1], lr=0.1, beta=0.9, wd=0.0, warmup=1)
s2 = torch.optim.Adam([p2], lr=0.1, betas=(0.0, 0.999), eps=1e-8)
(0.5 * (p1 ** 2).sum()).backward(); s1.step(); (0.5 * (p2 ** 2).sum()).backward(); s2.step()
check('the first z step equals an Adam step without momentum', float((s1.z[0] - p2.detach()).abs().max()) < 1e-5)
torch.manual_seed(2); A_ = torch.randn(40, 8); w_ = torch.randn(8); y_ = A_ @ w_ + 0.1 * torch.randn(40); p3 = torch.nn.Parameter(torch.zeros(8)); s3 = A.ScheduleFreeAdamW([p3], lr=0.05, wd=0.0, warmup=20)
for t_ in range(1500):
    i_ = torch.randint(0, 40, (8,)); s3.zero_grad(); ((A_[i_] @ p3 - y_[i_]) ** 2).mean().backward(); s3.step()
s3.finish(); ls_ = torch.linalg.lstsq(A_, y_[:, None]).solution[:, 0]
check('it converges on noisy least squares; finish() leaves x', float((p3.detach() - ls_).norm()) < 0.1 and float((p3.detach() - s3.x[0]).abs().max()) == 0.0, f"{float((p3.detach() - ls_).norm()):.3f} from the solution")
# 16. D73 flow q: the spline and the flow against autograd; at initialisation the flow q is the Gaussian q; DReG with detached flow weights; z0 stays separate
import nimiwae_flow as NF
torch.manual_seed(11); xs = torch.linspace(-6.5, 6.5, 401, dtype=torch.float64).repeat(3, 1).requires_grad_(True); uw, uh, ud = ((torch.randn(3, 1, n_, dtype=torch.float64) * 2).expand(-1, 401, -1) for n_ in (8, 8, 7))   # one spline per row; float64: a formula check (float32 loses 1e-3 where the slope is 1e-4, the flow checks below run float32)
ys, ldf = NF.rq_spline(xs, uw, uh, ud); dy = torch.autograd.grad(ys.sum(), xs)[0]; xb, ldi = NF.rq_spline(ys.detach(), uw, uh, ud, inverse=True)
check('spline: log dy/dx = autograd derivative', float((ldf - torch.log(dy)).abs().max()) < 1e-9, f'{float((ldf - torch.log(dy)).abs().max()):.1e}')
check('spline: inverse(forward(x)) = x and the log-derivatives cancel', float((xb - xs).abs().max()) < 1e-9 and float((ldf + ldi).abs().max()) < 1e-9, f'{float((xb - xs).abs().max()):.1e} {float((ldf + ldi).abs().max()):.1e}')
check('spline: monotone, identity outside [-B, B]', bool((ys[:, 1:] > ys[:, :-1]).all()) and float((ys - xs)[xs.abs() >= 5].abs().max()) == 0.0)
check('spline: zero parameters are the identity', float((NF.rq_spline(xs, torch.zeros_like(uw), torch.zeros_like(uh), torch.full_like(ud, NF.D_ID))[0] - xs).abs().max()) < 1e-9)
fl = NF.CondFlow(7, 5, layers=4, hidden=16, bins=6)
with torch.no_grad():
    for L_ in fl.layers: L_.net[-1].weight.normal_(0, 0.5); L_.net[-1].bias.normal_(0, 0.5)
e7, c5 = torch.randn(3, 7) * 2, torch.randn(3, 5); z7, ld7 = fl(e7, c5); e7b, ldi7 = fl(z7, c5, inverse=True)
J = [torch.autograd.functional.jacobian(lambda x: fl(x[None], c5[i:i + 1])[0][0], e7[i]) for i in range(3)]
ldJ = torch.stack([torch.linalg.slogdet(j)[1] for j in J])
check('flow: log |dT/de| = log |det| of the autograd Jacobian', float((ld7 - ldJ).abs().max()) < 1e-3, f'{float((ld7 - ldJ).abs().max()):.1e}')
check('flow: inverse(T(e)) = e, log-determinants cancel', float((e7b - e7).abs().max()) < 1e-3 and float((ld7 + ldi7).abs().max()) < 1e-3)
def model_q(q, age=True, perturb=False):
    torch.manual_seed(0); m_ = A.NIMIWAE70(3, 3, 3, 3, 3, age=age, q=q)
    if perturb:
        with torch.no_grad():
            for L_ in m_.flow.layers: L_.net[-1].weight.normal_(0, 0.3); L_.net[-1].bias.normal_(0, 0.3)
    return m_
mg, mfl = model_q('gauss'), model_q('flow'); B16 = batch()
with torch.no_grad():
    torch.manual_seed(7); og = mg.joint(B16, 8); torch.manual_seed(7); of = mfl.joint(B16, 8)
check('flow at initialisation = the Gaussian q: same draws, same weights', float((og['z'] - of['z']).abs().max()) < 1e-4 and float((og['lw'] - of['lw']).abs().max()) < 1e-3, f"{float((og['lw'] - of['lw']).abs().max()):.1e}")
mfp = model_q('flow', perturb=True)
with torch.no_grad():
    torch.manual_seed(7); op = mfp.joint(B16, 8, dreg=True); mq16, lq16 = mfp.q(B16)
    torch.manual_seed(7); zs16, lqs16 = mfp.sample_z(mq16, lq16, 8)
    check('flow: z0 is the Gaussian draw, untouched', float((op['z'][..., 0] - og['z'][..., 0]).abs().max()) < 1e-5)
    check('flow: the other dimensions move', float((op['z'][..., 1:] - og['z'][..., 1:]).abs().max()) > 1e-2)
    check('flow: density of own draws (forward) = density at given z (inverse)', float((lqs16 - mfp.log_qz(zs16, mq16, lq16)).abs().max()) < 1e-3, f'{float((lqs16 - mfp.log_qz(zs16, mq16, lq16)).abs().max()):.1e}')
    check('flow: the DReG weights equal the weights in value', float((op['lw'] - op['lw_dreg']).abs().max()) < 1e-3)
    torch.manual_seed(9); oz = mfp.joint(B16, 8, z=op['z'])
    check('flow: joint scores given draws', float((oz['lw'] - op['lw']).abs().max()) < 1e-3)
fid = {id(p) for p in mfp.flow.parameters()}; check('flow weights are encoder parameters', fid <= {id(p) for p in mfp.enc_params()})
mfp.zero_grad(); torch.manual_seed(7); od = mfp.joint(B16, 8, dreg=True); wt = torch.softmax(od['lw'], 0).detach(); (-(wt ** 2 * od['lw_dreg']).sum(0).mean()).backward()
check('flow: the DReG surrogate trains the flow (through z)', sum(float(p.grad.abs().sum()) for p in mfp.flow.parameters() if p.grad is not None) > 0)
mq16, lq16 = mfp.q(B16); check('flow: the DReG density holds every q parameter fixed (no graph without z)', not mfp.log_qz(od['z'].detach(), mq16, lq16, detach=True).requires_grad and mfp.log_qz(od['z'].detach(), mq16, lq16).requires_grad)
mfx = model_q('flow', perturb=True); mfx.eval(); Bx16 = batch(); Bx16['la'][:] = 0; Bx16['f'][:] = 0; Bx16['af_mu'][:] = math.log(60.0); Bx16['af_sd'][:] = 0.3
gq, pq = A.age_posterior(mfx, Bx16, K=16); zq16 = A.z_quantiles(gq, pq, [0.1, 0.5, 0.9])
check('flow: no birth limit, the grid posterior is still the prior (q factorises)', float(zq16[1].abs().max()) < 0.02 and float((zq16[2] - 1.2816).abs().max()) < 0.03, f'{[round(float(zq16[i, 0]), 3) for i in range(3)]}')
check('flow, age off: every dimension flows', model_q('flow', age=False).f0 == 0 and model_q('flow').f0 == 1)
voc = {k: [0, 1, 2] for k in ('spgrpcd', 'epa_l3', 'major_spgrpcd', 'spcd')}; voc['fortypcd'] = [0, 1]
ms_ = A.make_model(voc, q='flow', flow=dict(layers=4)); mr_ = A.model_from_cfg(voc, ms_.cfg); mr_.load_state_dict(ms_.state_dict())
check('flow: a checkpoint rebuilds from its cfg', mr_.qfam == 'flow' and len(mr_.flow.layers) == 4 and A.model_from_cfg(voc, dict(age=True)).qfam == 'gauss')
# 17. D74: rate and features from visible records, the coupling formula, the anchor term, the Student-t height model, calibration recovers a planted delta
B17 = batch(); n17, T17 = B17['v'].shape
sq17 = pd.DataFrame(dict(slot_kind=np.where(np.tile(np.arange(T17), n17) < 5, 'real', 'pre'), anc_agedia=np.nan, htcd=np.nan))
ti17, po17 = np.repeat(np.arange(n17), T17), np.tile(np.arange(T17), n17)
sq17.loc[(ti17 == 0) & (po17 == 3), 'anc_agedia'] = 40.0; sq17.loc[(po17 == 2), 'htcd'] = 2; sq17.loc[(ti17 == 1) & (po17 == 3), 'htcd'] = 4
B17['mcc'][:, 3] = 1; B17['cc'][:, 3] = 3; B17['mH'][:, 2:4] = 1
A.d74_features(B17, sq17, ti17, po17)
t17 = B17['cov'][..., A.ITYR] * 20; want_r = (3.0 - 2.0) / float(t17[0, 3] - t17[0, 2])
check('D74 rate = DIA change / years between the first and last measured visible records', abs(float(B17['lrate'][0]) - math.log(want_r)) < 1e-4 and float(B17['has_rate'][0]) == 1.0, f'{math.exp(float(B17["lrate"][0])):.4f} vs {want_r:.4f} in/yr')
check('D74 DIA and crown class read at the prior slot la', abs(float(B17['dia_la'][0]) - 3.0) < 1e-4 and int(B17['cc_la'][0]) == 3)
check('D74 anchor at its slot only', float(B17['anc_m'].sum()) == 1.0 and float(B17['anc_m'][0, 3]) == 1.0 and abs(float(B17['anc_y'][0, 3]) - math.log(40.0)) < 1e-5)
check('D74 HTCD 2 / 3 -> visual class, HTCD 4 height masked', int(B17['htcls'][:, 2].min()) == 1 and int(B17['htcls'][:, 3].max()) == 0 and float(B17['mH'][1, 3]) == 0.0 and float(B17['mH'][0, 3]) == 1.0)
h17 = B17.copy(); h17['mD'] = B17['mD'].clone(); h17['mD'][:, 3] = 0; sq_h = sq17.copy(); A.d74_features(h17, sq_h, ti17, po17)
check('D74 a single measured record gives no rate', float(h17['has_rate'].max()) == 0.0)
cp17 = dict(delta={'1': -0.2, '2': -0.2, '3': -0.2, '4': -0.12, '5': -0.09}, m={str(k): -1.5 for k in range(1, 6)}, w={'1': 0.9, '2': 0.9, '3': 0.9, '4': 1.0, '5': 1.0})
B17['af_has'][:] = 1; B17['dia_la'][:] = 8.0; B17['dia_la'][1] = 4.0; B17['cc_la'][2] = 5; A.apply_coupling(B17, cp17)   # trees 0, 2.. eligible at 8 in; tree 1 below 5 in
want0 = -0.2 * (float(B17['lrate'][0]) + 1.5); want2 = -0.09 * (float(B17['lrate'][2]) + 1.5)
check('D74 shift = delta_c (lrate - m_c); none below 5 in; class 5 uses its own delta', abs(float(B17['af_shift'][0]) - want0) < 1e-5 and float(B17['af_shift'][1]) == 0.0 and abs(float(B17['af_shift'][2]) - want2) < 1e-5,
      f'{float(B17["af_shift"][0]):.4f} {float(B17["af_shift"][2]):.4f}')
check('D74 width factor on coupled trees only', abs(float(B17['af_sdf'][0]) - 0.9) < 1e-6 and float(B17['af_sdf'][1]) == 1.0 and float(B17['af_sdf'][2]) == 1.0)
m17 = model(); z17 = torch.randn(3, n17, M.DZ)
with torch.no_grad():
    a17 = m17.ages(z17, B17); la17 = B17['la']; al17 = a17.gather(2, la17[None, :, None].expand(3, -1, 1))[..., 0]
    want_al = torch.exp(B17['af_mu'] + B17['af_shift'] + B17['af_sd'] * B17['af_sdf'] * z17[..., 0])
check('D74 log a_l = af_mu + shift + af_sd w z0', float((al17 - want_al).abs().max()) < 1e-3)
with torch.no_grad():
    ex = m17.extra_lw(None, z17, B17, None, None); bh = (a17 - B17['l0'][None, :, None]).clamp(min=0.1)
    want_ex = (-0.5 * ((math.log(40.0) - torch.log(bh[:, 0, 3])) / A.S_ANCHOR) ** 2 - math.log(A.S_ANCHOR) - 0.5 * math.log(2 * math.pi))
check('D74 anchor term = log N(log AGEDIA; log(a_t - l0), S_ANCHOR) at the anchor, 0 elsewhere', float((ex[:, 0] - want_ex).abs().max()) < 1e-4 and float(ex[:, 1:].abs().max()) == 0.0)
mt = A.NIMIWAE70(3, 3, 3, 3, 3, age=True, height='t')
with torch.no_grad():
    mt.lsHc.copy_(torch.tensor([-2.3, -1.6])); lHp = torch.randn(2, n17, T17) * 0.2 + 2.0
    got = mt.height_ll(lHp, B17); sc = torch.exp(mt.lsHc[B17['htcls']])[None]
    want = torch.distributions.StudentT(A.T_NU, lHp, sc).log_prob(B17['lH'][None].expand_as(lHp))
check('D74 height: Student-t log density by method, against torch.distributions', float((got - want).abs().max()) < 1e-4, f'{float((got - want).abs().max()):.1e}')
check('D74 height off: the Gaussian base term', float((model().height_ll(lHp, B17) - M.NIMIWAE56.height_ll(model(), lHp, B17)).abs().max()) == 0.0)
# calibration recovers a planted delta (synthetic anchors)
g17 = torch.Generator().manual_seed(5); N = 4000
Bc = dict(af_has=torch.ones(N), has_rate=torch.ones(N), dia_la=torch.full((N,), 8.0), cc_la=torch.randint(1, 4, (N,), generator=g17), lrate=torch.randn(N, generator=g17) * 0.6 - 1.6,
          af_mu=torch.randn(N, generator=g17) * 0.3 + math.log(40), l0=torch.full((N,), 2.0), la=torch.zeros(N, dtype=torch.long), cov=torch.zeros(N, M.T_MAX, M.NCOV),
          anc_m=torch.zeros(N, M.T_MAX), anc_y=torch.zeros(N, M.T_MAX))
Bc['cov'][..., A.ITYR] = (torch.arange(M.T_MAX) * 5.0 / 20.0)[None]
true_tot_la = torch.exp(Bc['af_mu'] - 0.25 * (Bc['lrate'] + 1.6) + 0.15 * torch.randn(N, generator=g17))
Bc['anc_m'][:, 2] = 1; Bc['anc_y'][:, 2] = torch.log(true_tot_la + 10.0 - 2.0)                          # anchor 10 yr after la, as breast-height age
cpc = A.calibrate_coupling(Bc, log=lambda *_: None)
check('D74 calibration recovers a planted delta (-0.25)', abs(cpc['delta']['3'] + 0.25) < 0.02 and abs(cpc['delta']['4'] - cpc['delta']['3'] * 0.61) < 1e-9 and cpc['w']['5'] == 1.0, f"delta {cpc['delta']['3']:+.3f}, w {cpc['w']['3']:.3f}")
# the exact grid still returns the prior on z0 when nothing limits age, with a coupling shift present
mx2 = model(); mx2.eval(); Bx2 = batch(); Bx2['la'][:] = 0; Bx2['f'][:] = 0; Bx2['af_mu'][:] = math.log(60.0); Bx2['af_sd'][:] = 0.3
Bx2['af_shift'] = torch.full((6,), 0.4); Bx2['af_sdf'] = torch.full((6,), 0.8)
gq2, pq2 = A.age_posterior(mx2, Bx2, K=16); zq2 = A.z_quantiles(gq2, pq2, [0.1, 0.5, 0.9])
check('D74 grid with a coupling shift: z0 posterior is still N(0, 1) without limits', float(zq2[1].abs().max()) < 0.02 and float((zq2[2] - 1.2816).abs().max()) < 0.03)
# 18. exact-grid age in the products: impute(age='grid') and sample_lineages (grid by default for age models)
mg18 = model(); mg18.eval(); B18 = batch(); B18['la'][:] = 4; B18['f'][:] = 4; B18['af_mu'][:] = math.log(4.0); B18['af_sd'][:] = 0.5
B18['ev'][:, 2:4] = M.EV['true_soft']; B18['real'][:, 2:4] = 0; B18['mD'][:, 2:4] = 0; B18['real'][:, 4] = 1; B18['mD'][:, 4] = 1; B18['lD'][:, 4] = math.log(3.0); B18['ev'][:, 4] = M.EV['true_hard']
torch.manual_seed(21); pg = A.posterior_grid(mg18, B18, K=8, G=21, zmax=3.6)   # the algebra on one grid; the product default (A.PRODUCT_GRID) is wider
check('grid posterior: weights over (draw, end, cause) sum to 1 per tree', float((pg['W'].sum((0, 2, 3)) - 1).abs().max()) < 1e-4)
torch.manual_seed(21)                                                                     # brute force on the same draws: explicit loops over grid age, draw and end
with A.AgeGrid(mg18, B18, K=8, G=21, zmax=3.6) as ag:
    L = ag.log_weights(); P = torch.softmax(L.reshape(-1, 6), 0).reshape(L.shape); pE_bf = torch.zeros(6, M.T_MAX); nv18 = B18['v'].sum(1).long()
    for gi in range(21):
        o18 = ag.joint(gi); post = torch.exp(o18['lpost']).sum(-1)
        for kk in range(8):
            for e in range(M.T_MAX + 1):
                for t in range(M.T_MAX):
                    alive = ((t < e) | (e == M.T_MAX)) & (t < nv18)
                    pE_bf[:, t] += P[gi, kk] * post[kk, :, e] * alive.float() * o18['p1'][kk, :, t]
check('grid posterior: P(exists) equals the brute-force sum over grid age, draw and end', float((pg['WaP1'].sum(0) - pE_bf).abs().max()) < 1e-5, f"{float((pg['WaP1'].sum(0) - pE_bf).abs().max()):.1e}")
torch.manual_seed(22); gq, pq18 = A.age_posterior(mg18, B18, K=8, G=21, zmax=3.6)
torch.manual_seed(22); ld18 = A.lineage_draws_grid(mg18, B18, K=8, n_draws=4000, G=21, zmax=3.6)
zq18 = A.z_quantiles(gq, pq18, [0.5]); zd = ld18['g'].median(1).values
check('grid lineage draws: drawn age latent follows the grid posterior (median)', float((zd - zq18[0]).abs().max()) < 0.12, f'{[round(float(x), 2) for x in zd[:3]]} vs {[round(float(x), 2) for x in zq18[0, :3]]}')
torch.manual_seed(23); L18 = M.sample_lineages(mg18, B18, n_draws=50, K=8)
bh18 = L18['age'] - B18['l0'].numpy()[:, None, None]
check('grid lineages: no tree exists before breast height in its own draw', int(np.nansum((L18['exists'] > 0) & (bh18 <= 0))) == 0)
t18 = (B18['cov'][..., A.ITYR] * 20).numpy()[:, None, :5]; da = L18['age'][..., :5] - L18['age'][..., :1]
check('grid lineages: each draw\'s age steps equal elapsed years', float(np.abs(da - (t18 - t18[..., :1])).max()) < 1e-3)
Pg = M.impute(young, B8, K=16, nsamp=20, age='grid'); limg = torch.sigmoid(A.KAPPA_B * (aY[:4].detach() - B8['l0'][0]))
check('grid impute: P(exists) never exceeds the birth step before birth', bool((Pg['pE'][:, :4] <= limg + 1e-5).all()))
check('product grid: same spacing as the scored grid, wider', abs(2 * A.PRODUCT_GRID['zmax'] / (A.PRODUCT_GRID['G'] - 1) - 2 * A.SCORE_GRID['zmax'] / (A.SCORE_GRID['G'] - 1)) < 1e-9 and A.PRODUCT_GRID['zmax'] > A.SCORE_GRID['zmax'])
torch.manual_seed(24); Pd = M.impute(mg18, B18, K=8, nsamp=20); torch.manual_seed(24); Pd2 = M.impute(mg18, B18, K=8, nsamp=20, age='draws')
check("impute: the default is the importance-draw path the CV scored", float((Pd['pE'] - Pd2['pE']).abs().max()) == 0.0)
# 19. D76: crew misses of not-yet-listed trees: P(no record) = 1 - p_s (1 - eps) g sigma(x) at pre-debut subplot-level slots
B19 = batch(); B19['f'][:] = 2; B19['llim'][:, :2] = math.log(4.95); B19['lex'][:] = math.log(0.95)   # slots 0, 1: before the debut, subplot level
A.d74_features(B19, sq17, ti17, po17)
check('D76 off: miss_keep is 1 everywhere', float((B19['miss_keep'] - 1).abs().max()) == 0.0)
m19 = model(); B19n = {k: v for k, v in B19.items() if k != 'miss_keep'}
with torch.no_grad():
    torch.manual_seed(31); l_a = m19.joint(B19, 4)['lw']; torch.manual_seed(31); l_b = m19.joint(B19n, 4)['lw']
check('D76 off: the weights are bit-identical to the term without the factor', float((l_a - l_b).abs().max()) == 0.0)
A.apply_miss(B19, 0.02)
want_mask = torch.zeros_like(B19['v'], dtype=torch.bool); want_mask[:, :2] = True
check('D76: 1 - eps exactly at pre-debut subplot-level slots, 1 elsewhere', bool(((B19['miss_keep'] < 1) == want_mask).all()) and abs(float(B19['miss_keep'][0, 0]) - 0.98) < 1e-7)
with torch.no_grad():
    xt19 = torch.randn(2, 6, M.T_MAX) * 3; ps19 = (B19['psamp'] * B19['miss_keep'])[None].expand(2, -1, -1); zz19 = torch.randn(2, 6, M.DZ)
    g19 = torch.sigmoid(A.KAPPA_B * (m19.ages(zz19, B19) - B19['l0'][None, :, None]))
    want19 = torch.log(1 - B19['psamp'][None] * (1 - 0.02 * want_mask[None].float()) * g19 * torch.sigmoid(xt19))
check('D76: the term equals log(1 - p_s (1 - eps) g sigma(x))', float((m19.cutoff_term(xt19, ps19, zz19, B19) - want19).abs().max()) < 1e-4)
with torch.no_grad():
    torch.manual_seed(31); l_c = m19.joint(B19, 4)['lw']
check('D76 on: the weights move', float((l_c - l_a).abs().max()) > 0)
# calibration recovers a planted miss rate
g19r = torch.Generator().manual_seed(9); N = 6000; Bc = {}
Bc['v'] = torch.zeros(N, M.T_MAX); Bc['v'][:, :3] = 1
Bc['cov'] = torch.zeros(N, M.T_MAX, M.NCOV); Bc['cov'][..., A.ITYR] = (torch.arange(M.T_MAX) * 5.0 / 20.0)[None]
Bc['lD'] = torch.zeros(N, M.T_MAX); Bc['mD'] = torch.zeros(N, M.T_MAX); Bc['real'] = torch.zeros(N, M.T_MAX)
Bc['sampled'] = torch.ones(N, M.T_MAX); Bc['psamp'] = torch.ones(N, M.T_MAX); Bc['mode'] = torch.zeros(N, M.T_MAX, dtype=torch.long)
Bc['llim'] = torch.full((N, M.T_MAX), math.log(4.95)); Bc['lex'] = torch.full((N, M.T_MAX), math.log(0.95)); Bc['f'] = torch.zeros(N, dtype=torch.long)
half = N // 2                                                                               # growth trees: measured at slots 0 and 1, 6 in, 0.1-0.3 in / yr
d0 = torch.full((half,), 6.0); gr = 0.1 + 0.2 * torch.rand(half, generator=g19r)
Bc['lD'][:half, 0] = torch.log(d0); Bc['lD'][:half, 1] = torch.log(d0 + 5.0 * gr); Bc['mD'][:half, :2] = 1; Bc['real'][:half, :2] = 1
nd = N - half; miss = torch.rand(nd, generator=g19r) < 0.03                                # debut trees: first record at slot 1 after an unrecorded sampled slot 0
rate = torch.where(miss, torch.full((nd,), 1.5), torch.full((nd,), 0.05))
Bc['f'][half:] = 1; Bc['lD'][half:, 1] = torch.log(5.0 + 5.0 * rate); Bc['mD'][half:, 1] = 1; Bc['real'][half:, 1] = 1
eps19 = A.calibrate_miss(Bc, log=lambda *_: None)
check('D76: calibration recovers a planted miss rate (3 %)', abs(eps19 - float(miss.float().mean())) < 1e-9, f'eps {eps19:.4f} vs planted {float(miss.float().mean()):.4f}')
# debuts outside the calibration population change nothing: coded misses (missed mode), partly sampled spots, microplot level, a record at the earlier visit
Bx = {k: torch.cat([v, v[half:half + 400]]) if v.dim() and v.shape[0] == N else v for k, v in Bc.items()}; x0 = N
Bx['lD'][x0:, 1] = math.log(5.0 + 5.0 * 1.5)                                                # every extra debut grew implausibly fast
Bx['mode'][x0:x0 + 100, 0] = M.MODE['missed']; Bx['psamp'][x0 + 100:x0 + 200, 0] = 0.5; Bx['llim'][x0 + 200:x0 + 300, 0] = Bx['lex'][x0 + 200:x0 + 300, 0]
Bx['real'][x0 + 300:, 0] = 1
check('D76: calibration ignores coded, partly sampled, microplot-level and previously recorded debuts', abs(A.calibrate_miss(Bx, log=lambda *_: None) - eps19) < 1e-12)
B19m = {k: v.clone() for k, v in B19.items()}; B19m['llim'][0, 0] = B19m['lex'][0, 0]; A.apply_miss(B19m, 0.02)
check('D76: no factor at a pre-debut microplot-level slot', float(B19m['miss_keep'][0, 0]) == 1.0 and float(B19m['miss_keep'][0, 1]) < 1.0)
# 20. D78 sapling coupling (off by default): delta_s (clamp(lrate) - m_s) on saplings with a prior and a rate, nothing elsewhere
B20 = dict(af_has=torch.ones(4), has_rate=torch.tensor([1.0, 1.0, 0.0, 1.0]), dia_la=torch.tensor([2.0, 4.9, 3.0, 6.0]), cc_la=torch.tensor([3, 3, 3, 3]),
           lrate=torch.log(torch.tensor([0.01, 0.5, 0.05, 0.05])) * torch.tensor([1.0, 1.0, 0.0, 1.0]), af_mu=torch.zeros(4), af_sd=torch.ones(4))
z20 = dict(delta={str(c): 0.0 for c in range(1, 6)}, w={str(c): 1.0 for c in range(1, 6)}, m={str(c): 0.0 for c in range(1, 6)})
A.apply_coupling(B20, z20); off20 = B20['af_shift'].clone()
A.apply_coupling(B20, z20 | dict(sapling=dict(delta=-0.2, lo=math.log(0.02), hi=math.log(0.15), m=-3.0)))
want20 = torch.tensor([-0.2 * (math.log(0.02) + 3.0), -0.2 * (math.log(0.15) + 3.0), 0.0, 0.0])
check('D78 sapling coupling: off by default, clamped formula on eligible saplings only', float(off20.abs().max()) == 0.0 and float((B20['af_shift'] - want20).abs().max()) < 1e-6)
# 21. D82 architecture setting: the default records nothing and builds the same network; other sizes build, run, round-trip and are recorded
v21 = dict(spgrpcd=[0, 1, 2], epa_l3=[0, 1, 2], major_spgrpcd=[0, 1, 2], fortypcd=[0, 1], spcd=[0, 1, 2])            # the sizes of model(): 3, 3, 3, 3, 3
torch.manual_seed(5); m21a = A.make_model(v21); torch.manual_seed(5); m21b = A.make_model(v21, arch=dict(layers=2, d=64))
check('D82: an explicit default arch is the default network and records nothing', 'arch' not in m21b.cfg and all(torch.equal(x, y) for x, y in zip(m21a.state_dict().values(), m21b.state_dict().values())))
torch.manual_seed(5); m21c = A.make_model(v21, arch=dict(layers=3, d=32)); m21d = A.model_from_cfg(v21, m21c.cfg); m21d.load_state_dict(m21c.state_dict(), strict=True)
with torch.no_grad(): torch.manual_seed(2); lw21 = m21c.joint(batch(), 4)['lw']; torch.manual_seed(2); lw21b = m21d.joint(batch(), 4)['lw']
check('D82: a non-default arch is recorded, rebuilt from its cfg and scores identically', m21c.cfg.get('arch') == dict(layers=3, d=32) and len(m21c.qtr.layers) == 3 and m21c.qin.out_features == 32 and torch.equal(lw21, lw21b))
# 22. D85: the lower tail (sigma_L below the prior median) and correlated misses (eps_t = eps + (rho - eps) Q_t)
m22 = model(); B22 = batch(); z22 = torch.randn(4, 6, M.DZ)
with torch.no_grad():
    a_def = m22.ages(z22, B22); B22t = {k: v.clone() for k, v in B22.items()}; A.apply_tail(B22t, 0.8); a_t = m22.ages(z22, B22t)
    mu22 = B22['af_mu'] + B22.get('af_shift', 0.0); sd22 = B22['af_sd'] * B22.get('af_sdf', 1.0); z0 = z22[..., 0]
    want_t = torch.exp(mu22[None] + sd22[None] * torch.where(z0 < 0, 0.8 * z0, z0))
check('D85: sigma_L = 1 (the default) leaves ages bit-identical', torch.equal(m22.ages(z22, {k: v for k, v in B22.items() if k != 'age_sl'}), a_def))
check('D85: sigma_L scales z0 below the prior median only', float((a_t[..., 3] - (want_t + (B22['cov'][..., A.ITYR] * 20.0 - (B22['cov'][..., A.ITYR] * 20.0).gather(1, B22['la'][:, None]))[None][..., 3])).abs().max()) < 1e-4 and torch.equal(a_t[z0 >= 0], a_def[z0 >= 0]))
# corr_keep against its formula on one tree with three eligible slots
ps_ = torch.full((1, 1, 4), 0.9); lg_ = torch.log(torch.tensor([[[0.5, 0.8, 0.9, 1.0]]])); xt_ = torch.tensor([[[0.0, 1.0, 2.0, 3.0]]])
Bk = dict(miss_elig=torch.tensor([[1.0, 1.0, 1.0, 0.0]]), miss_eps_t=torch.tensor([0.02]), miss_rho_t=torch.tensor([0.36]))
q_ = (0.9 * torch.tensor([0.5, 0.8, 0.9]) * torch.sigmoid(torch.tensor([0.0, 1.0, 2.0]))); Qs, ks = 0.0, []       # D85 am. 1: Q from the posterior miss probability
for qq in q_.tolist():
    e_ = 0.02 + 0.34 * Qs; ks.append(1 - e_); m_ = qq * e_ / (1 - qq * (1 - e_)); Qs = 1 - (1 - Qs) * (1 - m_)
want_k = torch.tensor(ks + [1.0])
check('D85: the per-draw keep factor equals 1 - (eps + (rho - eps) Q_t), Q_t from the posterior miss probability, 1 off the eligible slots', float((A.corr_keep(ps_, lg_, xt_, Bk)[0, 0] - want_k).abs().max()) < 1e-6)
# rho = eps reproduces D76 exactly (same weights)
B22a = batch(); B22a['f'][:] = 2; B22a['llim'][:, :2] = math.log(4.95); B22a['lex'][:] = math.log(0.95); A.d74_features(B22a, sq17, ti17, po17)
B22b = {k: v.clone() for k, v in B22a.items()}; A.apply_miss(B22a, 0.02); A.apply_corr_miss(B22b, 0.02, 0.02)
with torch.no_grad():
    torch.manual_seed(41); l22a = m22.joint(B22a, 4)['lw']; torch.manual_seed(41); l22b = m22.joint(B22b, 4)['lw']
    B22c = {k: v.clone() for k, v in B22b.items()}; A.apply_corr_miss(B22c, 0.02, 0.36); torch.manual_seed(41); l22c = m22.joint(B22c, 4)['lw']
check('D85: rho = eps gives D76\'s weights exactly', float((l22a - l22b).abs().max()) < 1e-4, f'max |d| {float((l22a - l22b).abs().max()):.1e}')
with torch.no_grad():                                                                      # a born (z0 = +3), tally-size (x = 6) tree: the term itself
    zb = torch.zeros(1, 6, M.DZ); zb[..., 0] = 3.0; xtb = torch.full((1, 6, M.T_MAX), 6.0); psb = B22b['psamp'][None]
    tb, tc = m22.cutoff_term(xtb, psb, zb, B22b), m22.cutoff_term(xtb, psb, zb, B22c)
    el2 = (B22c['miss_elig'].cumsum(1) >= 2) & (B22c['miss_elig'] > 0)                    # the second and later eligible slots
    lgb = F.logsigmoid(A.KAPPA_B * m22.bh_age(zb, B22c)); kc = A.corr_keep(psb, lgb, xtb, B22c)
    want_c = torch.log1p(-(psb * kc * torch.exp(lgb) * torch.sigmoid(xtb)))
check('D85: a correlated second miss raises P(no record) by its formula, first slots unchanged', bool(el2.any()) and bool((tc[0][el2] > tb[0][el2]).all())
      and torch.allclose(tc[0][~el2 & (B22c['miss_elig'] > 0)], tb[0][~el2 & (B22c['miss_elig'] > 0)], atol=1e-6) and float((tc - want_c).abs()[0][B22c['miss_elig'] > 0].max()) < 1e-4)
# calibrate_rho recovers a planted share of trees missed twice
g22 = torch.Generator().manual_seed(3); N22 = 1000; T22 = M.T_MAX; Br = {}
Br['v'] = torch.zeros(N22, T22); Br['v'][:, :3] = 1; Br['sampled'] = torch.ones(N22, T22); Br['f'] = torch.full((N22,), 2)
Br['mode'] = torch.zeros(N22, T22, dtype=torch.long); Br['mode'][:, 1] = M.MODE['missed']
Br['cov'] = torch.zeros(N22, T22, M.NCOV); Br['cov'][..., A.ITYR] = (torch.arange(T22) * 5.0 / 20.0)[None]
Br['llim'] = torch.full((N22, T22), math.log(4.95)); Br['lex'] = torch.full((N22, T22), math.log(0.95))
Br['lD'] = torch.zeros(N22, T22); Br['mD'] = torch.zeros(N22, T22); Br['lD'][:, 2] = math.log(6.0); Br['mD'][:, 2] = 1
two = torch.rand(N22, generator=g22) < 0.4                                                  # rate 0.1: tally-size at slots 1 and 0; rate 0.15: only at slot 1
Br['lrate'] = torch.log(torch.where(two, torch.tensor(0.099), torch.tensor(0.15))); Br['has_rate'] = torch.ones(N22); Br['softwood'] = torch.zeros(N22)
check('D85: calibrate_rho recovers a planted repeated-miss share (40 %)', abs(A.calibrate_rho(Br, log=lambda *_: None) - float(two.float().mean())) < 1e-6)
# calibrate_tail recovers planted lower-side widths per direct model (am. 4: N 0.85, P 0.70), and falls back to the pooled width for a thin model
N23 = 6000; g23 = torch.Generator().manual_seed(4); zt = torch.randn(N23, generator=g23); P23 = torch.arange(N23) % 3 == 0
zt = torch.where(zt < 0, torch.where(P23, 0.70, 0.85) * zt, zt)
def tail_batch(zt, P):
    n = len(zt); Bt = dict(af_mu=torch.full((n,), math.log(40.0)), af_shift=torch.zeros(n), af_sd=torch.full((n,), 0.3), af_sdf=torch.ones(n), l0=torch.full((n,), 2.0), la=torch.zeros(n, dtype=torch.long), af_P=P.float())
    Bt['cov'] = torch.zeros(n, M.T_MAX, M.NCOV); Bt['anc_m'] = torch.zeros(n, M.T_MAX); Bt['anc_m'][:, 0] = 1; Bt['anc_y'] = torch.zeros(n, M.T_MAX)
    Bt['anc_y'][:, 0] = torch.log(torch.exp(Bt['af_mu'] + 0.3 * zt) - 2.0); return Bt
sl23 = A.calibrate_tail(tail_batch(zt, P23), log=lambda *_: None)
check('D85 am. 4: calibrate_tail recovers planted widths per direct model (N 0.85, P 0.70)', abs(sl23['N'] - 0.85) < 0.03 and abs(sl23['P'] - 0.70) < 0.03, f'sigma_L {sl23}')
Pthin = torch.zeros(N23, dtype=torch.bool); Pthin[:300] = True                               # ~150 P anchors below the median: < TAIL_MIN
sl23b = A.calibrate_tail(tail_batch(zt, Pthin), log=lambda *_: None)
pooled23 = A.calibrate_tail(tail_batch(zt, torch.zeros(N23, dtype=torch.bool)), log=lambda *_: None)['N']   # every anchor in one model = the pooled width, same arithmetic
check('D85 am. 4: a model with too few anchors takes the pooled width', sl23b['P'] == pooled23 and sl23b['N'] != sl23b['P'], f'{sl23b}, pooled {pooled23:.4f}')
Bnp = tail_batch(zt, P23); Bnp['af_has'] = torch.ones(N23); Bnp['af_has'][1::3] = 0; Bnp['af_mu'][1::3] = A.AF_MU0; Bnp['af_sd'][1::3] = A.AF_SD0   # no-prior trees on the default
Bkp = tail_batch(zt, P23); Bkp['anc_m'][1::3] = 0                                            # the same trees without their anchors
check('D85: anchors of trees without a prior never enter sigma_L', A.calibrate_tail(Bnp, log=lambda *_: None) == A.calibrate_tail(Bkp, log=lambda *_: None))
B23 = {k: v.clone() for k, v in B22.items()}; n23 = B23['af_mu'].shape[0]; B23['af_P'] = (torch.arange(n23) % 2 == 0).float(); B23['af_has'] = (torch.arange(n23) % 3 != 2).float()
A.apply_tail(B23, dict(N=0.9, P=0.6)); B23f = {k: v.clone() for k, v in B23.items()}; A.apply_tail(B23f, 0.8)
want23 = torch.where(B23['af_has'] > 0, torch.where(B23['af_P'] > 0, 0.6, 0.9), 1.0).float()
check('D85 am. 4: apply_tail routes P to planted-model priors, N to natural ones, 1 without a prior; a single value applies to all', bool((B23['af_has'] == 0).any()) and torch.equal(B23['age_sl'], want23) and bool((B23f['age_sl'] == 0.8).all()))
# 23. D89: the MAR arm (no FIA design-rule term; the default stays the known rule)
v23 = dict(spgrpcd=[0, 1, 2], epa_l3=[0, 1, 2], major_spgrpcd=[0, 1, 2], fortypcd=[0, 1], spcd=[0, 1, 2])
torch.manual_seed(7); mk23 = A.make_model(v23); torch.manual_seed(7); mm23 = A.make_model(v23, censor='mar'); mm23.load_state_dict(mk23.state_dict())
mr23 = A.model_from_cfg(v23, mm23.cfg); mr23.load_state_dict(mm23.state_dict())
check('D89: the default model is the known design rule; a MAR model records it and is rebuilt as MAR', mk23.censor == 'known' and mk23.cfg['censor'] == 'known'
      and mm23.censor == 'mar' and mm23.cfg['censor'] == 'mar' and mr23.censor == 'mar')
B23a = batch(); B23b = {k: v.clone() for k, v in B23a.items()}; B23b['llim'] = B23b['llim'] + 0.3      # the tally limit: only the design rule reads it (besides the encoder)
with torch.no_grad():
    torch.manual_seed(3); z23 = torch.randn(4, B23a['v'].shape[0], M.DZ); lq23 = torch.zeros(4, B23a['v'].shape[0])
    ka, kb = mk23.joint(B23a, 4, z=z23, lqz=lq23)['lw'], mk23.joint(B23b, 4, z=z23, lqz=lq23)['lw']
    ma, mb = mm23.joint(B23a, 4, z=z23, lqz=lq23)['lw'], mm23.joint(B23b, 4, z=z23, lqz=lq23)['lw']
check('D89: MAR weights ignore the tally limit; the known rule\'s depend on it; same weights differ only by the rule', torch.equal(ma, mb) and not torch.equal(ka, kb) and not torch.equal(ka, ma),
      f'known |d| {float((ka - kb).abs().max()):.2f}')
# 24. D90: the neighbour-fate input widens the model only when the vocabulary asks for it; the default model and config are unchanged
v24 = dict(spgrpcd=[0, 1, 2], epa_l3=[0, 1, 2], major_spgrpcd=[0, 1, 2], fortypcd=[0, 1], spcd=[0, 1, 2])
m24 = A.make_model(v24); m24n = A.make_model({**v24, 'frame': {'nbfate': True}}); r24 = A.model_from_cfg({**v24, 'frame': {'nbfate': True}}, m24n.cfg)
check('D90: nbfate widens every covariate input by NNF, recorded in the vocabulary only; the default model is unchanged',
      m24.ncov == M.NCOV and m24.din.in_features == M.NCOV and m24n.ncov == M.NCOV + M.NNF and m24n.din.in_features == M.NCOV + M.NNF
      and m24n.qin.in_features == m24.qin.in_features + M.NNF and r24.ncov == m24n.ncov and m24.cfg == m24n.cfg, f'NCOV {M.NCOV}, NNF {M.NNF}')
# 25. D90: the products come from one draw set: every lineage draw's size path is one of the draws behind the summaries
torch.manual_seed(5); B25 = batch()
with torch.no_grad():
    post25, dr25, ages25, ess25, essk25 = A.products_batch(m, B25, K=16, n_draws=7, G=9, zmax=3.0)
Dn = post25['D'].permute(1, 0, 2)                                                      # [n, K, T]
hit = (dr25['Dp'][:, :, None, :] == Dn[:, None, :, :]).all(-1).any(-1)                  # [n, draws]
check('D90: products_batch: every lineage draw is a row of the summaries\' draw set; ess within [1, K x G], ess_k within [1, K]',
      bool(hit.all()) and bool(((ess25 >= 1 - 1e-4) & (ess25 <= 16 * 9 + 1e-4)).all()) and bool(((essk25 >= 1 - 1e-4) & (essk25 <= 16 + 1e-4)).all())
      and tuple(ages25.shape) == (3, B25['v'].shape[0], M.T_MAX) and bool((ages25[0] <= ages25[1] + 1e-5).all() and (ages25[1] <= ages25[2] + 1e-5).all()),
      f'{int(hit.sum())} of {hit.numel()} draws matched; ess_k {essk25.min():.1f}-{essk25.max():.1f}')
# 26. D91: the subplot level exists only when the vocabulary asks for it, and starts as a no-op
m26 = A.make_model({**v24, 'frame': {'d90': True, 'pool': True}})
check('D91: pool adds one Level2 to the encoder and one to the decoder (zero-initialised output); the default model has none; l2q is an encoder parameter',
      m26.pool and not m24.pool and not hasattr(m24, 'l2q') and float(m26.l2p.out.weight.abs().max()) == 0.0 and float(m26.l2q.out.weight.abs().max()) == 0.0
      and any(p_ is q_ for p_ in m26.enc_params() for q_ in m26.l2q.parameters()) and not any(p_ is q_ for p_ in m26.enc_params() for q_ in m26.l2p.parameters()))
# 27. D92: the growth laws. Chapman-Richards in state form and the cfc cell give non-decreasing paths, hold on padding, never read z0, and
#     the Chapman-Richards step is consistent in time; the default stays flex
D27 = torch.tensor([0.5, 2.0, 7.0]); A27 = D27 + torch.tensor([3.0, 5.0, 0.4]); k27 = torch.tensor([0.03, 0.08, 0.2]); p27 = torch.tensor([1.2, 1.65, 3.0])
one27 = M.cr_step(D27, A27, k27, p27, torch.tensor(11.0)); two27 = M.cr_step(M.cr_step(D27, A27, k27, p27, torch.tensor(4.0)), A27, k27, p27, torch.tensor(7.0))
check('D92: a Chapman-Richards step over dt1 + dt2 equals the two steps; dt = 0 returns the size; it stays between the size and its ceiling',
      float((one27 - two27).abs().max()) < 1e-5 and float((M.cr_step(D27, A27, k27, p27, torch.tensor(0.0)) - D27).abs().max()) < 1e-5 and bool(((one27 >= D27) & (one27 < A27)).all()),
      f'one vs two steps {float((one27 - two27).abs().max()):.1e}')
B27 = batch(); B27['cov'][..., M.COV.index('dt')] = torch.tensor([0.5, 0.54, 0.44, 0.63, 0.45, 0, 0, 0])   # the fixture's intervals in decades (it leaves dt at 0: no time would pass)
z27 = torch.randn(4, B27['v'].shape[0], M.DZ); z27b = z27.clone(); z27b[..., 0] += 2.0
g27 = torch.Generator().manual_seed(0); n27 = 500000; Dr = torch.rand(n27, generator=g27) * 30 + 0.05; Ar = Dr + F.softplus(torch.randn(n27, generator=g27) * 3) + 1e-3
or27 = M.cr_step(Dr, Ar, F.softplus(torch.randn(n27, generator=g27) * 4 - 6), torch.exp(torch.empty(n27).uniform_(-1, 1.5, generator=g27)), torch.rand(n27, generator=g27) * 12)
check('D92: over 500,000 random steps (tiny rates and tiny size / ceiling ratios among them) none steps down or passes its ceiling', bool((or27 >= Dr).all() and (or27 <= Ar).all()))
check('D92: the default growth is flex and the config records another law, which a rebuilt model keeps', A.make_model(v24).growth == 'flex' and all(A.model_from_cfg(v24, A.make_model(v24, growth=g_).cfg).growth == g_ for g_ in ('cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx', 'crp', 'cfp', 'cre', 'cfe')))
# D92 am. 3: crx starts as one regime per tree (the split then has no effect); the event-year channels
torch.manual_seed(1); mx = A.make_model(v24, growth='crx')
with torch.no_grad():
    for nm_, p_ in mx.named_parameters():
        if not nm_.startswith(('evc.', 'evs.')): p_.add_(0.05 * torch.randn_like(p_))
    Da = mx.decode(z27, B27)[0]; mx.evs.bias.fill_(3.0); Db = mx.decode(z27, B27)[0]; mx.evs.bias.fill_(-3.0); Dc = mx.decode(z27, B27)[0]
    mx.evc.bias.copy_(torch.tensor([0.8, 0.0, 0.0, 0.0])); Dd = mx.decode(z27, B27)[0]; mx.evs.bias.fill_(3.0); De = mx.decode(z27, B27)[0]
check('D92 crx: with no change the split has no effect (one regime; the step composes); with a change it has, and the first slot never moves',
      float((Da - Db).abs().max()) < 1e-5 and float((Da - Dc).abs().max()) < 1e-5 and float((Dd - De).abs().max()) > 1e-4 and float((Dd[..., 0] - Da[..., 0]).abs().max()) == 0.0
      and bool((Dd[..., 1] >= Da[..., 1] - 1e-6).all()), f'split effect without / with a change {float((Da - Db).abs().max()):.1e} / {float((Dd - De).abs().max()):.1e}')
mev = A.make_model({**v24, 'frame': {'d90': True, 'evyr': True}})
check('D92 evyr: the event-year channels widen every covariate input by NEV, by the vocabulary only; the default has none',
      mev.ncov == M.NCOV + M.NEV and mev.din.in_features == M.NCOV + M.NEV and A.make_model(v24).ncov == M.NCOV and not M.ev_rules(v24))
sq28 = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1, tree=[1, 1, 1, 2, 2], measdate=pd.to_datetime(['2005-07-01', '2010-07-01', '2015-07-01', '2010-07-01', '2015-07-01']),
                         ev_d_yr=[2004.0, 2007.0, np.nan, 2009.0, 2001.0], ev_d_cont=[0.5, 0.0, 0.25, 1.0, np.nan], ev_t_yr=[np.nan, np.nan, 2015.0, np.nan, 2012.0]))
t28 = (sq28.measdate - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=1) / 365.25; e28 = M.ev_channels(sq28, t28)
check('D92 evyr: positions are the year\'s middle in (previous slot, slot], clipped; a tree\'s first slot has no interval and reads 0',
      np.allclose(e28[0], [0, 1, 0, 0, 1]) and np.allclose(e28[1], [0, (2007.5 - 2005.4976) / 5.0, 0, 0, 0.0], atol=2e-3) and np.allclose(e28[2], [0, 0, 0.25, 0, 0])
      and np.allclose(e28[3], [0, 0, 1, 0, 1]) and np.allclose(e28[4], [0, 0, 1.0, 0, (2012.5 - 2010.4976) / 5.0], atol=2e-3), f'{[np.round(x, 3).tolist() for x in e28]}')
# D92 am. 5: cfcx is the cell with a split; its first slot is cfc's first slot, and the split moves the path (it is a free quantity here)
torch.manual_seed(1); mc = A.make_model(v24, growth='cfc'); torch.manual_seed(1); mcx = A.make_model(v24, growth='cfcx')
with torch.no_grad():
    for nm_, p_ in mc.named_parameters(): p_.add_(0.05 * torch.randn_like(p_))
    sd_ = mc.state_dict(); mcx.load_state_dict({**mcx.state_dict(), **sd_}); Dc0 = mc.decode(z27, B27)[0]; Dx0 = mcx.decode(z27, B27)[0]
    mcx.evs.bias.fill_(4.0); Dx1 = mcx.decode(z27, B27)[0]
check('D92 cfcx: with cfc\'s weights its first slot is cfc\'s first slot; moving the split moves the later slots only',
      float((Dc0[..., 0] - Dx0[..., 0]).abs().max()) < 1e-6 and float((Dx1[..., 0] - Dx0[..., 0]).abs().max()) == 0.0 and float((Dx1[..., 1:5] - Dx0[..., 1:5]).abs().max()) > 1e-4,
      f'later slots moved by up to {float((Dx1[..., 1:5] - Dx0[..., 1:5]).abs().max()):.3f}')
# D92 am. 8: cft is true to time: an interval of length 0 gives exactly no growth (cfc does not), longer intervals give more, and splitting an interval in two changes almost nothing
def with_dt(B_, dts):
    B2 = {k: (v.clone() if torch.is_tensor(v) else v) for k, v in B_.items()}; B2['cov'][..., M.COV.index('dt')] = torch.tensor(dts); return B2
torch.manual_seed(1); mt = A.make_model(v24, growth='cft'); torch.manual_seed(1); mcf = A.make_model(v24, growth='cfc')
with torch.no_grad():
    for m_ in (mt, mcf):
        for p_ in m_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
    base = [0.5, 0.54, 0.44, 0.63, 0.45, 0, 0, 0]; z0_ = [0.5, 0.54, 0.0, 0.63, 0.45, 0, 0, 0]; lng = [0.5, 0.54, 0.88, 0.63, 0.45, 0, 0, 0]
    Dt, Dz, Dl = (mt.decode(z27, with_dt(B27, d_))[0] for d_ in (base, z0_, lng)); Cz = mcf.decode(z27, with_dt(B27, z0_))[0]
check('D92 cft: an interval of length 0 gives exactly no growth (the cell of cfc grows there); a longer interval gives more',
      float((Dz[..., 2] - Dz[..., 1]).abs().max()) == 0.0 and float((Cz[..., 2] - Cz[..., 1]).min()) > 1e-3 and bool((Dl[..., 2] - Dl[..., 1] > Dt[..., 2] - Dt[..., 1]).all()),
      f'cfc grows {float((Cz[..., 2] - Cz[..., 1]).mean()):.3f} over no time')
# the same path with one interval cut in two (a slot inserted, the decoder state of the later slot repeated): compare by calling the step directly
with torch.no_grad():
    hh27 = torch.randn(4, 6, mt.d_model); f27, h27 = F.softplus(mt.ct_f(hh27)), torch.tanh(mt.ct_h(hh27)); x27 = torch.tanh(torch.randn(4, 6, M.CFC_M)); r27 = lambda x_: F.softplus(mt.ct_o(x_))[..., 0]
    def st27(x_, d):
        xm, xn = h27 + (x_ - h27) * torch.exp(-f27 * d / 2), h27 + (x_ - h27) * torch.exp(-f27 * d); return d * (r27(x_) + 4 * r27(xm) + r27(xn)) / 6, xn
    i1, xa = st27(x27, 0.7); ia, xb = st27(x27, 0.3); ib, xc = st27(xb, 0.4)
check('D92 cft: two steps over 0.3 and 0.4 equal one over 0.7: the state exactly, the growth to the quadrature error',
      float((xa - xc).abs().max()) < 1e-6 and float(((i1 - ia - ib).abs() / i1).max()) < 1e-3, f'state {float((xa - xc).abs().max()):.1e}, growth {float(((i1 - ia - ib).abs() / i1).max()):.1e} relative')
# D92 am. 10: cftx is cft with a split. With the split at the start of every interval it is cft; moving the split moves the later slots only;
# and where two visits have the same regime (the same decoder state) the split is immaterial (the property cfcx lacks)
torch.manual_seed(1); mtx = A.make_model(v24, growth='cftx')
with torch.no_grad():
    mtx.load_state_dict({**mtx.state_dict(), **mt.state_dict()}); mtx.evs.weight.zero_(); mtx.evs.bias.fill_(-30.0); Dx0 = mtx.decode(z27, with_dt(B27, base))[0]
    mtx.evs.bias.fill_(0.0); Dx1 = mtx.decode(z27, with_dt(B27, base))[0]
    f28, h28 = F.softplus(mtx.ct_f(hh27)), torch.tanh(mtx.ct_h(hh27)); r28 = lambda x_: F.softplus(mtx.ct_o(x_))[..., 0]
    def pt28(x_, d):
        xm, xn = h28 + (x_ - h28) * torch.exp(-f28 * d / 2), h28 + (x_ - h28) * torch.exp(-f28 * d); return d * (r28(x_) + 4 * r28(xm) + r28(xn)) / 6, xn
    gw, xw = pt28(x27, 0.6); ga, xa_ = pt28(x27, 0.6 * 0.37); gb, xb_ = pt28(xa_, 0.6 * 0.63)
check('D92 cftx: with the split at the start it is cft; moving the split moves the later slots only; under one regime the split is immaterial',
      float((Dx0 - Dt).abs().max()) < 1e-5 and float((Dx1[..., 0] - Dx0[..., 0]).abs().max()) == 0.0 and float((Dx1[..., 1:5] - Dx0[..., 1:5]).abs().max()) > 1e-4
      and float((xw - xb_).abs().max()) < 1e-6 and float(((gw - ga - gb).abs() / gw).max()) < 1e-3,
      f'vs cft {float((Dx0 - Dt).abs().max()):.1e}; later slots moved by up to {float((Dx1[..., 1:5] - Dx0[..., 1:5]).abs().max()):.3f}; one regime: growth {float(((gw - ga - gb).abs() / gw).max()):.1e} relative')
# D95: forms whose constraint cannot be escaped. The decoder's state at a slot can move the path only where the form allows it:
# crp / cfp at the first slot alone; cre / cfe also at flagged slots (from there on), never at an unflagged one
B95 = with_dt(B27, base); B95['evt'] = torch.zeros_like(B95['v']); B95['evt'][:, 3] = 1.0                      # slots 0-4 valid; an event in the interval ending at slot 3
def moved(mm, Bx, slot):
    """max change of the DIA path per slot when the decoder's state at `slot` is perturbed"""
    with torch.no_grad():
        D0_ = mm.decode(z27, Bx)[0]
        def hk(mod, inp, out): out = out.clone(); out[:, slot] = out[:, slot] + 0.5 * torch.randn_like(out[:, slot]); return out
        h_ = mm.dtr.register_forward_hook(hk)
        try: D1_ = mm.decode(z27, Bx)[0]
        finally: h_.remove()
    return (D1_ - D0_).abs().amax((0, 1))                                                                # [T]
ok95, msg95 = True, []
for g_ in ('crp', 'cfp', 'cre', 'cfe'):
    torch.manual_seed(1); m95 = A.make_model(v24, growth=g_)
    with torch.no_grad():
        for p_ in m95.parameters(): p_.add_(0.05 * torch.randn_like(p_))
    c0, c2, c3 = (moved(m95, B95, k_) for k_ in (0, 2, 3))
    first = float(c0[1:5].max()) > 1e-4                                                                  # the first slot sets the regime: it moves the path
    unfl = float(c2.max()) == 0.0                                                                       # an unflagged slot cannot move anything
    flag = (float(c3[:3].max()) == 0.0 and float(c3[3:5].max()) > 1e-4) if g_ in ('cre', 'cfe') else float(c3.max()) == 0.0   # a flagged slot moves the path from there on (cre / cfe), or nothing (crp / cfp)
    ok95 &= first and unfl and flag; msg95.append(f'{g_}: first {first}, unflagged inert {unfl}, flagged {flag}')
check('D95: the decoder state moves the path at the first slot; at an unflagged slot never; at a flagged slot from there on in cre / cfe and never in crp / cfp', ok95, '; '.join(msg95))
ok95b = True
for gp, ge in (('crp', 'cre'), ('cfp', 'cfe')):
    torch.manual_seed(1); mp_ = A.make_model(v24, growth=gp); torch.manual_seed(1); me_ = A.make_model(v24, growth=ge)
    with torch.no_grad():
        for p_ in mp_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
        me_.load_state_dict({**me_.state_dict(), **mp_.state_dict()}); Bz = dict(B95); Bz['evt'] = torch.zeros_like(B95['v'])
        ok95b &= float((mp_.decode(z27, Bz)[0] - me_.decode(z27, Bz)[0]).abs().max()) < 1e-6 and float((me_.decode(z27, B95)[0] - me_.decode(z27, Bz)[0])[..., 3:5].abs().max()) > 1e-4
check('D95: with no flag anywhere cre is crp and cfe is cfp (same weights); a flag changes the path', ok95b)
sq95 = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1, tree=[1, 1, 1, 1, 2, 2], measdate=pd.to_datetime(['2000-07-01', '2005-07-01', '2010-07-01', '2015-07-01', '2005-07-01', '2010-07-01'])))
for c_ in [f'trt_s{k}' for k in M.TRT] + [f'dst_s{k}' for k in M.DST] + M.NF_RAW: sq95[c_] = 0.0
sq95.loc[0, 'dst_s30'] = 1.0                                 # a code at a first slot: no interval, no flag
sq95.loc[1, 'dst_s60'] = 1.0                                 # code 60 alone: not an event
sq95.loc[2, 'trt_s10'] = 0.4                                 # a treatment on part of the subplot: an event
sq95.loc[3, ['nf_cut_t', 'nf_n_t']] = [1.0, 3.0]             # 1 of 3 neighbours cut: too few with an outcome
sq95.loc[5, ['nf_fire_s', 'nf_wthr_t', 'nf_n_s', 'nf_n_t']] = [1.0, 1.0, 4.0, 4.0]   # 2 of 8 gone: 25 %, an event
check('D95 event flag: a code (not 60) or 25 % of at least 4 neighbours gone; never at a first slot', M.evt_flags(sq95).tolist() == [0.0, 0.0, 1.0, 0.0, 0.0, 1.0], str(M.evt_flags(sq95).tolist()))
# D96: the tree-level disturbance latent. g = 0 keeps the regime exactly (crd is crp, cfd is cfp); g = the D95 flag gives cre / cfe; the
# decoder's state at an interval moves the path only if that interval's g is above 0; g raises the die, cut, damage and broken-top logits
B96 = dict(B95); B96['evf'] = torch.zeros(*B95['v'].shape, M.NEVF); nT = B95['v'].shape; K96 = z27.shape[0]
g_flag = B95['evt'][None].expand(K96, -1, -1).clone(); g_none = torch.zeros(K96, *nT)
def moved96(mm, slot, g_):
    with torch.no_grad():
        D0_ = mm.decode(z27, B96, g=g_)[0]
        def hk(mod, inp, out): out = out.clone(); out[:, slot] = out[:, slot] + 0.5 * torch.randn_like(out[:, slot]); return out
        h_ = mm.dtr.register_forward_hook(hk)
        try: D1_ = mm.decode(z27, B96, g=g_)[0]
        finally: h_.remove()
    return (D1_ - D0_).abs().amax((0, 1))
ok96, msg96 = True, []
for gd, gp, ge in (('crd', 'crp', 'cre'), ('cfd', 'cfp', 'cfe')):
    torch.manual_seed(1); md_ = A.make_model(v24, growth=gd); mp_ = A.make_model(v24, growth=gp); me_ = A.make_model(v24, growth=ge)
    with torch.no_grad():
        for p_ in md_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
        sd_ = md_.state_dict(); mp_.load_state_dict({k_: v_ for k_, v_ in sd_.items() if k_ in mp_.state_dict()}); me_.load_state_dict({k_: v_ for k_, v_ in sd_.items() if k_ in me_.state_dict()})
        o0 = md_.decode(z27, B96); o1 = md_.decode(z27, B96, g=g_flag); oh = md_.decode(z27, B96, g=0.5 * g_flag)
        nest = float((o0[0] - mp_.decode(z27, B95)[0]).abs().max()) == 0.0 and float((md_.decode(z27, B96, g=g_none)[0] - o0[0]).abs().max()) == 0.0 and float((o1[0] - me_.decode(z27, B95)[0]).abs().max()) < 1e-5
        part = float((oh[0] - o0[0])[..., 3:5].abs().max()) > 1e-5 and float((oh[0] - o1[0])[..., 3:5].abs().max()) > 1e-5 and float((oh[0] - o0[0])[..., :3].abs().max()) == 0.0
        c2, c3, c3n = moved96(md_, 2, g_flag), moved96(md_, 3, g_flag), moved96(md_, 3, g_none)
        inert = float(c2.max()) == 0.0 and float(c3[:3].max()) == 0.0 and float(c3[3:5].max()) > 1e-4 and float(c3n.max()) == 0.0
        v3 = B96['v'][:, 3] > 0; lo = lambda o_: o_[2][:, v3, 3]                                                   # log (survive, die, cut) at the disturbed slot
        fate = float((lo(o1)[..., 1] - lo(o1)[..., 0] - lo(o0)[..., 1] + lo(o0)[..., 0]).min()) > 0 and float((lo(o1)[..., 2] - lo(o1)[..., 0] - lo(o0)[..., 2] + lo(o0)[..., 0]).min()) > 0
        dmg_ = float((o1[5] - o0[5])[:, v3, 3].min()) > 0 and float((o1[6] - o0[6])[:, v3, 3].min()) > 0
        other = all(float((o1[j] - o0[j])[:, :, [0, 1, 2]].abs().max()) == 0.0 for j in (2, 5, 6)) and all(float((o1[j] - o0[j]).abs().max()) == 0.0 for j in (3, 4, 7))
        gmix = torch.rand(K96, *nT); Dm, Hm = md_.decode(z27, B96, g=gmix)[:2]; mono = float((Dm[..., 1:] - Dm[..., :-1]).min()) >= 0.0 and float((Hm[..., 1:] - Hm[..., :-1]).min()) >= 0.0
    ok96 &= nest and part and inert and fate and dmg_ and other and mono
    msg96.append(f'{gd}: nested {nest}, partial g between {part}, state inert where g = 0 {inert}, fate up {fate}, damage up {dmg_}, nothing else moves {other}, monotone {mono}')
check('D96: g = 0 is crp / cfp exactly and g = the flag is cre / cfe; the decoder state moves the path only where g > 0; g raises die, cut, damage, broken top there and nothing elsewhere', ok96, '; '.join(msg96))
# the latent in the joint: no draw above 0 -> the single-regime path; the first slot and padding carry no latent; two posteriors give the same marginal likelihood
ok96j, msg96j = True, []
for gd, gp in (('crd', 'crp'), ('cfd', 'cfp')):
    torch.manual_seed(1); md_ = A.make_model(v24, growth=gd); mp_ = A.make_model(v24, growth=gp)
    with torch.no_grad():
        for p_ in md_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
        mp_.load_state_dict({k_: v_ for k_, v_ in md_.state_dict().items() if k_ in mp_.state_dict()})
        B96e = dict(B96); B96e['evf'] = torch.rand(*nT, M.NEVF) * (torch.rand(*nT, 1) < 0.5) * (torch.rand(*nT, M.NEVF) < 0.1); B96e['evf'][:, 0] = 0.0   # an event on half the slots, a few features each (as in the data)
        pm = md_.g_prior(B96e); quiet_ = B96e['evf'].sum(-1) == 0
        prior_ok = float((pm[quiet_] - M.G_M0).abs().max()) == 0.0 and float((pm - M.G_M0).min()) >= 0.0 and float((pm[~quiet_] - M.G_M0).min()) > 0.0
        md_.g_net[-1].weight.zero_(); md_.g_net[-1].bias.copy_(torch.tensor([-40.0, -8.0])); torch.manual_seed(3); oo = md_.joint(B96e, K96, z=z27); op_ = mp_.joint(B95, K96, z=z27)
        off = float(oo['g'].abs().max()) == 0.0 and float((oo['D'] - op_['D']).abs().max()) == 0.0
        md_.g_net[-1].bias.copy_(torch.tensor([0.5, 0.0])); torch.manual_seed(3); oo = md_.joint(B96e, K96, z=z27); iv_ = md_.g_iv(B96e)
        mask = float(oo['g'][:, :, 0].abs().max()) == 0.0 and float((oo['g'] * (1 - iv_[None])).abs().max()) == 0.0 and float(oo['g'].max()) <= 1.0 and float((oo['g'] > 0).float().mean()) > 0.2
        # the latent's bookkeeping: with the decoder's output held fixed (the cache), the weights are const + log p(a) - log q(a) over the
        # masked intervals, so their log mean must be the same constant whatever posterior the draws come from (E_q[p / q] = 1)
        Bs = {k_: v_[:6] for k_, v_ in B96e.items()}; zs = z27[:1, :6].expand(20000, -1, -1); est = []
        for bias in ((M.G_M0 + 0.5, 1.0), (-1.0, 1.3)):                                                       # two posteriors wider than the prior
            md_.g_net[-1].bias.copy_(torch.tensor(bias)); qp = M.NIMIWAE56.q(md_, Bs); md_._cache = dict(q=qp, dec=md_.decode(zs, Bs)); torch.manual_seed(5)
            try: lw_ = md_.joint(Bs, 20000, z=zs, lqz=torch.zeros(20000, 6))['lw']
            finally: md_._cache = None
            est.append(torch.logsumexp(lw_, 0) - math.log(20000))
        iw = float((est[0] - est[1]).abs().max())
    ok96j &= prior_ok and off and mask and iw < 0.1
    msg96j.append(f'{gd}: prior {prior_ok}, no draw above 0 gives {gp} {off}, masks {mask}, two posteriors give the same log mean weight within {iw:.3f} nats')
check('D96 joint: the prior is the background where nothing is recorded and never below it; with no draw above 0 the path is the single-regime one; no latent at the first slot or on padding; E_q[p(a) / q(a)] = 1 (the log mean weight does not depend on the posterior)', ok96j, '; '.join(msg96j))
# D97: one ceiling per tree for life. The path never passes it, with or without disturbance; the ceiling reads nothing of the tree's own
# records; with g = 0 the form with the trigger is the one without; the decoder's state moves the path only at the first slot or where g > 0
B96['cref'] = torch.log(torch.tensor([30.0, 100.0])).expand(nT[0], 2).clone()                # am. 5: the species' reference sizes (here 30 in and 100 ft for every tree)
r97 = 0.6 * torch.randn(K96, nT[0], 2); ok97, msg97 = True, []
def moved97(mm, slot, g_):
    with torch.no_grad():
        D0_ = mm.decode(z27, B96, g=g_, r=r97)[0]
        def hk(mod, inp, out): out = out.clone(); out[:, slot] = out[:, slot] + 0.5 * torch.randn_like(out[:, slot]); return out
        h_ = mm.dtr.register_forward_hook(hk)
        try: D1_ = mm.decode(z27, B96, g=g_, r=r97)[0]
        finally: h_.remove()
    return (D1_ - D0_).abs().amax((0, 1))
for a_, k_ in (('cra', 'crk'), ('cfa', 'cfk'), ('csa', 'csk')):
    torch.manual_seed(1); mk_ = A.make_model(v24, growth=k_); ma_ = A.make_model(v24, growth=a_)
    with torch.no_grad():
        for p_ in mk_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
        ma_.load_state_dict({k__: v__ for k__, v__ in mk_.state_dict().items() if k__ in ma_.state_dict()})
        oa, o0, o1 = ma_.decode(z27, B96, r=r97), mk_.decode(z27, B96, r=r97), mk_.decode(z27, B96, g=g_flag, r=r97); Ac = mk_.ceil_A(B96, r97); vv = (B96['v'] > 0)[None].expand(K96, -1, -1)
        nest = float((o0[0] - oa[0]).abs().max()) == 0.0 and float((o1[0] - o0[0])[..., 3:5].abs().max()) > 1e-5 and float((o1[0] - o0[0])[..., :3].abs().max()) == 0.0
        cap = True
        for j in (0, 1):                                                                           # DIA, HT: trees that start below their ceiling stay below it
            below = (oa[j][:, :, 0] < Ac[..., j] - 1e-3)[..., None].expand_as(vv) & vv
            cap &= bool(below.any()) and float((oa[j] - Ac[..., j:j + 1])[below].max()) <= 1e-4 and float((o1[j] - Ac[..., j:j + 1])[below].max()) <= 1e-4
        mono = all(float((o_[j][..., 1:] - o_[j][..., :-1]).min()) >= 0.0 for o_ in (oa, o1) for j in (0, 1))
        c0, c2, c3, c3n = moved97(mk_, 0, g_none), moved97(mk_, 2, g_flag), moved97(mk_, 3, g_flag), moved97(mk_, 3, g_none)
        inert = float(c0[1:5].max()) > 1e-5 and float(c2.max()) == 0.0 and float(c3[:3].max()) == 0.0 and float(c3[3:5].max()) > 1e-5 and float(c3n.max()) == 0.0
        Bt = dict(B96); Bt['lD'] = B96['lD'] + 1.0; Bt['mD'] = 1 - B96['mD']; Bt['cr'] = B96['cr'] * 0.5; Bt['dmg'] = 1 - B96['dmg']; Bt['summ'] = 1 - B96['summ']
        Bs_ = dict(B96); Bs_['spc'] = (B96['spc'] + 1) % 3; Bc_ = dict(B96); Bc_['cov'] = B96['cov'].clone(); Bc_['cov'][..., M.COV.index('can')] = 0.9; Bc_['cov'][..., M.COV.index('mcan')] = 1.0
        own = float((mk_.ceil_A(Bt, r97) - Ac).abs().max()) == 0.0 and float((mk_.ceil_A(Bs_, r97) - Ac).abs().max()) > 1e-3 and float((mk_.ceil_A(Bc_, r97) - Ac).abs().max()) > 1e-4 and bool((mk_.ceil_A(B96, r97 + 0.5) > Ac).all())
        # the tree effect's bookkeeping: with the decoder's output held fixed, E_q[p(r) / q(r)] = 1 whatever posterior the draws come from
        Bs = {k__: v__[:6] for k__, v__ in B96.items()}; zs = z27[:1, :6].expand(20000, -1, -1); est = []
        for bias in ((0.3, -0.2, 0.5, 0.4), (-0.5, 0.6, 0.9, 0.2)):
            mk_.c_net.bias.copy_(torch.tensor(bias)); qp = M.NIMIWAE56.q(mk_, Bs); mk_._cache = dict(q=qp, dec=mk_.decode(zs, Bs)); torch.manual_seed(5)
            try: lw_ = mk_.joint(Bs, 20000, z=zs, lqz=torch.zeros(20000, 6))['lw']
            finally: mk_._cache = None
            est.append(torch.logsumexp(lw_, 0) - math.log(20000))
        iw = float((est[0] - est[1]).abs().max())
    ok97 &= nest and cap and mono and inert and own and iw < 0.1
    msg97.append(f'{k_}: g = 0 is {a_} {nest}, under the ceiling {cap}, monotone {mono}, state inert where g = 0 {inert}, ceiling from non-tree inputs only {own}, tree effect bookkeeping within {iw:.3f} nats')
check('D97: the path never passes the tree\'s ceiling, with or without disturbance; g = 0 gives the form without the trigger; the decoder state moves the path only at the first slot or where g > 0; the ceiling reads species, site and crown cover and nothing of the tree\'s records; E_q[p(r) / q(r)] = 1', ok97, '; '.join(msg97))
with torch.no_grad():
    torch.manual_seed(1); ms_ = A.make_model(v24, growth='csa'); mc_ = A.make_model(v24, growth='cra'); mf_ = A.make_model(v24, growth='cfa'); mp_ = A.make_model(v24, growth='cfp')
    for p_ in ms_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
    for p_ in mf_.parameters(): p_.add_(0.05 * torch.randn_like(p_))
    ms_.cs_g.zero_(); ms_.cs_e.weight.zero_(); mc_.load_state_dict({k__: v__ for k__, v__ in ms_.state_dict().items() if k__ in mc_.state_dict()}, strict=False); mc_.grp.weight.zero_()
    idn = float((ms_.decode(z27, B96, r=r97)[0] - mc_.decode(z27, B96, r=r97)[0]).abs().max())
    mp_.load_state_dict({k__: v__ for k__, v__ in mf_.state_dict().items() if k__ in mp_.state_dict()}, strict=False); Bfar = dict(B96); Bfar['cref'] = torch.full((nT[0], 2), math.log(1000.0))
    Df_, Dp_ = mf_.decode(z27, Bfar)[0], mp_.decode(z27, B95)[0]; far = float(((Df_ - Dp_).abs() / Dp_.clamp(min=0.1)).max())
    X_ = torch.tensor([[2.0, 30.0], [11.0, 70.0]]); A_ = torch.tensor([[30.0, 90.0], [14.0, 75.0]]); k_ = torch.tensor([[0.02, 0.03], [0.05, 0.01]]); d_ = torch.tensor([[7.0], [5.5]])
    sp_ = tuple(0.5 * torch.randn(2, 2, n_) for n_ in (M.NSB, M.NSB, M.NSB - 1)); sp_ = (sp_[0], sp_[1], sp_[2] + 0.5)
    one, two = M.cs_step(X_, A_, k_, sp_, d_), M.cs_step(M.cs_step(X_, A_, k_, sp_, d_ / 2), A_, k_, sp_, d_ / 2)
    sat_ = lambda X__, R__: X__ + (A_ - X__) * (-torch.expm1(-R__ / A_)); R_ = torch.tensor([[1.5, 9.0], [2.0, 4.0]])
    comp = float((one - two).abs().max()) < 1e-4 and bool((one > X_).all() and (one < A_).all()) and float((sat_(sat_(X_, R_ / 2), R_ / 2) - sat_(X_, R_)).abs().max()) < 1e-4 and float((M.cs_step(X_, A_, k_, sp_, torch.zeros(2, 1)) - X_).abs().max()) < 1e-4
# am. 5: the ceiling is anchored. Whatever the weights, its mean stays within [CEIL_LO, CEIL_HI] times the reference and the spread within CEIL_S;
# it starts at the reference; the reference is the species' own quantile with enough records, else its group's, else the one over all
with torch.no_grad():
    torch.manual_seed(1); mb_ = A.make_model(v24, growth='crk'); pm0_, ps0_ = mb_.ceil_prior(B96)
    for p_ in mb_.parameters(): p_.add_(3.0 * torch.randn_like(p_))
    pm_, ps_ = mb_.ceil_prior(B96); rt_ = torch.exp(pm_ - B96['cref'])
    bnd = float(rt_.min()) >= M.CEIL_LO - 1e-5 and float(rt_.max()) <= M.CEIL_HI + 1e-5 and float(ps_.max()) <= M.CEIL_S + 1e-6 and float(ps_.min()) >= 0 and float((torch.exp(pm0_ - B96['cref']) - 1).abs().max()) < 0.05 and float((ps0_ - M.CEIL_S / 2).abs().max()) < 1e-6
    B2x = dict(B96); B2x['cref'] = B96['cref'] + math.log(2.0); twice = float((mb_.ceil_A(B2x, r97) / mb_.ceil_A(B96, r97) - 2.0).abs().max()) < 1e-4
rng97 = np.random.default_rng(0); nA, nB, nC, nD = 400, 60, 180, 30                              # species 1 (group 10): enough records; 2 (group 10): too few, its group has enough; 3, 4 (group 20): group too small
spc_ = np.r_[np.full(nA, 1.0), np.full(nB, 2.0), np.full(nC, 3.0), np.full(nD, 4.0)]; grp_ = np.r_[np.full(nA + nB, 10.0), np.full(nC + nD, 20.0)]
dia_ = np.r_[rng97.uniform(1, 20, nA), rng97.uniform(1, 40, nB), rng97.uniform(1, 10, nC), rng97.uniform(1, 12, nD)]; ht_ = dia_ * 4; mD_ = np.ones(len(dia_), bool); mH_ = np.arange(len(dia_)) % 3 == 0     # heights on every third record: species 1 has 134, group 10 has 154, all 224
ref_ = M.ceil_reference(spc_, grp_, dia_, ht_, mD_, mH_); lk_ = np.exp(M.ceil_lookup(ref_, np.array([1.0, 2.0, 3.0, 4.0, np.nan]), np.array([10.0, 10.0, 20.0, 20.0, np.nan])))
qd = lambda m_: float(np.quantile(dia_[m_], M.CEIL_Q)); allq = float(np.quantile(dia_, M.CEIL_Q))
refok = (sorted(ref_['sp']) == ['1'] and ref_['sp']['1'][1] is None and sorted(ref_['grp']) == ['10', '20'] and ref_['grp']['10'][1] is None and ref_['grp']['20'][1] is None       # no species or group has 200 heights
         and abs(lk_[0, 0] - qd(spc_ == 1)) < 1e-9 and abs(lk_[1, 0] - qd(grp_ == 10)) < 1e-9 and abs(lk_[2, 0] - qd(grp_ == 20)) < 1e-9 and abs(lk_[3, 0] - qd(grp_ == 20)) < 1e-9 and abs(lk_[4, 0] - allq) < 1e-9
         and abs(lk_[0, 1] - float(np.quantile(ht_[mH_], M.CEIL_Q))) < 1e-9 and abs(lk_[2, 1] - float(np.quantile(ht_[mH_], M.CEIL_Q))) < 1e-9)
check('D97 am. 5: the ceiling\'s mean stays within 0.75 to 2 times the reference and the spread within 0.3 whatever the weights; it starts at the reference; a doubled reference doubles the ceiling; the reference is the species\' own quantile with 200 records, else its group\'s, else the one over all',
      bnd and twice and refok, f'bounds {bnd} (ratio {float(rt_.min()):.3f} to {float(rt_.max()):.3f}, spread up to {float(ps_.max()):.3f}); doubling {twice}; reference rule {refok}')
check('D97 forms: the species curve at the identity is Chapman-Richards with shape 1; the cell under a far ceiling is cfp; two half intervals give one interval (species curve, saturating cell); no time, no growth',
      idn < 1e-4 and far < 5e-3 and comp, f'identity curve {idn:.1e}; far ceiling {far:.1e} relative; composition {comp}')
# D98: a prior over trees. The growth path reads the decoder's state at the first slot only (the starting size); everything else comes from the
# conditions, the crown class, the recorded events and three capped tree effects; height is the species curve at the diameter
nt98, ns98 = len(M.TRT), len(M.DST) - 1; B98 = dict(B96); e98 = torch.zeros(*nT, M.NEVF); e98[:, 2, 0] = 1.0; e98[:, 3, nt98 + ns98 + 9] = 0.5; B98['evf'] = e98; B98z = dict(B96)
r98 = 0.8 * torch.randn(K96, nT[0], 3); ok98, msg98 = True, []; e_ = 1e-5
def moved98(mm, slot):
    with torch.no_grad():
        D0_ = mm.decode(z27, B98, r=r98)[0]
        def hk(mod, inp, out): out = out.clone(); out[:, slot] = out[:, slot] + 0.5 * torch.randn_like(out[:, slot]); return out
        h_ = mm.dtr.register_forward_hook(hk)
        try: D1_ = mm.decode(z27, B98, r=r98)[0]
        finally: h_.remove()
    return (D1_ - D0_).abs().amax((0, 1))
for g_ in M.HIER:
    torch.manual_seed(1); mh = A.make_model(v24, growth=g_)
    with torch.no_grad():
        for p_ in mh.parameters(): p_.add_(3.0 * torch.randn_like(p_))                              # far away: the caps must hold whatever the weights
        P = mh.hier_pop(B98); quiet = B98['evf'].sum(-1) == 0
        caps = (float(P['sf'].max()) <= M.H_S + e_ and float(P['ph'].max()) <= M.H_PHI + e_ and float(P['sig'].max()) <= M.H_SIG + e_ and float(P['sh'].max()) <= M.H_SH + e_ and float(P['beta'].min()) >= 0
                and float(P['beta'].max()) <= M.H_BE + e_ and float(P['alpha'].min()) >= M.H_AL[0] - e_ and float(P['alpha'].max()) <= M.H_AL[1] + e_)
        if g_ == 'hir': caps &= float(P['lam'].max()) <= M.H_LAM + e_ and float(P['a'].abs().max()) <= M.H_A + e_ and float(P['mm1'].min()) >= 1 / 3 - 1 - e_ and float(P['mm1'].max()) <= 2 + 1e-4 and float(P['a'][quiet].abs().max() + P['mm1'][quiet].abs().max()) == 0.0
        else: caps &= float(P['f'].max()) <= M.H_F + e_ and float(P['dl'].abs().max()) <= 1 and float(P['x0'].abs().max()) <= 1 and float(P['dl'][quiet].abs().max()) == 0.0
        torch.manual_seed(1); mh = A.make_model(v24, growth=g_)
        for p_ in mh.parameters(): p_.add_(0.3 * torch.randn_like(p_))
        P = mh.hier_pop(B98); o_ = mh.decode(z27, B98, r=r98); D_, H_ = o_[0], o_[1]; D0_ = mh.decode(z27, B98z, r=r98)[0]; nv = int(B98['v'][0].sum())
        mono = float((D_[..., 1:] - D_[..., :-1]).min()) >= 0.0 and float((H_[..., 1:] - H_[..., :-1]).min()) >= -1e-4 and float((D_[..., nv:] - D_[..., nv - 1:nv]).abs().max()) < 1e-5
        c0, c2, c3 = moved98(mh, 0), moved98(mh, 2), moved98(mh, 3); state = float(c0[:nv].min()) > 1e-6 and float(c2.max()) == 0.0 and float(c3.max()) == 0.0   # the first slot gives the starting size; no later slot's state is read
        local = float((D_ - D0_)[..., :3].abs().max()) == 0.0 and float((D_ - D0_)[..., 3].abs().max()) > 1e-6                    # the event the third visit records acts from that visit on
        Bt = dict(B98); Bt['lD'] = B98['lD'] + 1.0; Bt['mD'] = 1 - B98['mD']; Bt['cr'] = B98['cr'] * 0.5; Bt['dmg'] = 1 - B98['dmg']; Bt['summ'] = 1 - B98['summ']; P2 = mh.hier_pop(Bt)
        Bc = dict(B98); Bc['cc'] = torch.full_like(B98['cc'], 5.0); Bc['mcc'] = B98['v'].clone(); Bs_ = dict(B98); Bs_['spc'] = (B98['spc'] + 1) % 3
        own = all(torch.equal(P[k_], P2[k_]) for k_ in P) and not torch.equal(mh.hier_pop(Bc)['sf'], P['sf']) and not torch.equal(mh.hier_pop(Bs_)['beta'], P['beta'])
        hgt = float((H_ - torch.exp(P['alpha'][None, :, None] + P['beta'][None, :, None] * torch.log(D_.clamp(min=1e-3)) + (P['sh'][None] * r98[..., 2])[..., None])).abs().max()) < 1e-3
        up = bool((mh.decode(z27, B98, r=r98 + torch.tensor([1.0, 0.0, 0.0]))[0][..., :nv] >= D_[..., :nv] - 1e-5).all()) and float((mh.decode(z27, B98, r=r98 + torch.tensor([1.0, 0.0, 0.0]))[0] - D_).abs().max()) > 1e-4
        Bs = {k__: v__[:6] for k__, v__ in B98.items()}; zs = z27[:1, :6].expand(20000, -1, -1); est = []                         # the tree effects' bookkeeping: E_q[p(r) / q(r)] = 1
        mh.c_net.weight.zero_()                                                                    # two posteriors near the prior and wider than it (a posterior far from the prior makes the estimate itself unusable)
        for bias in ((0.3, -0.2, 0.1, 0.5, 0.4, 0.3), (-0.5, 0.6, -0.3, 0.9, 0.2, 0.6)):
            mh.c_net.bias.copy_(torch.tensor(bias)); qp = M.NIMIWAE56.q(mh, Bs); mh._cache = dict(q=qp, dec=mh.decode(zs, Bs)); torch.manual_seed(5)
            try: lw_ = mh.joint(Bs, 20000, z=zs, lqz=torch.zeros(20000, 6))['lw']
            finally: mh._cache = None
            est.append(torch.logsumexp(lw_, 0) - math.log(20000))
        iw = float((est[0] - est[1]).abs().max()); ind = True
        if g_ == 'hir':                                                                              # the path of one tree and one draw, computed again in plain arithmetic
            i_, k_ = 0, 1; yr = (B98['cov'][i_, :, M.COV.index('tyr')] * 20).numpy().astype(np.float64); dt_ = (B98['cov'][i_, :, M.COV.index('dt')] * 10).numpy().astype(np.float64)
            b_, sf_, lam_, ph_, sig_ = (float(P[x_][i_]) for x_ in ('b', 'sf', 'lam', 'ph', 'sig')); rho = max(b_ * (1 + sf_ * float(r98[k_, i_, 0])), 0.0); ki = math.exp(sig_ * float(r98[k_, i_, 1])); X_ = float(D_[k_, i_, 0]); ev, ref = [], [X_]
            for t_ in range(1, nv):
                def rate(x_):
                    tt = yr[t_ - 1] + x_; fac = max(1 + sum(ki * m1 * math.exp(-ph_ * (tt - te)) for te, a1, m1 in ev), 0.0)
                    return math.exp(-lam_ * (tt - yr[0])) * max(rho * fac + sum(ki * a1 * math.exp(-ph_ * (tt - te)) for te, a1, m1 in ev), 0.0)
                X_ += dt_[t_] * (rate(0.0) + 4 * rate(dt_[t_] / 2) + rate(dt_[t_])) / 6; ref.append(X_); ev.append((yr[t_], float(P['a'][i_, t_]), float(P['mm1'][i_, t_])))
            ind = max(abs(a1 - float(b1)) for a1, b1 in zip(ref, D_[k_, i_, :nv])) < 1e-4
    ok98 &= caps and mono and state and local and own and hgt and up and iw < 0.1 and ind
    msg98.append(f'{g_}: caps {caps}, monotone {mono}, only the first slot\'s state is read {state}, an event acts from its visit on {local}, population parts read the crown class and the species but not the tree\'s other records {own}, height is the curve {hgt}, the rate effect raises the path {up}, tree effects\' bookkeeping within {iw:.3f} nats' + (f', path equals plain arithmetic {ind}' if g_ == 'hir' else ''))
check('D98: every cap holds whatever the weights and nothing responds where nothing is recorded; the growth path reads the decoder only for the starting size; an event acts from the visit that records it; the population\'s parts ignore the tree\'s sizes, crown ratio and damage; height is the species curve at the diameter; E_q[p(r) / q(r)] = 1', ok98, '; '.join(msg98))
sq96 = sq95.copy(); ef96 = np.stack(M.evf_features(sq96), 1)
check('D96 event features: 0 at a first slot and where only code 60 is recorded; the treatment share, the neighbour shares; all within [0, 1]',
      ef96.shape == (6, M.NEVF) and float(ef96[0].max()) == 0.0 and float(ef96[1].max()) == 0.0 and ef96[2, 0] == 0.4 and float(ef96[2].sum()) == 0.4
      and abs(ef96[3, len(M.TRT) + len(M.DST) - 1 + 5 + 4] - 1 / 3) < 1e-9 and abs(ef96[5, len(M.TRT) + len(M.DST) - 1 + 0] - 0.25) < 1e-9 and float(ef96[4].max()) == 0.0 and ef96.min() >= 0 and ef96.max() <= 1, str(ef96[[2, 3, 5]].round(3).tolist()))
B27['evt'] = torch.zeros_like(B27['v']); B27['evt'][:, 2] = 1.0
B27['evf'] = torch.zeros(*B27['v'].shape, M.NEVF); B27['cref'] = torch.log(torch.tensor([30.0, 100.0])).expand(B27['v'].shape[0], 2).clone()
for g_ in ('cr', 'cfc', 'crx', 'cfcx', 'cft', 'cftx', 'crp', 'cfp', 'cre', 'cfe', 'crd', 'cfd') + M.CEIL + M.HIER:
    torch.manual_seed(1); mg = A.make_model(v24, growth=g_)
    with torch.no_grad():
        for p_ in mg.parameters(): p_.add_(0.05 * torch.randn_like(p_))                    # off the zero-initialised heads
        Dg, Hg = mg.decode(z27, B27)[:2]; Dg2 = mg.decode(z27b, B27)[0]
    nv = int(B27['v'][0].sum())
    check(f'D92 {g_}: DIA and HT paths never decrease, hold on padded slots, and do not read z0',
          float((Dg[..., 1:] - Dg[..., :-1]).min()) >= 0.0 and float((Hg[..., 1:] - Hg[..., :-1]).min()) >= 0.0
          and float((Dg[..., nv:] - Dg[..., nv - 1:nv]).abs().max()) < 1e-5 and float((Dg - Dg2).abs().max()) == 0.0, f'D range {float(Dg.min()):.2f}-{float(Dg.max()):.2f}')
# 14. on the real frame: the prior comes from the first visible live record, a hidden record never feeds it, and age steps match the dates
if len(sys.argv) > 1:
    sq0 = pd.read_parquet(f'{sys.argv[1]}/seq.parquet'); pk = sq0[sq0.split == 'val'].plot_key.drop_duplicates().sample(100, random_state=1); f_ = sq0[sq0.plot_key.isin(pk)].copy()
    Bf, vf, sf_ = A.build(f_); ti, po = sf_._tid.to_numpy(), sf_._pos.to_numpy()
    ok = (sf_.slot_kind == 'real') & sf_.af_mu.notna(); e_ = sf_[ok].assign(ti=ti[ok], po=po[ok]).sort_values(['ti', 'po']).groupby('ti').first()
    check('frame: la is the first slot with a prior', bool((Bf['la'][e_.index.to_numpy().copy()].numpy() == e_.po.to_numpy()).all()) and abs(float(Bf['af_mu'][e_.index.to_numpy().copy()].mean()) - e_.af_mu.mean()) < 1e-3, f'{len(e_):,} of {Bf["v"].shape[0]:,} trees')
    bs_ = M.bench_sizes(f_); Bh, _, sh = A.build(bs_, vf); ti, po = sh._tid.to_numpy(), sh._pos.to_numpy(); hi = sh.hidden.fillna(False).to_numpy(bool)
    check('frame: no hidden slot feeds the prior', int(((Bh['af_has'].numpy()[ti[hi]] > 0) & (Bh['la'].numpy()[ti[hi]] == po[hi])).sum()) == 0, f'{int(hi.sum()):,} hidden slots')
    check('frame: no visible record falls before birth under any draw', bool((Bf['la'] == Bf['f']).all()), f'{int((Bf["la"] == Bf["f"]).sum()):,} trees')
    fz = f_.copy(); fz.loc[fz.index[::3], 'af_mu'] = np.nan; Bz, _, _ = A.build(fz, vf); nz = Bz['af_has'] == 0
    check('frame: a tree with no prior anchors at its first visible record', bool((Bz['la'][nz] == Bz['f'][nz]).all()), f'{int(nz.sum()):,} trees without a prior')
    if 'l0' in sq0 and os.path.exists(f'{sys.argv[1]}/site_refs.parquet'):              # D78: one l0 per tree, also in the G1 truth
        sr = pd.read_parquet(f'{sys.argv[1]}/site_refs.parquet').merge(sq0[M.K_ + ['invyr', 'l0']].drop_duplicates(M.K_ + ['invyr']), on=M.K_ + ['invyr'])
        check('frame: G1 truth = AGEDIA + the per-tree l0 on every site ref (D78)', bool(np.allclose(sr.truth - sr.a_obs, sr.l0, atol=1e-6)), f'{len(sr):,} refs')
    if 'af_model' in f_:                                                                 # D79: the known-exception flag = planted-model prior at DIA >= 15 in at the prior's slot
        fr_ = sf_[(sf_.slot_kind == 'real') & sf_.af_mu.notna()].sort_values(['_tid', '_pos']).groupby('_tid').first()
        want_kb = ((fr_.af_model == 'P') & (fr_.dia >= A.KNOWN_BIAS_DIA)).reindex(range(Bf['v'].shape[0]), fill_value=False).to_numpy()
        check('frame: age_known_bias is the planted-model prior at DIA >= 15 in (D79)', (Bf['age_known_bias'].numpy() > 0).tolist() == want_kb.tolist(), f'{int(want_kb.sum())} flagged')
        want_p = (fr_.af_model == 'P').reindex(range(Bf['v'].shape[0]), fill_value=False).to_numpy()
        check('frame: af_P is the planted-model prior at the prior\'s slot (D85 am. 4)', (Bf['af_P'].numpy() > 0).tolist() == want_p.tolist(), f'{int(want_p.sum())} of {len(want_p):,} trees')
    if 'l0' in f_:                                                                       # D78 frames: the per-tree column of nimiwae_l0, unchanged by build
        want_l0 = f_.drop_duplicates(M.K_).set_index(M.K_).l0; got_l0 = pd.Series(Bf['l0'].numpy(), index=pd.MultiIndex.from_frame(sf_.drop_duplicates('_tid').sort_values('_tid')[M.K_]))
        check('frame: l0 is the frame\'s per-tree l0 (D78)', bool(np.allclose(got_l0.to_numpy(), want_l0.loc[got_l0.index].to_numpy(), atol=1e-5)), f'values {sorted(set(np.round(Bf["l0"].numpy(), 2).tolist()))[:8]}')
    else:
        check('frame: l0 is 2 for softwoods and 5 for hardwoods', set(Bf['l0'].unique().tolist()) <= {2.0, 5.0} and bool((Bf['l0'] == 2.0).any()))
    if 'd90_cut' in sq0:                                                                 # D90 frames: the closure / cutoff rule and the neighbour fates
        pk9 = sq0[sq0.d90_cut | sq0.d90_meas].plot_key.drop_duplicates().sample(60, random_state=2).tolist() + [k for k in ('13_1_179_28',) if k in set(sq0.plot_key)]
        f9 = sq0[sq0.plot_key.isin(pk9)].copy(); v9 = A.build(f9)[1]
        B0, _, s0 = A.build(f9, v9); B1, _, s1 = A.build(f9, {**v9, 'frame': {'d90': True}}); ti, po = s1._tid.to_numpy(), s1._pos.to_numpy()
        me = s1.d90_meas.fillna(False).to_numpy(bool); cu = s1.d90_cut.fillna(False).to_numpy(bool) & (B1['sampled'].numpy()[ti, po] > 0)
        check('D90: a sized closure is a measured slot with its recorded DIA (and HT where recorded)', int(me.sum()) > 0 and bool((B1['real'].numpy()[ti[me], po[me]] == 1).all())
              and bool(np.allclose(B1['lD'].numpy()[ti[me], po[me]], np.log(np.clip(s1.s0_dia.to_numpy(np.float64)[me], 0.05, None)), atol=1e-5)) and bool((B1['mD'].numpy()[ti[me], po[me]] == 1).all())
              and bool((B1['l'].numpy()[ti[me]] >= po[me]).all()), f'{int(me.sum())} closure slots')
        lim = np.log(s1.thr_subp.to_numpy(np.float64)[cu] - M.HALF_UNIT)
        check('D90: a sampled cutoff slot is a cutoff at the subplot limit, sampled with the subplot\'s forested share', int(cu.sum()) > 0
              and bool((B1['mode'].numpy()[ti[cu], po[cu]] == M.MODE['cutoff']).all()) and bool(np.allclose(B1['llim'].numpy()[ti[cu], po[cu]], lim, atol=1e-5))
              and bool(np.allclose(B1['psamp'].numpy()[ti[cu], po[cu]], np.clip(s1.forest_subpcond_prop.fillna(0).to_numpy(np.float64)[cu], 0, 1), atol=1e-6)), f'{int(cu.sum())} cutoff slots')
        trees9 = np.unique(ti[me | s1.d90_cut.fillna(False).to_numpy(bool)]); other = np.setdiff1d(np.arange(B1['v'].shape[0]), trees9)
        diff9 = [k for k in B0 if B0[k].shape[:1] == B1[k].shape[:1] and not torch.equal(B0[k][other], B1[k][other])]
        check('D90: the rule changes only closed trees (every other tree builds identically)', diff9 == [] and bool((B0['mode'][trees9] != B1['mode'][trees9]).any()), f'{len(trees9)} closed trees; differing keys elsewhere: {diff9}')
        Bn, _, sn = A.build(f9, {**v9, 'frame': {'nbfate': True}}); ch = Bn['cov'][..., M.NCOV:].numpy(); ti, po = sn._tid.to_numpy(), sn._pos.to_numpy()
        want = np.stack(M.nf_channels(sn), 1)
        sh_ = ch[..., :2 * len(M.NF_GROUPS)]
        check('D90: neighbour channels = shares of counted neighbours and log1p(count) / 3; shares in [0, 1], each size group sums to at most 1',
              Bn['cov'].shape[-1] == M.NCOV + M.NNF and bool(np.allclose(ch[ti, po], want, atol=1e-6)) and bool((sh_ >= 0).all() and (sh_ <= 1 + 1e-6).all())
              and bool((sh_[..., :5].sum(-1) <= 1 + 1e-5).all() and (sh_[..., 5:].sum(-1) <= 1 + 1e-5).all()), f'{int((sn.nf_n_s + sn.nf_n_t > 0).sum()):,} slots with neighbours')
        t43 = s1[(s1.plot_key == '13_1_179_28') & (s1.subp == 4) & (s1.tree == 3)].sort_values('measdate')
        if len(t43):
            ok43 = (t43.d90_meas.tolist() == [False, False, True, False, False, False] and t43.d90_cut.tolist() == [False, False, False, True, True, True]
                    and t43.nf_fire_s.tolist()[3] == 2 and t43.nf_n_s.tolist()[3] == 2 and t43.nf_fire_t.tolist()[3] == 9 and t43.nf_n_t.tolist()[3] == 9)
            check('D90 fixture 13_1_179_28 tree 4-3: closure 2006 measured, cutoff 2011-2021, 2011 neighbours 2 / 2 saplings and 9 / 9 trees dead by fire', ok43)
    if 'd90_cut' in sq0:                                                                 # D91 stage A on the same plots: the other trees' records per slot
        ctx = M.set_context(f9); vp = {**v9, 'frame': {'d90': True, 'nbfate': True, 'pool': True}}
        Bp, _, sp_ = A.build(f9, vp); ti, po = sp_._tid.to_numpy(), sp_._pos.to_numpy(); nbi = Bp['nbi'].numpy()[ti, po]; cnt = np.round(np.expm1(Bp['nbc'].numpy()[ti, po] * 3)).astype(int)
        qs = f9.sort_values(M.K_ + ['measdate']); gset = qs[ctx.own.reindex(qs.index).to_numpy()].groupby(M.SUBP_K + ['invyr']).tree.apply(set)
        bs_ = bc_ = bn_ = 0
        for i_, row in enumerate(sp_[M.SUBP_K + ['invyr', 'tree']].itertuples(index=False)):
            oth = gset.get(tuple(row[:6]), set()) - {row[6]}; got = set(ctx.tree[nbi[i_][nbi[i_] > 0] - 1].tolist())
            bs_ += row[6] in got; bc_ += cnt[i_] != len(oth); bn_ += (got != oth) if len(oth) < M.NB_M else (not got <= oth or len(got) < M.NB_M - 1)
        check('D91: a slot reads exactly the other trees\' records of its subplot visit (never its own), and their count', bs_ == 0 and bc_ == 0 and bn_ == 0 and int((nbi > 0).sum()) > 0,
              f'{len(sp_):,} slots, {int((nbi > 0).sum()):,} neighbour records read; self {bs_}, counts {bc_}, sets {bn_}')
        be9 = M.bench_end(f9[f9.plot_key.isin(pk9[:15])]); Bb, _, sb = A.build(be9, vp); tb, pb = sb._tid.to_numpy(), sb._pos.to_numpy(); nb2 = Bb['nbi'].numpy()[tb, pb]
        lk = sum(int(o_ in set(ctx.tree[x_[x_ > 0] - 1].tolist())) for o_, x_ in zip(sb._orig_tree.to_numpy(), nb2))
        bz = M.bench_sizes(f9[f9.plot_key.isin(pk9[:15])]); Bz2, _, sz = A.build(bz, vp); tz, pz = sz._tid.to_numpy(), sz._pos.to_numpy(); nz2 = Bz2['nbi'].numpy()[tz, pz]
        lk2 = sum(int(o_ in set(ctx.tree[x_[x_ > 0] - 1].tolist())) for o_, x_ in zip(sz.tree.to_numpy(), nz2))
        check('D91: a benchmark copy reads its original\'s neighbours and never its own (hidden) records', lk == 0 and lk2 == 0 and len(sb) > 0, f'{len(sb):,} end-benchmark slots, {len(sz):,} size-benchmark slots')
        Bq_, _, _ = A.build(f9, {**v9, 'frame': {'d90': True, 'nbfate': True}})
        M.set_context(f9[f9.plot_key.isin(pk9[:30])]); stale = False
        try: m26p = A.make_model(vp); m26p.l2q(Bp)
        except AssertionError: stale = True
        M.set_context(f9)
        check('D91: tensors built against one record table are refused under another', stale)
        Bh_, _, _ = A.build(f9, {**v9, 'frame': {'d90': True, 'pool': True, 'nohand': True}}); hi_ = [M.COV.index(c_) for c_ in M.HAND_NB]; ot_ = [j_ for j_ in range(M.NCOV) if j_ not in hi_]
        check('D91: nohand zeroes the hand-built neighbour covariates and nothing else; pool leaves every earlier tensor as it was',
              float(Bh_['cov'][..., hi_].abs().max()) == 0.0 and torch.equal(Bh_['cov'][..., ot_], B1['cov'][..., ot_]) and all(torch.equal(Bp[k_], Bq_[k_]) for k_ in Bq_) and set(Bp) - set(Bq_) == {'nbi', 'nbc', 'ctx_uid'})
    zf = torch.zeros(1, Bf['v'].shape[0], M.DZ)
    mf = A.make_model(vf); af = mf.ages(zf, Bf).detach()[0].numpy(); ti, po = sf_._tid.to_numpy(), sf_._pos.to_numpy(); sa = sf_.assign(a=af[ti, po], yr=(pd.to_datetime(sf_.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=365.25))
    r_ = sa.groupby(M.K_).apply(lambda g: float(((g.a - g.a.iloc[0]) - (g.yr - g.yr.iloc[0])).abs().max()), include_groups=False).max()
    check('frame: age steps equal elapsed time from the dates', r_ < 0.01, f'max error {r_:.4f} yr')
# 28. D93 on the real frame: plot-level pooling reads the plot's other subplots and nothing of the tree's own; practice copies and their targets
if len(sys.argv) > 1 and 'd90_cut' in sq0:
    tr93 = pd.read_parquet(f'{sys.argv[1]}/seq.parquet', filters=[('split', '==', 'train')]); pk93 = sorted(tr93.plot_key.unique())[:120]; f93 = tr93[tr93.plot_key.isin(pk93)]
    c93 = M.set_context(f93); B93, v93, s93 = A.build(f93, frame=dict(d90=True, pool=True, nohand=True, plotpool=True)); B93b, _, _ = A.build(f93, frame=dict(d90=True, pool=True, nohand=True))
    ti, po = s93._tid.to_numpy(), s93._pos.to_numpy(); rk = c93._rk.assign(_r=np.arange(1, len(c93._rk) + 1)); P4 = M.SUBP_K[:4] + ['invyr']; grp = {k_: g_ for k_, g_ in rk.groupby(P4)}
    PV, pvi = c93.PV.numpy(), B93['pvi'].numpy()[ti, po]; pvc = np.round(np.expm1(B93['pvc'].numpy()[ti, po] * 3)).astype(int); bad = own = 0
    for i_ in np.random.default_rng(0).choice(len(s93), 3000, replace=False):
        r_ = s93.iloc[i_]; g_ = grp.get(tuple(int(r_[c]) for c in P4)); want = set() if g_ is None else set(g_[g_.subp != r_.subp]._r); got = set(int(x) for x in PV[pvi[i_]] if x > 0)
        bad += (got != want if len(want) <= M.NP_M else not (got <= want and len(got) == M.NP_M)) or pvc[i_] != len(want); own += any(int(c93._rk.subp.iloc[x - 1]) == int(r_.subp) for x in got)
    check('D93 plot level: each slot reads exactly the records of the plot\'s other subplots at that visit (3,000 slots against brute force), never one of its own subplot; every other tensor as without the rule',
          bad == 0 and own == 0 and all(torch.equal(B93[k_], B93b[k_]) for k_ in B93b) and set(B93) - set(B93b) == {'pvi', 'pvc', 'spcd_raw'}, f'{bad} wrong, {own} own-subplot reads; {float((B93["pvi"] > 0).float().sum() / B93["v"].sum()):.2f} of slots have such records')
    torch.manual_seed(0); m93 = A.make_model(v93, age=True, q='flow', height='t'); m93b = A.make_model({**v93, 'frame': {'d90': True, 'pool': True, 'nohand': True}}, age=True, q='flow', height='t')
    sb93 = M.sub(B93, slice(0, 48)); o93 = m93.l2p(sb93)
    with torch.no_grad():
        for p_ in m93.l2p.parameters(): p_.add_(0.05 * torch.randn_like(p_))
        o1 = m93.l2p(sb93); s2 = dict(sb93); s2['spcd_raw'] = sb93['spcd_raw'] + 1; s3 = dict(sb93); s3['pvi'] = torch.zeros_like(sb93['pvi'])
        rd = float((o1 - m93.l2p(s2)).abs().max()) > 1e-6 and float((o1 - m93.l2p(s3)).abs().max()) > 1e-6
    check('D93 plot level: only the subplot level\'s input widens; its output starts at zero (the model without it); it reads the species flag and the records',
          m93.l2p.inp.in_features == m93b.l2p.inp.in_features + m93.d_model + 2 and not hasattr(m93b.l2p, 'phip') and float(o93.abs().max()) == 0.0 and rd and m93.plot and not m93b.plot)
    Be95, ve95, se95 = A.build(f93, frame=dict(d90=True, pool=True, nohand=True, evt=True)); fl95 = Be95['evt'].numpy()[se95._tid.to_numpy(), se95._pos.to_numpy()]; fs95 = se95.groupby(M.K_, sort=False).cumcount().to_numpy() == 0
    check('D95 event flag on the real frame: a share of intervals between 0.2 and 0.7 (0.39 over all training rows; these 120 plots are Alabama), never at a first slot, and nothing else in the tensors changes',
          0.2 < float(fl95[~fs95].mean()) < 0.7 and float(fl95[fs95].max()) == 0.0 and all(torch.equal(Be95[k_], B93b[k_]) for k_ in B93b) and set(Be95) - set(B93b) == {'evt'}, f'{float(fl95[~fs95].mean()):.3f} of intervals flagged')
    Bd96, vd96, sd96 = A.build(f93, frame=dict(d90=True, pool=True, nohand=True, trig=True)); ef = Bd96['evf'].numpy()[sd96._tid.to_numpy(), sd96._pos.to_numpy()]; fs96 = sd96.groupby(M.K_, sort=False).cumcount().to_numpy() == 0
    md96 = A.make_model(vd96, growth='cfd'); torch.manual_seed(2)
    with torch.no_grad(), A.AgeGrid(md96, M.sub(Bd96, slice(0, 64)), K=4, G=5) as ag96: ga_, gb_ = ag96.joint(0), ag96.joint(4); grid96 = bool(torch.equal(ga_['g'], gb_['g']) and torch.equal(ga_['D'], gb_['D']) and torch.isfinite(ag96.log_weights()).all())
    Bc97, vc97, sc97 = A.build(f93, frame=dict(d90=True, pool=True, nohand=True, trig=True, ceil=True)); rf97 = vc97['ceil_ref']; cr97 = np.exp(Bc97['cref'].numpy())
    grid96 &= all(torch.equal(Bc97[k_], Bd96[k_]) for k_ in Bd96) and set(Bc97) - set(Bd96) == {'cref'} and 5 < rf97['all'][0] < 60 and 40 < rf97['all'][1] < 200 and 3 < cr97[:, 0].min() and cr97[:, 0].max() < 80 and 20 < cr97[:, 1].min() and cr97[:, 1].max() < 250   # am. 5: only the references are added; they are sizes a tree can have
    Bh98, vh98, _ = A.build(f93, frame=dict(d90=True, pool=True, nohand=True, hier=True)); mh98 = A.make_model(vh98, growth='hir'); torch.manual_seed(2)   # D98: the rule adds the event features only; the tree effects are drawn once for the grid
    with torch.no_grad(), A.AgeGrid(mh98, M.sub(Bh98, slice(0, 64)), K=4, G=5) as ag98: ga_, gb_ = ag98.joint(0), ag98.joint(4); grid96 &= bool(torch.equal(ga_['r'], gb_['r']) and torch.equal(ga_['D'], gb_['D']) and torch.isfinite(ag98.log_weights()).all())
    grid96 &= all(torch.equal(Bh98[k_], B93b[k_]) for k_ in B93b) and set(Bh98) - set(B93b) == {'evf'} and torch.equal(Bh98['evf'], Bd96['evf'])
    md97 = A.make_model(vc97, growth='csk'); torch.manual_seed(2)                                 # D97: the ceilings' tree effect is drawn once for the grid as well
    with torch.no_grad(), A.AgeGrid(md97, M.sub(Bc97, slice(0, 64)), K=4, G=5) as ag97: ga_, gb_ = ag97.joint(0), ag97.joint(4); grid96 &= bool(torch.equal(ga_['r'], gb_['r']) and torch.equal(ga_['g'], gb_['g']) and torch.equal(ga_['D'], gb_['D']) and torch.isfinite(ag97.log_weights()).all())
    check('D96 on the real frame: the event features lie in [0, 1], are 0 at every first slot, are present on 0.4 to 0.9 of intervals (0.61 over all training rows); nothing else in the tensors changes; the age grid keeps one draw set of the latent',
          ef.min() >= 0 and ef.max() <= 1 and float(ef[fs96].max()) == 0.0 and 0.4 < float((ef[~fs96].sum(1) > 0).mean()) < 0.9 and all(torch.equal(Bd96[k_], B93b[k_]) for k_ in B93b) and set(Bd96) - set(B93b) == {'evf'} and grid96,
          f'{float((ef[~fs96].sum(1) > 0).mean()):.3f} of intervals with a recorded event')
    pc93 = A.practice_tensors(f93, v93, log=lambda *x: None); bz93 = M.bench_sizes(f93, interval=False); hz = bz93[bz93.hidden & bz93.dia.notna()]
    f93_ = (bz93.truth_E == 0).to_numpy() & ~A.e1_mask(bz93.drop(columns='hidden')).to_numpy()   # the FALSE labels the originals carry: not those before a plot's move, which the frame never gives (D65 item 2)
    check('D93 practice copies: one per benchmark lineage; a hidden sized record is scored and not visible; hidden existence 1 at hidden records, 0 at dropped FALSE labels (those the originals carry: none before a microplot move)',
          pc93['v'].shape[0] == bz93[M.K_].drop_duplicates().shape[0] and int(pc93['p_mD'].sum()) == len(hz) and float((pc93['p_mD'] * pc93['mD']).sum()) == 0.0
          and float((pc93['p_mD'] * (1 - pc93['p_E'])).sum()) == 0.0 and int(((pc93['p_mE'] > 0) & (pc93['p_E'] == 0)).sum()) == int(f93_.sum())
          and float((pc93['p_mE'] * pc93['real']).sum()) == 0.0, f'{pc93["v"].shape[0]} copies, {int(pc93["p_mD"].sum())} hidden sizes, {int(((pc93["p_mE"] > 0) & (pc93["p_E"] == 0)).sum())} hidden FALSE; {int((bz93.truth_E == 0).sum() - f93_.sum())} benchmark FALSE truths before a move')
p4 = torch.nn.Parameter(torch.tensor([3.0, -2.0])); s4 = A.ScheduleFreeAdamW([p4], lr=0.1, wd=0.0, warmup=1)
for t_ in range(5): s4.zero_grad(); (0.5 * (p4 ** 2).sum()).backward(); s4.step()
y4 = p4.detach().clone()
with s4.averaged(): inside = float((p4.detach() - s4.x[0]).abs().max())
check('scoring mid-run reads x and gives y back', inside == 0.0 and float((p4.detach() - y4).abs().max()) == 0.0)
print('checks:', sum(o for _, o in RES), 'of', len(RES)); sys.exit(0 if all(o for _, o in RES) else 1)
