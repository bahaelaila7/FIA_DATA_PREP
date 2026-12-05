"""D93 am. 8: the rule for a training that came apart (`nimiwae70_cv.py --apart`) on made-up run folders whose answers are known.

  F1  the bound rises to the end                                                  -> held
  F2  the bound at the last epoch 0.30 under its largest value                    -> came_apart
  F3  0.20 under (inside the bar of 0.25), and exactly at the bar                 -> held
  F4  trained to the end, one epoch's loss not finite                             -> came_apart
  F5  stopped at epoch 30, everything finite                                      -> unfinished (no reading)
  F6  stopped at epoch 48 with a loss that is not finite; a monitor bound not finite -> came_apart
  F7  what comes next: seed 0 came apart -> not_adopted, no second training; seed 0 held, no seed 1 -> train_seed_1; seed 1 unfinished
      -> train_seed_1; both held -> compare107; seed 1 came apart -> not_adopted; no seed 0 -> train_seed_0
  F8  the curves of the runs measured so far (their largest value, its epoch, the value at 60): the six that held, the two that did not
  F9  refusals: a seed-1 folder named as an arm, an arm named twice, no arm

  python -I tests/nimiwae_d93_apart.py REPO"""
import json, os, shutil, sys, tempfile

repo = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, repo)
from nimiwae import compare

EPOCH = 60


def write_run(out, name, bounds, losses=None, finished=True):
    """a run folder: bounds {epoch: monitor bound}, losses {epoch (from 1): loss} (default: finite to the last epoch of bounds)"""
    folder = f'{out}/{name}/f0_age1'; os.makedirs(folder)
    last = max(bounds)
    losses = {e: 100.0 - e for e in range(1, last + 1)} if losses is None else losses
    with open(f'{folder}/run.log', 'w') as f:
        f.write('train trees 10; slots 20\n')
        for e, x in sorted(losses.items()): f.write(json.dumps(dict(epoch=e - 1, loss=x, seconds=1.0)) + ' 1s\n')
    json.dump([dict(epoch=e, fit_bound=x + 0.1, monitor_bound=x) for e, x in sorted(bounds.items())], open(f'{folder}/curve.json', 'w'))
    if finished: open(f'{folder}/model_e{EPOCH}.pt', 'w').close()


rising = lambda top=2.0: {e: top * e / EPOCH for e in range(2, EPOCH + 1, 2)}
falls = lambda by, top=2.0, at=40: {e: (top * e / at if e <= at else top - by * (e - at) / (EPOCH - at)) for e in range(2, EPOCH + 1, 2)}
passed = []


def check(name, ok, said):
    passed.append(bool(ok)); print('PASS' if ok else 'FAIL', name + ':', said, flush=True)


def quiet(call):
    stdout, sys.stdout = sys.stdout, open(os.devnull, 'w')
    try: return call()
    finally: sys.stdout.close(); sys.stdout = stdout


out = tempfile.mkdtemp(prefix='d93_apart_')
try:
    state = lambda run: compare.training_state(f'{out}/{run}/f0_age1', EPOCH)
    write_run(out, 'rises', rising())
    s = state('rises')
    check('F1 the bound rises to the end', s['state'] == 'held' and s['fall'] == 0 and s['largest_epoch'] == EPOCH, f"{s['state']}, fall {s['fall']:.3f}")
    write_run(out, 'falls30', falls(0.30))
    s = state('falls30')
    check('F2 0.30 under its largest value', s['state'] == 'came_apart' and abs(s['fall'] - 0.30) < 1e-9 and s['largest_epoch'] == 40, f"{s['state']}, fall {s['fall']:.3f} from epoch {s['largest_epoch']}")
    write_run(out, 'falls20', falls(0.20)); write_run(out, 'at_bar', {**rising(), 58: 2.25, 60: 2.0})
    s, t = state('falls20'), state('at_bar')
    check('F3 inside the bar, and exactly at it', s['state'] == 'held' and t['state'] == 'held' and t['fall'] == compare.APART_FALL, f"{s['state']} (fall {s['fall']:.3f}), {t['state']} (fall {t['fall']:.3f})")
    write_run(out, 'nan_loss', rising(), losses={**{e: 100.0 - e for e in range(1, EPOCH + 1)}, 37: float('nan')})
    s = state('nan_loss')
    check('F4 trained to the end, one loss not finite', s['state'] == 'came_apart' and s['not_finite_epochs'] == [37] and s['finished'], f"{s['state']}: {s['why']}")
    write_run(out, 'stopped30', {e: x for e, x in rising().items() if e <= 30}, finished=False)
    s = state('stopped30')
    check('F5 stopped at epoch 30, everything finite', s['state'] == 'unfinished' and s['epochs_logged'] == 30, f"{s['state']}, {s['epochs_logged']} epochs")
    write_run(out, 'died48', {e: x for e, x in falls(26.0, 1.2, 16).items() if e <= 44}, losses={**{e: 100.0 - e for e in range(1, 45)}, **{e: float('nan') for e in range(45, 49)}}, finished=False)
    write_run(out, 'inf_bound', {**rising(), 50: float('-inf')})
    s, t = state('died48'), state('inf_bound')
    check('F6 a loss or a monitor bound not finite', s['state'] == 'came_apart' and s['not_finite_epochs'] == [45, 46, 47, 48] and not s['finished'] and t['state'] == 'came_apart' and t['not_finite_epochs'] == [50],
          f"{s['state']} ({s['why']}), {t['state']} ({t['why']})")
    # F7: what comes next
    for arm, seed_1 in (('a_apart', None), ('b_alone', None), ('c_running', 'stopped'), ('d_both', 'held'), ('e_second', 'apart')):
        write_run(out, arm, falls(0.30) if arm == 'a_apart' else rising())
        if seed_1 == 'stopped': write_run(out, arm + '_s1', {e: x for e, x in rising().items() if e <= 30}, finished=False)
        if seed_1 == 'held': write_run(out, arm + '_s1', rising(1.9))
        if seed_1 == 'apart': write_run(out, arm + '_s1', falls(1.0))
    r = quiet(lambda: compare.came_apart(out, 'a_apart,b_alone,c_running,d_both,e_second,f_none', EPOCH, 'apart_test.json'))['arms']
    following = {arm: r[arm]['next'] for arm in r}
    check('F7 what comes next', following == dict(a_apart='not_adopted', b_alone='train_seed_1', c_running='train_seed_1', d_both='compare107', e_second='not_adopted', f_none='train_seed_0')
          and r['a_apart']['verdict'] == 'not_adopted' and 'seed 0' in r['a_apart']['why'] and 'seed 1' in r['e_second']['why'] and 'verdict' not in r['d_both']
          and r['b_alone']['seed_1']['state'] == 'absent' and json.load(open(f'{out}/apart_test.json'))['arms'].keys() == r.keys(), str(following))
    # F8: the curves of the runs measured on the GPU machine so far (largest value, its epoch, the value at 60 or at the last epoch)
    measured = dict(d92_cft=(2.089, 60, 2.089), d93_s1=(1.973, 60, 1.973), d93_pp=(2.151, 60, 2.151), d104_cft=(2.096, 60, 2.096), d93_pred=(1.587, 40, -2.452))
    for run, (largest, at, last) in measured.items():
        write_run(out, 'm_' + run, {**{e: largest * e / at for e in range(2, at + 1, 2)}, **{e: largest + (last - largest) * (e - at) / max(EPOCH - at, 1) for e in range(at + 2, EPOCH + 1, 2)}})
    states = {run: state('m_' + run) for run in measured}
    check('F8 the runs measured so far', all(states[run]['state'] == 'held' and states[run]['fall'] == 0 for run in measured if run != 'd93_pred')
          and states['d93_pred']['state'] == 'came_apart' and abs(states['d93_pred']['fall'] - 4.039) < 1e-9 and state('died48')['state'] == 'came_apart',
          ', '.join(f"{run} {states[run]['state']} ({states[run]['fall']:.3f})" for run in measured) + ', a run that died at 48 came_apart')
    refused = []
    for arms in ('rises_s1', 'rises,rises', ''):
        try: quiet(lambda: compare.came_apart(out, arms, EPOCH, 'x.json')); refused.append(False)
        except AssertionError: refused.append(True)
    check('F9 refusals', all(refused), 'a seed-1 folder as an arm, an arm named twice, no arm')
finally: shutil.rmtree(out)
print(f'D93 APART CHECKS: {"the rule reads as registered" if all(passed) else "FAILED"} ({sum(passed)} of {len(passed)})')
sys.exit(0 if all(passed) else 1)
