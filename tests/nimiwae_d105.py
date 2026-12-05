"""D105: the frame rule `stand` (what the stand shows at a visit, as plain inputs of every slot) does what it says. PyTorch (the JAX model
is held to it by the equivalence check), trees of 40 fit plots of DATA, perturbed weights.
  C1  rule off: the tensors and the vocabulary carry nothing of the new columns (with --base FRAME, the frame DATA was made from: every
      tensor and the vocabulary equal those built from FRAME's rows)
  C2  rule on: 26 channels after all others; every other tensor and the vocabulary (but its record of the rule) as with the rule off; the
      same channels with the plot level on
  C3  the new channels are the frame's columns at the registered scales at each tree's slots in date order, 0 at padded slots; found here
      by another route than the tensors' (ranks, not counts); a size class is one flag or "not known", never both, never neither
  C4  a plot whose seedlings, stand age and size classes are not known: those channels 0, their flags 1; nothing else of it and no other
      tree changes
  C5  the model takes the wider inputs (encoder, decoder, both subplot levels) and every new channel reaches the bound with a gradient
  C6  the command line records the rule, and a run without it records nothing new
  python -I tests/nimiwae_d105.py DATA REPO [--base FRAME]"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import records
from nimiwae.cli import parser, frame_of, run_record
from nimiwae.constants import TREE_KEY, MAX_SLOTS, COVARIATES, STAND_COLUMNS, N_STAND_CHANNELS
from nimiwae.jax.equivalence import perturbed
from nimiwae.model import make_model
from nimiwae.rules import frame_rules
from nimiwae.tensors import build_tensors
data, visit, bad = sys.argv[1], TREE_KEY + ['invyr'], 0
base = sys.argv[sys.argv.index('--base') + 1] if '--base' in sys.argv else None
NEW = list(STAND_COLUMNS) + ['st_seed_same_own', 'st_seed_all_own']            # the frame's 16 columns; the rule reads the first 14
NAMES = (['seedlings of the species', 'seedlings', 'seedlings not known', 'microplots', 'stand age', 'stand age not known']
         + [f'stdsz {c}' for c in (1, 2, 3, 5)] + ['stdsz not known'] + [f'fldsz {c}' for c in range(6)] + ['fldsz not known']
         + ['small n sub', 'small same n sub', 'small n oth', 'small same n oth', 'small dia sub', 'small same dia sub', 'small dia oth', 'small same dia oth'])
VALUES = [0, 1, 3, 4] + list(range(18, 26))                                    # the channels that are quantities (the others are flags)


def check(label, ok, detail=''):
    global bad
    bad += not ok
    print(('PASS ' if ok else 'FAIL ') + label + (f': {detail}' if detail else ''), flush=True)


def same(a, b, but=()):
    """the names of the tensors that differ between two batches (but: names left out)"""
    return sorted(name for name in set(a) | set(b) if name not in but and (name not in a or name not in b or a[name].shape != b[name].shape or not torch.equal(a[name], b[name])))


def built(rows, frame=None, vocabulary=None):
    records.set_record_table(rows)
    if vocabulary is None: _, vocabulary, _ = build_tensors(rows, frame=frame)
    return build_tensors(rows, vocabulary)[0], vocabulary


def expected(f):
    """the 26 channels of the frame's rows, written out from the registration (DECISIONS D105), one column a channel"""
    known = lambda c: f[c].fillna(0).to_numpy(float)
    out = [np.log1p(known('st_seed_same_oth')), np.log1p(known('st_seed_all_oth')), f.st_seed_all_oth.isna().to_numpy(float), f.st_micro_oth.to_numpy(float) / 3,
           np.log1p(known('st_age')) / 5, f.st_age.isna().to_numpy(float)]
    out += [(f.st_stdsz == code).to_numpy(float) for code in (1, 2, 3, 5)] + [f.st_stdsz.isna().to_numpy(float)]
    out += [(f.st_fldsz == code).to_numpy(float) for code in (0, 1, 2, 3, 4, 5)] + [f.st_fldsz.isna().to_numpy(float)]
    out += [np.log1p(known(f'st_small_{same_}n_{where}')) for where in ('sub', 'oth') for same_ in ('', 'same_')]
    out += [known(f'st_small_{same_}dia_{where}') / 5 for where in ('sub', 'oth') for same_ in ('', 'same_')]
    return np.stack(out, 1)


assert len(NAMES) == N_STAND_CHANNELS == 26
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
assert set(NEW) <= set(rows.columns), 'DATA is not a d105 frame (nimiwae105_frame.py)'
unknown_rows = rows.st_seed_all_oth.isna() | rows.st_age.isna() | rows.st_stdsz.isna()
plots = set(pd.Series(sorted(rows.plot_key.unique())).sample(40, random_state=0)) | set(rows[unknown_rows].plot_key.unique()[:1])     # and a plot with something not known, if there is one
heights = pd.read_parquet(f'{data}/ht_refs.parquet')
sample = rows[rows.plot_key.isin(plots)].merge(heights, on=visit, how='left')
P = dict(d90=True, pool=True, nohand=True)
off, v_off = built(sample, P)
on, v_on = built(sample, dict(P, stand=True))
n, width = off['valid'].shape[0], off['covariates'].shape[-1]
print(f'{n} trees of {len(plots)} plots, {int(off["valid"].sum()):,} slots; rows with seedlings / stand age / size class not known: '
      f'{int(sample.st_seed_all_oth.isna().sum())} / {int(sample.st_age.isna().sum())} / {int(sample.st_stdsz.isna().sum())}')

# C1
nothing = width == len(COVARIATES) and 'stand' not in v_off.get('frame', {}) and not frame_rules(v_off).stand_inputs and not any(str(k).startswith('st_') for k in v_off['_norm'])
detail = f'{width} covariates'
if base:
    old = pd.read_parquet(f'{base}/seq.parquet', filters=[('split', '==', 'train')])
    assert not set(NEW) & set(old.columns), '--base is a frame that has the new columns already'
    old_batch, old_vocabulary = built(old[old.plot_key.isin(plots)].merge(heights, on=visit, how='left'), P)
    off, v_off = built(sample, P)                                   # built again after the base: the record table in force is this frame's
    differ = same(off, old_batch, but=('record_table_id',))
    nothing &= not differ and v_off == old_vocabulary
    detail += f'; against the base frame {len(off)} tensors, {len(differ)} differ{" " + str(differ) if differ else ""}; the vocabulary {"the same" if v_off == old_vocabulary else "DIFFERS"}'
check('C1 rule off: nothing of the new columns in the tensors or the vocabulary' + (', and both equal those of the base frame' if base else ''), nothing, detail)

# C2
on, v_on = built(sample, vocabulary=v_on)
differ = same(on, off, but=('covariates', 'record_table_id'))
with_plot, _ = built(sample, dict(P, stand=True, plotpool=True))
on, _ = built(sample, vocabulary=v_on)                              # built again: the record table in force is this vocabulary's
check('C2 rule on: 26 channels after all others, every other tensor and the vocabulary as with the rule off; the same channels with the plot level',
      on['covariates'].shape[-1] == width + N_STAND_CHANNELS and torch.equal(on['covariates'][..., :width], off['covariates']) and not differ and frame_rules(v_on).stand_inputs
      and v_on['frame'] == dict(P, stand=True) and {k: v for k, v in v_on.items() if k != 'frame'} == {k: v for k, v in v_off.items() if k != 'frame'}
      and torch.equal(with_plot['covariates'], on['covariates']),
      f'{on["covariates"].shape[-1]} covariates; other tensors that differ: {differ}')

# C3: another route to where a row sits. Trees in the order of their keys, slots by the rank of the date
keys = sample[TREE_KEY].drop_duplicates().sort_values(TREE_KEY).reset_index(drop=True)
keys['tree_at'] = np.arange(len(keys))
placed = sample.merge(keys, on=TREE_KEY)
placed['slot_at'] = placed.groupby(TREE_KEY).measdate.rank(method='first').astype(int) - 1
assert len(keys) == n and placed.slot_at.max() < MAX_SLOTS
want = np.zeros((n, MAX_SLOTS, N_STAND_CHANNELS), np.float32)
want[placed.tree_at.to_numpy(), placed.slot_at.to_numpy()] = expected(placed)
got = on['covariates'][..., width:].numpy()
padded = on['valid'].numpy() == 0
there = got[~padded]
spread = there.std(0)
one_class = bool((there[:, 6:11].sum(1) == 1).all() and (there[:, 11:18].sum(1) == 1).all())
check('C3 the channels are the frame\'s columns at the registered scales at each tree\'s slots in date order and 0 at padded slots; a size class is one flag or "not known"',
      float(np.abs(got - want).max()) < 1e-6 and float(np.abs(got[padded]).max() if padded.any() else 0.0) == 0 and one_class and bool((spread[VALUES] > 0.1).all() and (spread[VALUES] < 3).all())
      and bool(np.isfinite(got).all()),
      f'largest difference {float(np.abs(got - want).max()):.1e}; spread of the quantities over the slots: ' + ', '.join(f'{NAMES[j]} {spread[j]:.2f}' for j in VALUES)
      + '; share of the slots with a flag up: ' + ', '.join(f'{NAMES[j]} {there[:, j].mean():.3f}' for j in range(N_STAND_CHANNELS) if j not in VALUES))

# C4: a plot where the seedlings, the stand's age and its size classes are not known. One of the sample's is made so
whole = sample[~(sample.st_seed_all_oth.isna() | sample.st_age.isna() | sample.st_stdsz.isna() | sample.st_fldsz.isna())]
gone = sorted(whole.plot_key.unique())[0]
holed = sample.copy()
of_plot = (holed.plot_key == gone).to_numpy()
holed.loc[of_plot, ['st_seed_same_oth', 'st_seed_all_oth', 'st_age', 'st_stdsz', 'st_fldsz']] = np.nan
holed.loc[of_plot, 'st_micro_oth'] = 0
hole, _ = built(holed, vocabulary=v_on)
on, _ = built(sample, vocabulary=v_on)
trees = torch.tensor(np.isin(np.arange(n), placed[placed.plot_key == gone].tree_at.unique()))
slots = hole['valid'][trees].bool()
zeroed, raised, kept = [0, 1, 3, 4] + list(range(6, 10)) + list(range(11, 17)), [2, 5, 10, 17], list(range(18, 26))
new_hole, new_on = hole['covariates'][trees][..., width:], on['covariates'][trees][..., width:]
check('C4 a plot without seedlings, stand age and size classes: those channels 0, their flags 1; the small trees, its other tensors and every other tree unchanged',
      float(new_hole[..., zeroed].abs().max()) == 0 and bool((new_hole[..., raised][slots] == 1).all()) and torch.equal(new_hole[..., kept], new_on[..., kept])
      and torch.equal(hole['covariates'][~trees], on['covariates'][~trees]) and torch.equal(hole['covariates'][..., :width], on['covariates'][..., :width])
      and not same(hole, on, but=('covariates', 'record_table_id')) and float(new_on[..., raised].sum()) == 0,
      f'{int(trees.sum())} trees of plot {gone} made so, {int(slots.sum())} slots')

# C5: the model
torch.manual_seed(0)
model = perturbed(make_model(v_on, age=True, q='flow', height='t', growth='cft')).eval()
plain = make_model(v_off, age=True, q='flow', height='t', growth='cft')
wider = (model.decoder_covariates.in_features == plain.decoder_covariates.in_features + 26 and model.encoder_input.in_features == plain.encoder_input.in_features + 26
         and model.encoder_subplot.input.in_features == plain.encoder_subplot.input.in_features + 26 and model.decoder_subplot.input.in_features == plain.decoder_subplot.input.in_features + 26
         and model.encoder_statics.output.in_features == plain.encoder_statics.output.in_features and model.prior_statics.output.in_features == plain.prior_statics.output.in_features)
part = {name: t[:300].clone() for name, t in on.items()}
part['covariates'].requires_grad_(True)
log_weight = model.joint(part, 4)['log_weight']
bound = (torch.logsumexp(log_weight, 0) - np.log(4)).mean()
channel_gradient, = torch.autograd.grad(bound, [part['covariates']])
reach = channel_gradient[..., width:].abs().sum((0, 1))
check('C5 the model takes the wider inputs (encoder, decoder, both subplot levels; the statics as they were), and every new channel reaches the bound with a gradient',
      bool(wider and torch.isfinite(bound) and (reach > 0).all()),
      f'bound {float(bound.detach()):.2f} nats per tree on 300 trees; gradient mass per channel, smallest {float(reach.min()):.1e} ({NAMES[int(reach.argmin())]}), largest {float(reach.max()):.1e} ({NAMES[int(reach.argmax())]})')

# C6: the command line
common = ['--data', 'x', '--out', 'y', '--q', 'flow', '--d74', '1', '--d76', '1', '--growth', 'cft', '--d90', '1', '--pool', '1', '--nohand', '1']
with_rule, without = parser().parse_args(common + ['--stand', '1']), parser().parse_args(common)
check('C6 the command line records the rule, and a run without it records nothing new',
      frame_of(with_rule) == dict(P, stand=True) and run_record(with_rule)['frame'] == dict(P, stand=True) and frame_of(without) == P and 'stand' not in str(run_record(without)),
      f'{run_record(with_rule)["frame"]}')
print('D105 CHECKS:', 'the rule does what it says' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
