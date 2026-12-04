"""D104: the frame rule `disc` (the climate at the plot beside the ecoregion's) does what it says. PyTorch (the JAX model is held to it by
the equivalence check), trees of 40 fit plots of DATA, perturbed weights.
  C1  rule off: the tensors and the vocabulary carry nothing of the new columns (with --base FRAME, the frame DATA was made from: every
      tensor and the vocabulary equal those built from FRAME's rows)
  C2  rule on: five channels after all others and seven numbers per tree; every other tensor as with the rule off
  C3  the new channels are the frame's columns over their divisors at each tree's slots in date order, 0 at padded slots; the normals are
      the columns standardised on the fitting rows; found here by another route than the tensors' (ranks, not counts)
  C4  a plot without values: channels 0, normals 0 (the mean), its flag 1; nothing else of it and no other tree changes
  C5  the model takes the wider inputs, both statics read the normals, and every new input reaches the bound with a gradient
  C6  the command line records the rule, and a run without it records nothing new
  python -I tests/nimiwae_d104.py DATA REPO [--base FRAME]"""
import sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import records
from nimiwae.cli import parser, frame_of, run_record
from nimiwae.constants import TREE_KEY, MAX_SLOTS, COVARIATES, DISC_CHANNELS, DISC_NORMAL_COLUMNS, N_DISC_CHANNELS, N_DISC_NORMALS
from nimiwae.jax.equivalence import perturbed
from nimiwae.model import make_model
from nimiwae.rules import frame_rules
from nimiwae.tensors import build_tensors
data, visit, bad = sys.argv[1], TREE_KEY + ['invyr'], 0
base = sys.argv[sys.argv.index('--base') + 1] if '--base' in sys.argv else None
NEW = list(DISC_CHANNELS) + list(DISC_NORMAL_COLUMNS) + ['dc_months', 'dc_ok']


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


rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
assert set(NEW) <= set(rows.columns), 'DATA is not a d104 frame (nimiwae104_frame.py)'
plots = set(pd.Series(sorted(rows.plot_key.unique())).sample(40, random_state=0)) | set(rows[~rows.dc_ok].plot_key.unique()[:1])       # and a plot off the raster, if there is one
heights = pd.read_parquet(f'{data}/ht_refs.parquet')
sample = rows[rows.plot_key.isin(plots)].merge(heights, on=visit, how='left')
P = dict(d90=True, pool=True, nohand=True)
off, v_off = built(sample, P)
on, v_on = built(sample, dict(P, disc=True))
n, width = off['valid'].shape[0], off['covariates'].shape[-1]
print(f'{n} trees of {len(plots)} plots, {int(off["valid"].sum()):,} slots; {int((~sample.dc_ok).sum())} rows of a plot without values')

# C1
nothing = 'disc_normals' not in off and width == len(COVARIATES) and not set(DISC_NORMAL_COLUMNS) & set(v_off['_norm']) and 'disc' not in v_off.get('frame', {}) and not frame_rules(v_off).disc_climate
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
differ = same(on, off, but=('covariates', 'disc_normals', 'record_table_id'))
check('C2 rule on: five channels after all others, seven numbers per tree, every other tensor as with the rule off',
      on['covariates'].shape[-1] == width + N_DISC_CHANNELS == width + 5 and torch.equal(on['covariates'][..., :width], off['covariates']) and tuple(on['disc_normals'].shape) == (n, N_DISC_NORMALS)
      and N_DISC_NORMALS == 7 and not differ and frame_rules(v_on).disc_climate and v_on['frame'] == dict(P, disc=True) and {k: v for k, v in v_on.items() if k not in ('_norm', 'frame')} == {k: v for k, v in v_off.items() if k not in ('_norm', 'frame')},
      f'{on["covariates"].shape[-1]} covariates; other tensors that differ: {differ}')

# C3: another route to where a row sits. Trees in the order of their keys, slots by the rank of the date
keys = sample[TREE_KEY].drop_duplicates().sort_values(TREE_KEY).reset_index(drop=True)
keys['tree_at'] = np.arange(len(keys))
placed = sample.merge(keys, on=TREE_KEY)
placed['slot_at'] = placed.groupby(TREE_KEY).measdate.rank(method='first').astype(int) - 1
assert len(keys) == n and placed.slot_at.max() < MAX_SLOTS
want = np.zeros((n, MAX_SLOTS, N_DISC_CHANNELS), np.float32)
for j, (column, by) in enumerate(DISC_CHANNELS.items()):
    want[placed.tree_at.to_numpy(), placed.slot_at.to_numpy(), j] = np.nan_to_num(placed[column].to_numpy(float) / by, nan=0.0)
got = on['covariates'][..., width:].numpy()
first = placed[placed.slot_at == 0].sort_values('tree_at')
normals = np.stack([np.nan_to_num((first[c].to_numpy(float) - sample[c].mean()) / sample[c].std(), nan=0.0) for c in DISC_NORMAL_COLUMNS] + [1.0 - first.dc_ok.to_numpy(float)], 1)
padded = on['valid'].numpy() == 0
spread = got[~padded].std(0)
check('C3 the channels are the frame\'s columns over their divisors at each tree\'s slots in date order and 0 at padded slots; the normals are the columns standardised on the fitting rows',
      float(np.abs(got - want).max()) < 1e-6 and float(np.abs(got[padded]).max() if padded.any() else 0.0) == 0 and float(np.abs(on['disc_normals'].numpy() - normals).max()) < 1e-4
      and bool((spread > 0.3).all() and (spread < 3).all()),
      f'largest difference {float(np.abs(got - want).max()):.1e} (channels), {float(np.abs(on["disc_normals"].numpy() - normals).max()):.1e} (normals); '
      f'spread of the channels over the slots {", ".join(f"{s:.2f}" for s in spread)}')

# C4: a plot without values. One of the sample's is made so (its own, if DATA has one, is in the sample already)
gone = sorted(sample[sample.dc_ok].plot_key.unique())[0]
holed = sample.copy()
of_plot = (holed.plot_key == gone).to_numpy()
holed.loc[of_plot, list(DISC_CHANNELS) + list(DISC_NORMAL_COLUMNS)] = np.nan
holed.loc[of_plot, 'dc_ok'] = False
hole, _ = built(holed, vocabulary=v_on)
on, _ = built(sample, vocabulary=v_on)
trees = torch.tensor(np.isin(np.arange(n), placed[placed.plot_key == gone].tree_at.unique()))
real = int((~sample.dc_ok).sum())
real_trees = torch.tensor(np.isin(np.arange(n), placed[~placed.dc_ok.to_numpy()].tree_at.unique()))
check('C4 a plot without values: channels 0, normals 0, flag 1; its other tensors and every other tree unchanged',
      float(hole['covariates'][trees][..., width:].abs().max()) == 0 and float(hole['disc_normals'][trees][:, :-1].abs().max()) == 0 and bool((hole['disc_normals'][trees][:, -1] == 1).all())
      and bool((hole['disc_normals'][~trees][:, -1] == on['disc_normals'][~trees][:, -1]).all()) and torch.equal(hole['covariates'][~trees], on['covariates'][~trees])
      and torch.equal(hole['disc_normals'][~trees], on['disc_normals'][~trees]) and torch.equal(hole['covariates'][..., :width], on['covariates'][..., :width])
      and not same(hole, on, but=('covariates', 'disc_normals', 'record_table_id'))
      and (real == 0 or (float(on['covariates'][real_trees][..., width:].abs().max()) == 0 and bool((on['disc_normals'][real_trees][:, -1] == 1).all()))),
      f'{int(trees.sum())} trees of plot {gone} made so; {int(real_trees.sum())} trees of a plot that is so in DATA')

# C5: the model
torch.manual_seed(0)
model = perturbed(make_model(v_on, age=True, q='flow', height='t', growth='cft')).eval()
plain = make_model(v_off, age=True, q='flow', height='t', growth='cft')
wider = (model.decoder_covariates.in_features == plain.decoder_covariates.in_features + 5 and model.encoder_input.in_features == plain.encoder_input.in_features + 5
         and model.encoder_statics.output.in_features == plain.encoder_statics.output.in_features + 7 and model.prior_statics.output.in_features == plain.prior_statics.output.in_features + 7
         and model.encoder_statics.disc_normals and model.prior_statics.disc_normals and not plain.encoder_statics.disc_normals)
part = {name: t[:300].clone() for name, t in on.items()}
part['covariates'].requires_grad_(True); part['disc_normals'].requires_grad_(True)
log_weight = model.joint(part, 4)['log_weight']
bound = (torch.logsumexp(log_weight, 0) - np.log(4)).mean()
channel_gradient, normal_gradient = torch.autograd.grad(bound, [part['covariates'], part['disc_normals']])
reach = channel_gradient[..., width:].abs().sum((0, 1))
check('C5 the model takes the wider inputs, both statics read the normals, and every new input reaches the bound with a gradient',
      bool(wider and torch.isfinite(bound) and (reach > 0).all() and (normal_gradient.abs().sum(0) > 0).all()),
      f'bound {float(bound.detach()):.2f} nats per tree on 300 trees; gradient mass per channel {", ".join(f"{g:.1e}" for g in reach.tolist())}; per normal {", ".join(f"{g:.1e}" for g in normal_gradient.abs().sum(0).tolist())}')

# C6: the command line
common = ['--data', 'x', '--out', 'y', '--q', 'flow', '--d74', '1', '--d76', '1', '--growth', 'cft', '--d90', '1', '--pool', '1', '--nohand', '1']
with_rule, without = parser().parse_args(common + ['--disc', '1']), parser().parse_args(common)
check('C6 the command line records the rule, and a run without it records nothing new',
      frame_of(with_rule) == dict(P, disc=True) and run_record(with_rule)['frame'] == dict(P, disc=True) and frame_of(without) == P and 'disc' not in str(run_record(without)),
      f'{run_record(with_rule)["frame"]}')
print('D104 CHECKS:', 'the rule does what it says' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
