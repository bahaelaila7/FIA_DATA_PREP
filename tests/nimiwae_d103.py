"""D103: the form trm does what it says. PyTorch (the JAX model is held to it by the equivalence check), trees of 40 fit plots of DATA,
perturbed weights.
  R1  an interval starts at the last visible reading: the path after one does not depend on z, is that reading plus a growth that is
      not negative, and the reading's scale is noise and departure x that growth
  R2  the level multiplies the rate: by exp(spread) where no measured interval comes before, by less where one does
  R3  the share acts only after a measured interval: with the share at 1 the level no longer moves those intervals, and moves the others as before
  R4  a reading's log density is a density of the log diameter
  R5  a hidden reading tells nothing: the path does not change with the values at a slot whose diameter is not visible, nor with the
      crown recorded at a tree's last slot
  python -I tests/nimiwae_d103.py DATA REPO"""
import math, sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import records
from nimiwae.constants import TREE_KEY, LATENT_DIM, MAX_SLOTS
from nimiwae.growth import years
from nimiwae.jax.equivalence import perturbed
from nimiwae.model import make_model
from nimiwae.tensors import build_tensors
data, visit, bad = sys.argv[1], TREE_KEY + ['invyr'], 0


def check(label, ok, detail=''):
    global bad
    bad += not ok
    print(('PASS ' if ok else 'FAIL ') + label + (f': {detail}' if detail else ''), flush=True)


rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')])
plots = pd.Series(sorted(rows.plot_key.unique())).sample(40, random_state=0)
sample = rows[rows.plot_key.isin(set(plots))].merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
records.set_record_table(sample)
frame = dict(d90=True, pool=True, nohand=True, hier=True)
_, vocabulary, _ = build_tensors(sample, frame=frame)
batch = build_tensors(sample, vocabulary)[0]
n, K = batch['valid'].shape[0], 3
torch.manual_seed(0)
model = perturbed(make_model(vocabulary, age=True, q='flow', height='t', growth='trm')).eval()
form = model.growth
visible, duration, reading = batch['has_dia'] * batch['valid'] > 0, years(batch), torch.exp(batch['log_dia'])
after = torch.zeros_like(visible); after[:, 1:] = visible[:, :-1]                        # the slots whose slot before has a visible diameter
start = torch.zeros_like(reading); start[:, 1:] = reading[:, :-1]
measured_before = torch.zeros_like(visible)                                               # the slots that follow a measured interval
measured_before[:, 2:] = visible[:, :-2] & visible[:, 1:-1] & (duration[:, 1:-1] > 0.5)
print(f'{n} trees of 40 plots; {int(after.sum()):,} slots after a visible reading, {int((after & measured_before).sum()):,} of them after a measured interval')
z, other_z, effects = torch.randn(K, n, LATENT_DIM), torch.randn(K, n, LATENT_DIM), 0.5 * torch.randn(K, n, 2)
faster = effects + torch.tensor([1.0, 0.0])
with torch.no_grad():
    decoded, other, fast = model.decode(z, batch, None, effects), model.decode(other_z, batch, None, effects), model.decode(z, batch, None, faster)
    population = form.population(model.prior_statics(batch), batch)
grown, grown_fast = (decoded.dia - start[None])[:, after], (fast.dia - start[None])[:, after]
elsewhere = (batch['valid'] > 0) & ~after
scale = torch.sqrt(population['noise'][None, :, None] ** 2 + (population['departure'][None, :, None] * (decoded.dia - start[None])) ** 2)
check('R1: after a visible reading the path is the same for another z, is that reading plus a growth that is not negative, and the scale is noise and departure x that growth',
      float((decoded.dia - other.dia)[:, after].abs().max()) == 0 and float(grown.min()) >= 0 and float((decoded.dia - other.dia)[:, elsewhere].abs().mean()) > 1e-3
      and float((decoded.dia_scale - scale)[:, after].abs().max()) < 1e-5 and float((decoded.dia_scale[:, :, 0] - population['noise'][None]).abs().max()) < 1e-6,
      f'largest difference between two z after a reading {float((decoded.dia - other.dia)[:, after].abs().max()):.1e} in (elsewhere, mean {float((decoded.dia - other.dia)[:, elsewhere].abs().mean()):.2f} in); '
      f'growth {float(grown.min()):.3f} to {float(grown.max()):.2f} in; scale against its formula {float((decoded.dia_scale - scale)[:, after].abs().max()):.1e}')

growing = (grown > 1e-4)
ratio = torch.where(growing, grown_fast / grown.clamp(min=1e-9), torch.ones_like(grown))
spread = population['spread'][None, :, None].expand(K, -1, MAX_SLOTS)[:, after]
free, held = ~measured_before[after][None].expand(K, -1) & growing, measured_before[after][None].expand(K, -1) & growing
check('R2: a level one unit higher multiplies the growth by exp(spread) where no measured interval comes before, by less (and more than 1) where one does',
      float((ratio[free] / torch.exp(spread[free]) - 1).abs().max()) < 1e-4 and bool((ratio[held] < torch.exp(spread[held]) * (1 - 1e-4)).all()) and bool((ratio[held] > 1).all()),
      f'{int(free.sum()):,} intervals without: largest relative error {float((ratio[free] / torch.exp(spread[free]) - 1).abs().max()):.1e}; {int(held.sum()):,} with: the factor is '
      f'{float((torch.log(ratio[held]) / spread[held]).min()):.2f} to {float((torch.log(ratio[held]) / spread[held]).max()):.2f} of the spread')

with torch.no_grad():
    kept = form.share[-1].bias.clone(), form.share[-1].weight.clone()
    form.share[-1].bias.fill_(30.0); form.share[-1].weight.zero_()                      # the share at 1
    whole, whole_fast = model.decode(z, batch, None, effects), model.decode(z, batch, None, faster)
    form.share[-1].bias.copy_(kept[0]); form.share[-1].weight.copy_(kept[1])
whole_grown, whole_grown_fast = (whole.dia - start[None])[:, after], (whole_fast.dia - start[None])[:, after]
whole_ratio = torch.where(whole_grown > 1e-4, whole_grown_fast / whole_grown.clamp(min=1e-9), torch.ones_like(whole_grown))
check('R3: with the share at 1 the level does not move an interval that follows a measured one, and the others grow as before',
      float((whole_ratio[held] - 1).abs().max()) < 1e-4 and float((whole_grown - grown)[~measured_before[after][None].expand(K, -1)].abs().max()) < 1e-5,
      f'largest move of the growth by the level after a measured interval {float((whole_ratio[held] - 1).abs().max()):.1e}; largest change of the other intervals {float((whole_grown - grown)[~measured_before[after][None].expand(K, -1)].abs().max()):.1e} in')

log_dia = torch.linspace(math.log(0.05), math.log(400.0), 400001, dtype=torch.float64)
with torch.no_grad():
    totals = [float(torch.trapezoid(torch.exp(form.reading_log_density(log_dia, torch.tensor(dia, dtype=torch.float64), torch.tensor(scale, dtype=torch.float64))), log_dia))
              for dia, scale in ((8.0, 0.15), (8.0, 0.6), (2.0, 0.15), (25.0, 1.0))]
check('R4: a reading\'s log density integrates to 1 over the log diameter', max(abs(t - 1) for t in totals) < 2e-3, ', '.join(f'{t:.5f}' for t in totals))

last = batch['last_record'].long()
tree = torch.arange(n)
hidden_batch = {name: value.clone() for name, value in batch.items()}
hidden_batch['has_dia'][tree, last] = 0                                                  # each tree's last reading hidden, as the forecasting test does
one, two = {**hidden_batch, 'log_dia': hidden_batch['log_dia'].clone()}, {**hidden_batch, 'log_dia': hidden_batch['log_dia'].clone()}
one['log_dia'][tree, last], two['log_dia'][tree, last] = 0.0, 3.0
crown = {name: value.clone() for name, value in batch.items()}
final = (batch['valid'].sum(1) - 1).long()
crown['crown_ratio'][tree, final] = 1 - crown['crown_ratio'][tree, final]
crown['crown_class'][tree, final] = (crown['crown_class'][tree, final] % 5) + 1
with torch.no_grad():
    hidden_one, hidden_two, other_crown = model.decode(z, one, None, effects), model.decode(z, two, None, effects), model.decode(z, crown, None, effects)
moved = float((hidden_one.dia - decoded.dia)[:, tree, last].abs().mean())
check('R5: the path does not change with the values at a slot whose diameter is hidden, nor with the crown recorded at a tree\'s last slot, and is the same at a slot whether its own reading is visible or hidden',
      float((hidden_one.dia - hidden_two.dia).abs().max()) == 0 and float((hidden_one.ht - hidden_two.ht).abs().max()) == 0 and float((other_crown.dia - decoded.dia).abs().max()) == 0
      and float((hidden_one.dia - decoded.dia)[:, tree, last].abs().max()) == 0,
      f'largest difference between two hidden values {float((hidden_one.dia - hidden_two.dia).abs().max()):.1e} in; with another crown at the last slot {float((other_crown.dia - decoded.dia).abs().max()):.1e} in; '
      f'the path at the hidden slot against the visible case {moved:.1e} in')
print('D103 CHECKS:', 'the form does what it says' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
