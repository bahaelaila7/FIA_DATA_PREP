"""D103: the forms trm, tra (am. 1), trb (am. 2: tra without the free departure) and trh (am. 3: the measured history as inputs) do what they say. PyTorch (the JAX model is held to it by the equivalence check), trees of 40 fit
plots of DATA, perturbed weights.
  R1  an interval starts at the last visible reading: the path after one does not depend on z, is that reading plus a growth that is
      not negative, and the reading's scale is noise and departure x that growth
  R2  the level multiplies the rate: by exp(spread) where no measured interval comes before, by less where one does
  R3  the share acts only after a measured interval: with the share at 1 the level no longer moves those intervals, and moves the others as before
  R4  a reading's log density is a density of the log diameter
  R5  a hidden reading tells nothing: the path does not change with the values at a slot whose diameter is not visible, nor with the
      crown recorded at a tree's last slot
  R7  (trh) the measured history is what the visible records before a slot say and nothing of the slot; a tree's earlier reading
      moves the growth after a later one (through the history), where there is no share
  R6  (tra, trb, trh) before a tree's first visible reading the path stays at or below that reading and is smaller for a faster tree; with the
      free departure off it is the same for another z, and it is the forward step inverted: made visible, the diameter one slot before
      the first reading grows into that reading
  python -I tests/nimiwae_d103.py DATA REPO [trm | tra | trb | trh]        (trh when not said)"""
import math, sys; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import records
from nimiwae.constants import TREE_KEY, LATENT_DIM, MAX_SLOTS
from nimiwae.growth import years
from nimiwae.jax.equivalence import perturbed
from nimiwae.model import make_model
from nimiwae.tensors import build_tensors
data, visit, bad, name = sys.argv[1], TREE_KEY + ['invyr'], 0, sys.argv[3] if len(sys.argv) > 3 else 'trh'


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
model = perturbed(make_model(vocabulary, age=True, q='flow', height='t', growth=name)).eval()
form = model.growth
visible, duration, reading = batch['has_dia'] * batch['valid'] > 0, years(batch), torch.exp(batch['log_dia'])
after = torch.zeros_like(visible); after[:, 1:] = visible[:, :-1]                        # the slots whose slot before has a visible diameter
start = torch.zeros_like(reading); start[:, 1:] = reading[:, :-1]
measured_before = torch.zeros_like(visible)                                               # the slots that follow a measured interval
measured_before[:, 2:] = visible[:, :-2] & visible[:, 1:-1] & (duration[:, 1:-1] > 0.5)
tree, slots = torch.arange(n), torch.arange(MAX_SLOTS)[None]
has_reading, first = visible.any(1), torch.argmax(visible.float(), 1)
at_first = torch.zeros_like(visible); at_first[tree[has_reading], first[has_reading]] = True
before_first = (slots < first[:, None]) & has_reading[:, None] & (batch['valid'] > 0)
print(f'form {name}: {n} trees of 40 plots; {int(after.sum()):,} slots after a visible reading, {int((after & measured_before).sum()):,} of them after a measured interval; '
      f'{int(before_first.sum()):,} slots before a first reading')
z, other_z, effects = torch.randn(K, n, LATENT_DIM), torch.randn(K, n, LATENT_DIM), 0.5 * torch.randn(K, n, 2)
faster = effects + torch.tensor([1.0, 0.0])
with torch.no_grad():
    decoded, other, fast = model.decode(z, batch, None, effects), model.decode(other_z, batch, None, effects), model.decode(z, batch, None, faster)
    population = form.population(model.prior_statics(batch), batch)
grown, grown_fast = (decoded.dia - start[None])[:, after], (fast.dia - start[None])[:, after]
elsewhere = at_first if form.anchored else (batch['valid'] > 0) & ~after          # where z still moves the path
noise_alone = at_first if form.anchored else slots.expand(n, -1) == 0                # where the scale is the noise alone: the first reading (tra), the first slot (trm)
at_noise = torch.sqrt(population['noise'][:, None] ** 2 + (((0.02 * reading) ** 2 + 0.06 ** 2) if form.anchored else 0.0)).expand(n, MAX_SLOTS)      # tra: with FIA's tolerance (2 % and 0.06 in)
scale = torch.sqrt(population['noise'][None, :, None] ** 2 + (population['departure'][None, :, None] * (decoded.dia - start[None])) ** 2)
check('R1: after a visible reading the path is the same for another z, is that reading plus a growth that is not negative, and the scale is noise and departure x that growth (at the first slot the noise alone; tra: at the first reading the noise and FIA\'s tolerance)',
      float((decoded.dia - other.dia)[:, after].abs().max()) == 0 and float(grown.min()) >= 0 and float((decoded.dia - other.dia)[:, elsewhere].abs().mean()) > 1e-3
      and float((decoded.dia_scale - scale)[:, after].abs().max()) < 1e-5 and float((decoded.dia_scale - at_noise[None])[:, noise_alone].abs().max()) < 1e-6,
      f'largest difference between two z after a reading {float((decoded.dia - other.dia)[:, after].abs().max()):.1e} in (elsewhere, mean {float((decoded.dia - other.dia)[:, elsewhere].abs().mean()):.2f} in); '
      f'growth {float(grown.min()):.3f} to {float(grown.max()):.2f} in; scale against its formula {float((decoded.dia_scale - scale)[:, after].abs().max()):.1e}')

growing = (grown > 1e-4)
ratio = torch.where(growing, grown_fast / grown.clamp(min=1e-9), torch.ones_like(grown))
spread = population['spread'][None, :, None].expand(K, -1, MAX_SLOTS)[:, after]
free, held = ~measured_before[after][None].expand(K, -1) & growing, measured_before[after][None].expand(K, -1) & growing
check('R2: a level one unit higher multiplies the growth by exp(spread) where no measured interval comes before, by less (and more than 1) where one does',
      float((ratio[free] / torch.exp(spread[free]) - 1).abs().max()) < 1e-4 and (float((ratio[held] / torch.exp(spread[held]) - 1).abs().max()) < 1e-4 if form.history     # trh: no share, the level in full everywhere
                                                                                else bool((ratio[held] < torch.exp(spread[held]) * (1 - 1e-4)).all()) and bool((ratio[held] > 1).all())),
      f'{int(free.sum()):,} intervals without: largest relative error {float((ratio[free] / torch.exp(spread[free]) - 1).abs().max()):.1e}; {int(held.sum()):,} with: the factor is '
      f'{float((torch.log(ratio[held]) / spread[held]).min()):.2f} to {float((torch.log(ratio[held]) / spread[held]).max()):.2f} of the spread')

if not form.history:
    with torch.no_grad():
        kept = form.share[-1].bias.clone(), form.share[-1].weight.clone()
        form.share[-1].bias.fill_(30.0); form.share[-1].weight.zero_()                  # the share at 1
        whole, whole_fast = model.decode(z, batch, None, effects), model.decode(z, batch, None, faster)
        form.share[-1].bias.copy_(kept[0]); form.share[-1].weight.copy_(kept[1])
    whole_grown, whole_grown_fast = (whole.dia - start[None])[:, after], (whole_fast.dia - start[None])[:, after]
    whole_ratio = torch.where(whole_grown > 1e-4, whole_grown_fast / whole_grown.clamp(min=1e-9), torch.ones_like(whole_grown))
    check('R3: with the share at 1 the level does not move an interval that follows a measured one, and the others grow as before',
          float((whole_ratio[held] - 1).abs().max()) < 1e-4 and float((whole_grown - grown)[~measured_before[after][None].expand(K, -1)].abs().max()) < 1e-5,
          f'largest move of the growth by the level after a measured interval {float((whole_ratio[held] - 1).abs().max()):.1e}; largest change of the other intervals {float((whole_grown - grown)[~measured_before[after][None].expand(K, -1)].abs().max()):.1e} in')
else:
    history = form.measured_history(batch)
    # by hand, for every tree: the two most recent measured intervals before each slot
    worst, checked = 0.0, 0
    for i in range(0, n, max(n // 200, 1)):
        measured = []
        for t in range(MAX_SLOTS):
            expect = ([*measured[-1][:3]] if measured else [0.0, 0.0, 0.0]) + ([*measured[-2][:3]] if len(measured) > 1 else [0.0, 0.0, 0.0]) + [measured[-1][3] if measured else 0.0, len(measured) / 3]
            worst, checked = max(worst, float((history[i, t, :8] - torch.tensor(expect)).abs().max())), checked + 1
            if t >= 1 and visible[i, t - 1] and visible[i, t] and duration[i, t] > 0.5:
                span = float(duration[i, t])
                inches = (float(reading[i, t]) - float(reading[i, t - 1])) / span
                measured.append((math.log(max(inches, 0.02)) - math.log(0.15), 10 * (float(batch['log_dia'][i, t]) - float(batch['log_dia'][i, t - 1])) / span, 1.0, span / 10))
    # an earlier reading moves the growth after a later one: lower every tree's first reading by 10 %
    earlier = {name: value.clone() for name, value in batch.items()}
    earlier['log_dia'][tree[has_reading], first[has_reading]] += math.log(0.9)
    with torch.no_grad(): moved_by_history = model.decode(z, earlier, None, effects)
    second = torch.zeros_like(visible); second[:, 2:] = (slots[:, 2:] == first[:, None] + 2) & visible[:, 1:-1] & visible[:, :-2] & (duration[:, 1:-1] > 0.5) & has_reading[:, None]
    # at such a slot the interval starts at the second reading (unchanged) and its history holds the first interval, which the lower first reading made larger
    change = (moved_by_history.dia - decoded.dia)[:, second]
    check('R7: the measured history is what the visible records before a slot say (nothing of the slot); a lower first reading moves the growth after the second one',
          worst < 1e-4 and float(change.abs().mean()) > 1e-4 and int(second.sum()) > 50,
          f'{checked:,} slots against a computation by hand: largest difference {worst:.1e}; {int(second.sum()):,} slots two after a first reading: the path moves by {float(change.abs().mean()):.4f} in on average')
log_dia = torch.linspace(math.log(0.05), math.log(400.0), 400001, dtype=torch.float64)
with torch.no_grad():
    totals = [float(torch.trapezoid(torch.exp(form.reading_log_density(log_dia, torch.tensor(dia, dtype=torch.float64), torch.tensor(scale, dtype=torch.float64))), log_dia))
              for dia, scale in ((8.0, 0.15), (8.0, 0.6), (2.0, 0.15), (25.0, 1.0))]
check('R4: a reading\'s log density integrates to 1 over the log diameter', max(abs(t - 1) for t in totals) < 2e-3, ', '.join(f'{t:.5f}' for t in totals))

if form.anchored:
    first_reading = reading[tree, first]
    with torch.no_grad():
        if form.free_departure: kept_free = form.free.clone(); form.free.zero_()        # the free departure off: the path before the first reading answers to the level alone
        if form.history: kept_step = form.back_step[-1].weight.clone(), form.back_step[-1].bias.clone(); form.back_step[-1].weight.zero_(); form.back_step[-1].bias.zero_()      # trh: the correction off
        plain, plain_other, plain_fast = model.decode(z, batch, None, effects), model.decode(other_z, batch, None, effects), model.decode(z, batch, None, faster)
        # the diameter one slot before the first reading, made a visible reading: the forward step from it must give the first reading
        one, has_slot_before = plain.dia[:1], has_reading & (first >= 1)
        shown = {name: value.clone() for name, value in batch.items()}
        slot_before = (first - 1).clamp(min=0)
        value_before = one[0, tree, slot_before]
        inside = has_slot_before & (value_before > 0.011) & (duration[tree, first] > 0)      # not at the floor
        shown['has_dia'][tree[inside], slot_before[inside]] = 1
        shown['log_dia'][tree[inside], slot_before[inside]] = torch.log(value_before[inside])
        forward = model.decode(z[:1], shown, None, effects[:1])
        if form.free_departure: form.free.copy_(kept_free)
        if form.history: form.back_step[-1].weight.copy_(kept_step[0]); form.back_step[-1].bias.copy_(kept_step[1])
    gap = (forward.dia[0, tree, first] - first_reading)[inside].abs()
    check('R6: before the first visible reading the path is at or below that reading and smaller for a faster tree; with the free departure or the correction off (trb: it has neither) it is the same for another z and is the forward step inverted',
          float((plain.dia - plain_other.dia)[:, before_first].abs().max()) == 0 and float((decoded.dia - first_reading[None, :, None])[:, before_first].max()) <= 0
          and float((plain_fast.dia - plain.dia)[:, before_first].max()) <= 1e-6 and float((plain_fast.dia - plain.dia)[:, before_first].mean()) < -1e-3      # 1e-6: rounding (trh computes the step through a sigmoid)
          and float(gap.max()) < 0.02 and float(gap.mean()) < 2e-3 and (float((decoded.dia - plain.dia)[:, before_first].abs().mean()) > 1e-4) == (form.free_departure or form.history),
          f'largest difference between two z {float((plain.dia - plain_other.dia)[:, before_first].abs().max()):.1e} in; the path against the first reading {float((decoded.dia - first_reading[None, :, None])[:, before_first].min()):.2f} to '
          f'{float((decoded.dia - first_reading[None, :, None])[:, before_first].max()):.3f} in; a level one unit higher moves it by {float((plain_fast.dia - plain.dia)[:, before_first].mean()):.3f} in on average (largest {float((plain_fast.dia - plain.dia)[:, before_first].max()):.1e}); the forward step from the '
          f'slot before gives the first reading within {float(gap.mean()):.1e} in on average (largest {float(gap.max()):.1e}, {int(inside.sum()):,} trees); the free departure moves the path by {float((decoded.dia - plain.dia)[:, before_first].abs().mean()):.3f} in')
last = batch['last_record'].long()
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
several = visible.sum(1) >= 2                                                            # a tree with one reading has no other to start from
moved = float((hidden_one.dia - decoded.dia)[:, tree[several], last[several]].abs().max())
check('R5: the path does not change with the values at a slot whose diameter is hidden, nor with the crown recorded at a tree\'s last slot, and is the same at a slot whether its own reading is visible or hidden',
      float((hidden_one.dia - hidden_two.dia).abs().max()) == 0 and float((hidden_one.ht - hidden_two.ht).abs().max()) == 0 and float((other_crown.dia - decoded.dia).abs().max()) == 0
      and moved == 0,
      f'largest difference between two hidden values {float((hidden_one.dia - hidden_two.dia).abs().max()):.1e} in; with another crown at the last slot {float((other_crown.dia - decoded.dia).abs().max()):.1e} in; '
      f'the path at the hidden slot against the visible case {moved:.1e} in')
print(f'D103 CHECKS ({name}):', 'the form does what it says' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
