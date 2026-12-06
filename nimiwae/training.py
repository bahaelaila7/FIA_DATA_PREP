"""What training needs besides the step itself: the practice copies of the predictive term (D93), and resuming a run exactly."""
import os, pickle
import numpy as np, torch
from .benchmarks import size_benchmark
from .constants import TREE_KEY, EVIDENCE
from .model import dia_log_sd
from .tensors import build_tensors

STATE_FORMAT = 'd99'      # the training state's layout (parameter names of the package); a state without it was saved before D99


class Stopped(Exception):
    """training was asked to stop: the state of the last completed epoch is saved, and the same call resumes after it"""


class NotFinite(Exception):
    """D109: the loss was not finite and training stopped. args: (what was found: a dict for nonfinite.json, the PyTorch model with the
    weights of just before the step it names, or None where the repeat did not show it). The saved state is that of the last completed epoch."""


def practice_tensors(rows, vocabulary, log=print):
    """D93 am. 1: the tensors of the practice copies of `rows`: the microplot lineages the size benchmark would use, hidden as for a tree
    first seen at the subplot level, with what the predictive term scores: hidden_dia_mask / hidden_log_dia / hidden_dia_variance (a hidden
    sized record: its log DIA and FIA's measurement variance) and hidden_existence_mask / hidden_existence (1 at a hidden record, 0 where a
    FALSE label was dropped). The build applies the run's calibrated constants, as for every tensor built with its vocabulary."""
    copies = size_benchmark(rows, interval=False)
    originals = rows.merge(copies[TREE_KEY].drop_duplicates(), on=TREE_KEY)
    copy, _, copy_rows = build_tensors(copies, vocabulary)
    original, _, original_rows = build_tensors(originals, vocabulary)
    first = lambda r: r.drop_duplicates('tree_index')[TREE_KEY].to_numpy()
    assert (first(copy_rows) == first(original_rows)).all(), 'the copies and their originals are not in the same order'
    hidden_size = ((original['has_dia'] - copy['has_dia']) > 0).float()
    hidden_record = ((original['recorded'] - copy['recorded']) > 0).float()
    dropped_false = ((original['evidence'] == EVIDENCE['false_soft']) & (copy['evidence'] != EVIDENCE['false_soft'])).float() * copy['valid']
    assert float((hidden_size * (1 - hidden_record)).sum()) == 0 and float((hidden_record * dropped_false).sum()) == 0, \
        'a hidden size without a hidden record, or a slot both hidden-present and hidden-absent'
    copy['hidden_dia_mask'], copy['hidden_log_dia'] = hidden_size, original['log_dia'] * hidden_size
    copy['hidden_dia_variance'] = torch.where(hidden_size > 0, torch.exp(2 * dia_log_sd(original['log_dia'])), torch.ones_like(hidden_size))
    copy['hidden_existence_mask'], copy['hidden_existence'] = (hidden_record + dropped_false).clamp(max=1.0), hidden_record
    log(f'D93 practice copies: {copy["valid"].shape[0]:,} microplot lineages; hidden: {int(hidden_size.sum()):,} sized records, {int(hidden_record.sum()):,} records (exists), '
        f'{int(dropped_false.sum()):,} FALSE labels (does not exist)')
    return copy


# ---- resuming: a resumed run must continue the saved run exactly

def same_setup(a, b, tolerance=1e-6):
    """two setup records agree: exactly, except that floats may differ by the relative tolerance (calibrated constants are recomputed at
    every start and differ in the 11th digit between processes)"""
    if isinstance(a, dict) and isinstance(b, dict): return a.keys() == b.keys() and all(same_setup(a[k], b[k], tolerance) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)): return len(a) == len(b) and all(same_setup(x, y, tolerance) for x, y in zip(a, b))
    if isinstance(a, float) or isinstance(b, float):
        try: return bool(abs(float(a) - float(b)) <= tolerance * max(abs(float(a)), abs(float(b)), 1e-12)) or (a != a and b != b)
        except (TypeError, ValueError): return False
    return a == b


def saved_constants(state_path):
    """the calibrated constants of a saved training state ({} without one): a resumed run uses these, not its own recomputation"""
    if not state_path or not os.path.exists(state_path): return {}
    with open(state_path, 'rb') as f: setup = pickle.load(f)['fingerprint']
    return {name: setup[name] for name in ('coupling', 'miss_eps', 'miss_rho', 'age_tail') if setup.get(name) is not None}


def _nine_digits(x):
    if isinstance(x, dict): return {k: _nine_digits(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)): return type(x)(_nine_digits(v) for v in x)
    if isinstance(x, (float, np.floating)): return float(f'{float(x):.9g}')
    return x


def keep_saved(saved, name, new, log=print):
    """the saved run's constant where the recomputed one agrees with it up to round-off; otherwise the new one (the resume is then refused)"""
    new, old = _nine_digits(new), saved.get(name)
    if old is None or not same_setup(old, new): return new
    if old != new: log(f'resume: {name} recomputed within round-off of the saved run; the saved value is used')
    return old
