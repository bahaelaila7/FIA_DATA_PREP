"""D103 am. 2: a trained run of the form tra, copied with the free departure before the first reading switched off (its gain at 0 in
every checkpoint), to be scored as a run of its own. A reading, not a candidate: the copy was not trained as it is scored.

  python -I nimiwae103_variant.py OUT/d103_tra OUT/d103_tra0 [--fold 0]

Copies the fold's checkpoints (model_e*.pt, the gain set to 0) and the small files a scoring reads (q.json, coupling.json, miss.json,
curve.json, run.log, done.json). Nothing a training resumes from is copied. Checkpoints already in the copy are kept, so the scores
made from them stay valid."""
import os, shutil, sys
import torch

GAIN = 'growth.free'
SMALL = ('q.json', 'coupling.json', 'miss.json', 'curve.json', 'run.log', 'done.json')


def switch_off(source, target):
    """-> the checkpoints written, the checkpoints kept"""
    os.makedirs(target, exist_ok=True)
    names = sorted(name for name in os.listdir(source) if name.startswith('model_e') and name.endswith('.pt'))
    assert names, f'{source} holds no checkpoint (model_e*.pt)'
    written, kept = [], []
    for name in names:
        if os.path.exists(f'{target}/{name}'): kept.append(name); continue
        checkpoint = torch.load(f'{source}/{name}', weights_only=False, map_location='cpu')
        assert GAIN in checkpoint['state'], f'{source}/{name} has no free departure ({GAIN}): only a run of the form tra has one'
        checkpoint['state'][GAIN] = torch.zeros_like(checkpoint['state'][GAIN])
        torch.save(checkpoint, f'{target}/{name}.tmp'); os.replace(f'{target}/{name}.tmp', f'{target}/{name}')
        written.append(name)
    for name in SMALL:
        if os.path.exists(f'{source}/{name}') and not os.path.exists(f'{target}/{name}'): shutil.copy(f'{source}/{name}', f'{target}/{name}')
    return written, kept


def main():
    arguments = sys.argv[1:]
    fold = arguments[arguments.index('--fold') + 1] if '--fold' in arguments else '0'
    source, target = (f'{folder}/f{fold}_age1' for folder in arguments[:2])
    assert os.path.abspath(source) != os.path.abspath(target), 'the copy needs a folder of its own'
    written, kept = switch_off(source, target)
    print(f'{target}: the free departure switched off in {len(written)} checkpoint(s) of {source}' + (f' ({len(kept)} already there, kept)' if kept else ''))


if __name__ == '__main__': main()
