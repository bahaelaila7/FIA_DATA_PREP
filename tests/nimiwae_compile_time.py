"""D100: what JAX compilation costs, and what the cache and the single step shape save. Every measurement is a fresh process (the cache
only matters between processes); one short epoch of 400 trees in batches of 64 (so the last batch is short), K 8, on DATA's fit plots.
  the trainer of before (commit REF), cold          how many programs the step needed, and their seconds
  the trainer now, cold (an empty cache)            one program (bar B5)
  the trainer now again, on that cache              no compilation of the step (bar B5); are the trained tensors those of the cold run?
  --check: the PyTorch = JAX check of every bundle start, cold and on its cache (minutes)
  --only-check: that check alone (for a large frame, where the trainings above would build every tree's tensors)
  python -I tests/nimiwae_compile_time.py DATA REPO [--check | --only-check] [--ref d85bcc9] [--growth cft] [--rules d90+pool+nohand]"""
import hashlib, importlib.util, json, logging, os, re, subprocess, sys, tempfile, time


def child(data, repo, which, ref, growth, rules):
    """one training in this process -> a JSON line: seconds, the step's programs (built, loaded from the cache, seconds), the tensors' digest"""
    sys.path.insert(0, repo)
    events = []
    class Listen(logging.Handler):
        def emit(self, record): events.append(record.getMessage())
    logging.getLogger('jax').addHandler(Listen()); logging.getLogger('jax').setLevel(logging.DEBUG)
    import pandas as pd
    from nimiwae import records
    from nimiwae.constants import TREE_KEY
    from nimiwae.jax import train as trainer
    if which == 'before':                                      # the trainer of the commit `ref`, as a module of the package
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'train_before.py')
            open(path, 'w').write(subprocess.run(['git', '-C', repo, 'show', f'{ref}:nimiwae/jax/train.py'], check=True, capture_output=True, text=True).stdout)
            spec = importlib.util.spec_from_file_location('nimiwae.jax.train_before', path)
            trainer = importlib.util.module_from_spec(spec); sys.modules[spec.name] = trainer; spec.loader.exec_module(trainer)
    visit = TREE_KEY + ['invyr']
    rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
    rows = rows.merge(pd.read_parquet(f'{data}/site_refs.parquet')[visit + ['a_obs']].rename(columns={'a_obs': 'anc_agedia'}), on=visit, how='left')
    records.set_record_table(rows)
    lines, started = [], time.time()
    model, history = trainer.train(rows, epochs=1, k=8, bs=64, max_trees=400, seed=0, threads=1, age=True, q='flow', d74=True, d76=True,
                                   frame={r: True for r in rules.split('+')}, growth=growth, log=lines.append)
    seconds = time.time() - started
    step = lambda text: 'train_step' in text
    built = [float(re.search(r'in ([0-9.]+) sec', e).group(1)) for e in events if e.startswith('Finished XLA compilation') and step(e)]
    digest = hashlib.sha256(b''.join(model.state_dict()[n].numpy().tobytes() for n in sorted(model.state_dict()))).hexdigest()[:16]
    print('RESULT ' + json.dumps(dict(which=which, train_seconds=round(seconds, 1), epoch_seconds=history[-1]['seconds'], steps=history[-1]['steps'], loss=history[-1]['loss'],
                                      step_programs=len(built), step_program_seconds=round(sum(built), 1),
                                      step_cache_hits=sum('cache hit' in e.lower() and step(e) for e in events if 'ersistent' in e),
                                      step_cache_misses=sum('CACHE MISS' in e and step(e) for e in events),
                                      first_step=next((line for line in lines if isinstance(line, str) and line.startswith('first step')), None), digest=digest)), flush=True)


def spawn(arguments, cache, may_fail=False):
    """a fresh process on the cache folder `cache` -> (seconds, its output). may_fail: a check that says FAIL and exits 1 is its answer, not an error"""
    started = time.time()
    done = subprocess.run([sys.executable, '-I'] + arguments, capture_output=True, text=True, env=dict(os.environ, JAX_COMPILATION_CACHE_DIR=cache))
    assert (done.returncode == 0 or may_fail) and 'Traceback' not in done.stdout + done.stderr, f'{arguments} FAILED (exit {done.returncode}):\n{done.stdout[-3000:]}\n{done.stderr[-3000:]}'
    return time.time() - started, done.stdout


def megabytes(folder):
    return sum(os.path.getsize(os.path.join(root, name)) for root, _, names in os.walk(folder) for name in names) / 1e6


def main():
    arguments = sys.argv[1:]
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, repo, ref, growth, rules = arguments[0], arguments[1], option('--ref', 'd85bcc9'), option('--growth', 'cft'), option('--rules', 'd90+pool+nohand')
    if '--child' in arguments: return child(data, repo, option('--child', None), ref, growth, rules)
    me, bad = os.path.abspath(__file__), 0
    with tempfile.TemporaryDirectory() as folder:
        def train(which, cache):
            out = spawn([me, data, repo, '--child', which, '--ref', ref, '--growth', growth, '--rules', rules], os.path.join(folder, cache))[1]
            return json.loads(next(line for line in out.splitlines() if line.startswith('RESULT '))[7:])
        only_check = '--only-check' in arguments              # a large frame: the trainings above would build every tree's tensors
        before, cold, cached = (None, None, None) if only_check else (train('before', 'before'), train('now', 'now'), train('now', 'now'))
        for label, r in () if only_check else (('the trainer of before, cold', before), ('the trainer now, cold', cold), ('the trainer now, on its cache', cached)):
            print(f'{label:32s} {growth}: training {r["train_seconds"]:6.1f}s ({r["steps"]} steps); the step: {r["step_programs"]} program(s), {r["step_program_seconds"]:.1f}s, '
                  f'{r["step_cache_misses"]} compiled, {r["step_cache_hits"]} from the cache' + (f'; log: "{r["first_step"]}"' if r['first_step'] else ''), flush=True)
        if not only_check:
            b5 = before['step_programs'] == 2 and cold['step_programs'] == 1 and cold['step_cache_misses'] == 1 and cached['step_cache_misses'] == 0 and cached['step_cache_hits'] == 1
            bad += not b5
            print(('PASS' if b5 else 'FAIL') + f' B5: two programs for the step before, one now; none compiled on the cache. Compile + load seconds of the step: {before["step_program_seconds"]:.1f} before, '
                  f'{cold["step_program_seconds"]:.1f} now cold, {cached["step_program_seconds"]:.1f} on the cache')
            print(f'reading: trained tensors of the cold and the cached process {"identical" if cold["digest"] == cached["digest"] else "DIFFER (two processes: D91 am. 6)"}; '
                  f'loss {cold["loss"]!r} and {cached["loss"]!r}; before {before["loss"]!r}')
            print(f'reading: the cache after one arm: {megabytes(os.path.join(folder, "now")):.1f} MB')
        if '--check' in arguments or only_check:
            check = [os.path.join(repo, 'tests', 'nimiwae_equivalence.py'), data, repo]
            (first, out1), (second, out2) = spawn(check, os.path.join(folder, 'check'), may_fail=True), spawn(check, os.path.join(folder, 'check'), may_fail=True)
            print(f'reading: the PyTorch = JAX check of a bundle start: {first:.0f}s cold, {second:.0f}s on its cache ({megabytes(os.path.join(folder, "check")):.0f} MB); '
                  f'last lines: "{out1.strip().splitlines()[-1][:120]}" / "{out2.strip().splitlines()[-1][:120]}"')
            verdicts = [[line for line in out.splitlines() if '"pass":' in line] for out in (out1, out2)]      # one line per configuration
            same, passed = verdicts[0] == verdicts[1], sum('"pass": true' in line for line in verdicts[0])
            bad += not (same and passed == len(verdicts[0]))
            print(('PASS' if same else 'FAIL') + f' the check gives the same numbers cold and on its cache ({len(verdicts[0])} configurations)')
            print(('PASS' if passed == len(verdicts[0]) else 'FAIL') + f' B4: PyTorch = JAX on {passed} of {len(verdicts[0])} configurations'
                  + ''.join('\n  not within the bar: ' + line[:200] for line in verdicts[0] if '"pass": true' not in line))
    print('COMPILE TIME:', 'the step is compiled once and kept' if not bad else f'{bad} FAILED')
    sys.exit(1 if bad else 0)


if __name__ == '__main__': main()
