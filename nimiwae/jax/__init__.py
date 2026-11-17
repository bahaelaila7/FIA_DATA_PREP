"""The model in JAX (Flax NNX), for training. It mirrors the PyTorch model module for module and name for name (model.py, growth.py), so
weights move between the two by one generic walk (weights.py) and equivalence.py holds the two to each other. Scoring stays in PyTorch.

Compiled programs are kept on disk (D100), so a later process loads them instead of compiling: in JAX_COMPILATION_CACHE_DIR if that is set
(a bundle: out/.jax_cache), else in the user's cache folder. The key covers the program, its shapes, the JAX version and the device.
Every program is kept, the small ones too (JAX's default keeps only those that took a second to compile): the PyTorch = JAX check runs
its gradients operation by operation, about 4,000 small programs, and they are most of its time on a filled cache."""
import os
# JAX would reserve 75 % of the GPU at start, and the PyTorch scoring in the same process then runs out (D91); it now takes memory as it needs it
os.environ.setdefault('XLA_PYTHON_CLIENT_PREALLOCATE', 'false')
import jax
if jax.config.jax_compilation_cache_dir is None:
    jax.config.update('jax_compilation_cache_dir', os.path.join(os.path.expanduser(os.environ.get('XDG_CACHE_HOME') or '~/.cache'), 'nimiwae_jax'))
if 'JAX_PERSISTENT_CACHE_MIN_COMPILE_TIME_SECS' not in os.environ:
    jax.config.update('jax_persistent_cache_min_compile_time_secs', 0.0)
