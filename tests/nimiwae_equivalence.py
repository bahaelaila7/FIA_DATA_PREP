"""PyTorch = JAX for the package's model, on a real batch from DATA:   python -I tests/nimiwae_equivalence.py DATA REPO [--only TEXT]
--only: the configurations whose label holds TEXT (e.g. trm); the bundle's gate runs all of them"""
import sys; sys.path.insert(0, sys.argv[2])
from nimiwae.jax import equivalence
sys.exit(0 if equivalence.main(sys.argv[1], sys.argv[sys.argv.index('--only') + 1] if '--only' in sys.argv else None) else 1)
