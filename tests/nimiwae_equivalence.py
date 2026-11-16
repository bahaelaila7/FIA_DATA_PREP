"""PyTorch = JAX for the package's model, on a real batch from DATA:   python -I tests/nimiwae_equivalence.py DATA REPO"""
import sys; sys.path.insert(0, sys.argv[2])
from nimiwae.jax import equivalence
sys.exit(0 if equivalence.main(sys.argv[1]) else 1)
