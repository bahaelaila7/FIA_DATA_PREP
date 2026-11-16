"""The model in JAX (Flax NNX), for training. It mirrors the PyTorch model module for module and name for name (model.py, growth.py), so
weights move between the two by one generic walk (weights.py) and equivalence.py holds the two to each other. Scoring stays in PyTorch."""
