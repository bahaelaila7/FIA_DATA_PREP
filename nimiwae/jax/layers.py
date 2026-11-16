"""The building blocks of the Flax model, each the twin of a PyTorch module."""
import jax, jax.numpy as jnp
from flax import nnx

gelu = lambda x: jax.nn.gelu(x, approximate=False)       # torch.nn.GELU's default (the exact erf form)


def linear(inputs, outputs, rngs):
    return nnx.Linear(inputs, outputs, rngs=rngs)


class Chain(nnx.Module):
    """torch.nn.Sequential of Linear layers with GELU between them (and after the last with `closing`): torch's layer 2 i is layers[i]"""

    def __init__(self, sizes, closing=False, *, rngs):
        self.layers = nnx.List([linear(a, b, rngs) for a, b in zip(sizes[:-1], sizes[1:])])
        self.closing = closing

    def __call__(self, x):
        for i, layer in enumerate(self.layers):
            x = layer(x)
            if self.closing or i < len(self.layers) - 1: x = gelu(x)
        return x


class EncoderLayer(nnx.Module):
    """torch.nn.TransformerEncoderLayer(width, 4 heads, feed-forward 2 width, no dropout, norm first, relu)"""

    def __init__(self, width, heads, *, rngs):
        self.norm1, self.norm2 = nnx.LayerNorm(width, epsilon=1e-5, rngs=rngs), nnx.LayerNorm(width, epsilon=1e-5, rngs=rngs)
        self.self_attn = nnx.MultiHeadAttention(heads, width, width, width, decode=False, rngs=rngs)
        self.linear1, self.linear2 = linear(width, 2 * width, rngs), linear(2 * width, width, rngs)

    def __call__(self, x, keep):
        """x [N, L, width]; keep [N, L]: True at real positions"""
        x = x + self.self_attn(self.norm1(x), mask=keep[:, None, None, :], deterministic=True)
        return x + self.linear2(jax.nn.relu(self.linear1(self.norm2(x))))


class Transformer(nnx.Module):
    def __init__(self, width, layers=2, heads=4, *, rngs):
        self.layers = nnx.List([EncoderLayer(width, heads, rngs=rngs) for _ in range(layers)])

    def __call__(self, x, keep):
        for layer in self.layers: x = layer(x, keep)
        return x
