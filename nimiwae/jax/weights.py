"""Parameters between the PyTorch model and its Flax twin. The two trees have the same names, so one walk pairs them; the layouts differ:

    nn.Linear weight [out, in]                    <-> nnx.Linear kernel [in, out] (transposed)
    nn.Embedding weight                           <-> nnx.Embed embedding
    nn.LayerNorm weight / bias                    <-> nnx.LayerNorm scale / bias
    nn.MultiheadAttention in_proj_weight [3d, d]  <-> the query / key / value kernels [d, heads, d / heads] (rows in that order)
                          in_proj_bias, out_proj  <-> their biases; the out kernel [heads, d / heads, d]
    nn.Sequential of Linear and GELU, layer 2 i   <-> layers.Chain.layers[i] (the flow's nets: l0, l1, l2)

Every PyTorch parameter must have a twin, except log_sd_ht under the Student-t height model, which is never trained."""
import numpy as np, torch, jax.numpy as jnp
from flax import nnx
from .flow import Coupling
from .layers import Chain
from .model import TreeModel


class _EveryOther(list):
    """the Linear layers of a torch Sequential: its layer 2 i is item i"""


def _child(parent, name):
    if isinstance(parent, Chain): return parent.layers[int(name) // 2]
    if isinstance(parent, _EveryOther): return parent[int(name) // 2]
    if isinstance(parent, Coupling) and name == 'net': return _EveryOther([parent.l0, parent.l1, parent.l2])
    return parent[int(name)] if name.isdigit() else getattr(parent, name)


def _twin(model, name):
    """-> ([Flax variables], PyTorch array -> their arrays, their arrays -> PyTorch array) for the PyTorch parameter `name`; None without a twin"""
    node, parts = model, name.split('.')
    while parts and not isinstance(node, (nnx.Linear, nnx.Embed, nnx.LayerNorm, nnx.MultiHeadAttention, nnx.Variable)):
        if not parts[0].isdigit() and not isinstance(node, (Chain, _EveryOther)) and not hasattr(node, parts[0]) and not (isinstance(node, Coupling) and parts[0] == 'net'): return None
        node, parts = _child(node, parts[0]), parts[1:]
    leaf = '.'.join(parts)
    same = lambda variable: ([variable], lambda a: [a], lambda arrays: arrays[0])
    if isinstance(node, nnx.Variable): return same(node)
    if isinstance(node, nnx.Embed): return same(node.embedding)
    if isinstance(node, nnx.LayerNorm): return same(node.scale if leaf == 'weight' else node.bias)
    if isinstance(node, nnx.Linear): return same(node.bias) if leaf == 'bias' else ([node.kernel], lambda w: [w.T], lambda arrays: arrays[0].T)
    projections = [node.query, node.key, node.value]
    d, heads, head = node.query.kernel.value.shape
    if leaf == 'in_proj_weight':        # rows j d : (j + 1) d are projection j's [out, in] matrix; heads are contiguous blocks of rows
        return ([p.kernel for p in projections], lambda w: [w[j * d:(j + 1) * d].T.reshape(d, heads, head) for j in range(3)],
                lambda arrays: np.concatenate([a.reshape(d, heads * head).T for a in arrays], 0))
    if leaf == 'in_proj_bias':
        return ([p.bias for p in projections], lambda b: [b[j * d:(j + 1) * d].reshape(heads, head) for j in range(3)], lambda arrays: np.concatenate([a.reshape(-1) for a in arrays], 0))
    if leaf == 'out_proj.weight': return ([node.out.kernel], lambda w: [w.T.reshape(heads, head, d)], lambda arrays: arrays[0].reshape(heads * head, d).T)
    return same(node.out.bias)


def from_torch(torch_model, rngs=None, known_origin=False):
    """a Flax model with the architecture and the weights of the PyTorch model. known_origin (D109): a form of the JAX step (DReG's fixed
    density at the draw's known origin), which the PyTorch model does not have"""
    assert torch_model.censor == 'known' and torch_model.width == 64 and len(torch_model.encoder.layers) == 2, 'the JAX model covers the known tally rule and the default network (D82)'
    statics = torch_model.encoder_statics.embeddings
    flow_config = None
    if torch_model.q_family == 'flow':
        layers = torch_model.flow.layers
        flow_config = dict(layers=len(layers), hidden=layers[0].net[0].out_features, bins=layers[0].K, bound=layers[0].B)
    subplot = torch_model.subplot_level
    model = TreeModel(tuple(statics[i].num_embeddings - 1 for i in (0, 1, 2, 3, 6)), torch_model.decoder_covariates.in_features, torch_model.age, torch_model.q_family, flow_config,
                      torch_model.height, torch_model.growth_name, subplot, bool(subplot and torch_model.encoder_subplot.plot_level),
                      prior_frame=torch_model.prior_frame, soft_limits=torch_model.soft_limits, disc_normals=torch_model.encoder_statics.disc_normals,
                      fixed_prior=torch_model.fixed_prior, known_origin=known_origin, rngs=rngs or nnx.Rngs(0))
    if flow_config:                           # the coupling masks are structure: they must agree with PyTorch's
        for ours, theirs in zip(model.flow.layers, torch_model.flow.layers):
            assert ours.ib == tuple(int(i) for i in torch.nonzero(theirs.mask).flatten()), 'coupling masks differ'
    for name, parameter in torch_model.named_parameters():
        twin = _twin(model, name)
        if twin is None:
            assert name == 'log_sd_ht' and torch_model.height == 't', f'the PyTorch parameter {name} has no Flax twin'
            continue
        variables, to_flax, _ = twin
        for variable, array in zip(variables, to_flax(parameter.detach().cpu().numpy())):
            assert tuple(array.shape) == tuple(variable.value.shape), f'{name}: {array.shape} vs {variable.value.shape}'
            variable.value = jnp.asarray(array, jnp.float32)
    return model


def torch_layout(model, torch_model):
    """the Flax model's parameters as {PyTorch name: array in PyTorch's layout}"""
    out = {}
    for name, _ in torch_model.named_parameters():
        twin = _twin(model, name)
        if twin is not None: out[name] = np.ascontiguousarray(twin[2]([np.asarray(v.value) for v in twin[0]]))
    return out


def to_torch(model, torch_model, parameters=None):
    """copy the Flax weights (or the parameter state `parameters`, e.g. Schedule-Free's averaged weights) into the PyTorch model; returns it"""
    if parameters is not None: model = nnx.merge(nnx.graphdef(model), parameters, nnx.state(model, nnx.Not(nnx.Param)))
    state = torch_model.state_dict()
    for name, array in torch_layout(model, torch_model).items(): state[name] = torch.from_numpy(np.array(array)).to(state[name].dtype)
    torch_model.load_state_dict(state)
    return torch_model
