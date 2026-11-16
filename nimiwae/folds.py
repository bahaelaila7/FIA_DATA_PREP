"""The cross-validation's plots: five folds by a hash of the plot key, and inside the other four a tenth held aside to monitor training."""
import zlib

N_FOLDS = 5


def split_plots(plot_keys, fold):
    """-> held, monitor, fit: three disjoint lists of plot keys"""
    of_fold = {k: zlib.crc32((k + '|ncv').encode()) % N_FOLDS for k in plot_keys}
    monitored = {k: zlib.crc32((k + '|ncv-in').encode()) % 10 == 0 for k in plot_keys}
    return ([k for k in plot_keys if of_fold[k] == fold], [k for k in plot_keys if of_fold[k] != fold and monitored[k]],
            [k for k in plot_keys if of_fold[k] != fold and not monitored[k]])
