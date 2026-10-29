"""Shared admission and allocation limits for plotting commands.

These checks bound known workloads; they do not preempt arbitrary rendering.
Hard wall-clock/memory isolation requires an independently killable process.
"""
import functools
import math

from discord.ext import commands


MAX_HISTOGRAM_BINS = 100
MAX_PLOT_PIXELS = 12_000_000
MAX_PLOT_SIDE = 8192
MAX_PLOT_ARTISTS = 5000
MAX_PLOT_POINTS = 1_000_000
MAX_PLOT_REQUESTS = 2
_active_requests = 0


class PlotSafetyError(commands.BadArgument):
    """A plot exceeds its supported resource budget."""


def histogram_edges(start, stop, step, *, max_bins=MAX_HISTOGRAM_BINS):
    """Build range-style edges only after checking the allocation size."""
    if step <= 0 or stop <= start:
        raise PlotSafetyError('Invalid histogram range.')
    count = (stop - start + step - 1) // step
    if count < 2 or count - 1 > max_bins:
        raise PlotSafetyError('Problem delta range is too large to plot safely.')
    return list(range(start, stop, step))


def check_pixels(width, height):
    """Reject unsafe raster dimensions before a canvas is allocated."""
    if (not math.isfinite(width) or not math.isfinite(height)
            or width <= 0 or height <= 0
            or width > MAX_PLOT_SIDE or height > MAX_PLOT_SIDE
            or width * height > MAX_PLOT_PIXELS):
        raise PlotSafetyError('Plot image dimensions are too large to render safely.')


def plot_request(func):
    """Bound concurrent preparation/fetching, without an unbounded wait queue.

    Claiming/releasing contains no await, so commands on the bot's one event
    loop cannot interleave those operations. Cancellation also releases a slot.
    """
    @functools.wraps(func)
    async def guarded(*args, **kwargs):
        global _active_requests
        if _active_requests >= MAX_PLOT_REQUESTS:
            raise PlotSafetyError('Plots are busy. Please try again shortly.')
        from matplotlib import pyplot as plt
        before = set(plt.get_fignums())
        _active_requests += 1
        try:
            return await func(*args, **kwargs)
        finally:
            _active_requests -= 1
            for number in set(plt.get_fignums()) - before:
                plt.close(number)
    return guarded


def close_figures(func):
    """Close figures created by a synchronous renderer, even on exceptions."""
    @functools.wraps(func)
    def guarded(*args, **kwargs):
        import matplotlib
        from matplotlib import pyplot as plt
        before = set(plt.get_fignums())
        try:
            # tight_layout may measure labels before the shared exporter.
            # This context is synchronous, so it cannot span another task's
            # awaits or restore another coroutine's Matplotlib settings.
            with matplotlib.rc_context({'text.parse_math': False}):
                return func(*args, **kwargs)
        finally:
            for number in set(plt.get_fignums()) - before:
                plt.close(number)
    return guarded


def validate_figure(fig):
    """Preflight artist/point counts and disable math parsing of labels.

    This runs before drawing/export. Callers must also limit input before
    constructing artists (in particular, histogram bars and swarm points).
    """
    from matplotlib.text import Text
    check_pixels(fig.get_figwidth() * fig.dpi, fig.get_figheight() * fig.dpi)
    artists = fig.findobj()
    if len(artists) > MAX_PLOT_ARTISTS:
        raise PlotSafetyError('Plot contains too many elements to render safely.')
    for artist in artists:
        if isinstance(artist, Text):
            # Names and labels are data, including literal dollar signs.
            artist.set_parse_math(False)
    points = 0
    for ax in fig.axes:
        points += sum(len(line.get_xdata()) for line in ax.lines)
        for collection in ax.collections:
            points += len(collection.get_offsets())
            points += sum(len(path.vertices) for path in collection.get_paths())
        if points > MAX_PLOT_POINTS:
            raise PlotSafetyError('Plot contains too many points to render safely.')
