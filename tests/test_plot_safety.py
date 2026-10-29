"""Resource guards must reject work before allocation and release on failures."""
import asyncio

import pytest

from matplotlib import pyplot as plt
from tle.util import plot_safety as safety
from tle.cogs._graph_helpers import _compressed_percentile_curve


def test_histogram_rejects_billion_point_range_without_allocating():
    with pytest.raises(safety.PlotSafetyError, match='too large'):
        safety.histogram_edges(-10**30, 501, 100)


def test_histogram_edges_preserve_normal_bins_and_enforce_boundary():
    assert safety.histogram_edges(-450, 351, 100) == list(range(-450, 351, 100))
    assert len(safety.histogram_edges(0, 10001, 100)) == 101
    with pytest.raises(safety.PlotSafetyError):
        safety.histogram_edges(0, 10101, 100)


@pytest.mark.parametrize('width,height', [
    (float('inf'), 100), (float('nan'), 100), (0, 100),
    (-1, 100), (9000, 10), (4000, 4000),
])
def test_unsafe_canvas_dimensions_are_rejected(width, height):
    with pytest.raises(safety.PlotSafetyError, match='dimensions'):
        safety.check_pixels(width, height)


def test_normal_dashboard_dimensions_are_accepted():
    safety.check_pixels(1600, 1000)


def test_admission_is_shared_and_cancelled_work_releases_its_slot(monkeypatch):
    monkeypatch.setattr(safety, 'MAX_PLOT_REQUESTS', 2)
    monkeypatch.setattr(safety, '_active_requests', 0)

    async def scenario():
        entered = asyncio.Queue()
        release = asyncio.Event()

        @safety.plot_request
        async def render():
            await entered.put(True)
            await release.wait()

        first = asyncio.create_task(render())
        second = asyncio.create_task(render())
        await entered.get()
        await entered.get()
        with pytest.raises(safety.PlotSafetyError, match='busy'):
            await render()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        release.set()
        await render()
        await second
        assert safety._active_requests == 0

    asyncio.run(scenario())


@pytest.mark.parametrize('async_renderer', [False, True])
def test_renderer_errors_close_only_new_figures(monkeypatch, async_renderer):
    figures = {1}
    closed = []
    monkeypatch.setattr(plt, 'get_fignums', lambda: list(figures))

    def close(number):
        closed.append(number)
        figures.remove(number)

    monkeypatch.setattr(plt, 'close', close)

    def fail():
        figures.add(2)
        raise ValueError('draw failed')

    with pytest.raises(ValueError, match='draw failed'):
        if async_renderer:
            @safety.plot_request
            async def render():
                fail()
            asyncio.run(render())
        else:
            safety.close_figures(fail)()
    assert closed == [2]
    assert figures == {1}


def test_percentile_compression_keeps_endpoints_of_every_equal_rating_run():
    ratings = [1000] * 10_000 + [1500] * 10_000 + [2000] * 10_000
    xs, ys = _compressed_percentile_curve(ratings)
    indices = [0, 9999, 10000, 19999, 20000, 29999]
    assert xs == [ratings[i] for i in indices]
    assert ys == [100 * i / len(ratings) for i in indices]
    assert _compressed_percentile_curve([1500]) == ([1500], [0.0])
    assert _compressed_percentile_curve([]) == ([], [])
