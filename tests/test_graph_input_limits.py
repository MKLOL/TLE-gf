"""Submission and numeric budgets must fail before filtering or rendering."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from tle.cogs import _graph_input_limits as limits
from tle.cogs import _graph_perftable as perftable
from tle.cogs import _graph_render as render
from tle.cogs import _graph_render3 as render3
from tle.cogs._graph_helpers import GraphCogError


def test_submission_fetch_requests_one_extra_row_and_keeps_complete_histories():
    rows = [object(), object()]
    status = AsyncMock(return_value=rows)

    result = asyncio.run(limits.fetch_plot_submissions(['tourist'], status=status))

    status.assert_awaited_once_with(handle='tourist', count=50_001)
    assert result == [rows]
    assert result[0] is rows


def test_oversized_user_is_rejected_without_fetching_more_users():
    status = AsyncMock(return_value=[None] * 50_001)

    with pytest.raises(GraphCogError, match='50,000 per user'):
        asyncio.run(limits.fetch_plot_submissions(['a', 'b'], status=status))

    status.assert_awaited_once_with(handle='a', count=50_001)


def test_combined_submission_budget_bounds_next_api_request():
    status = AsyncMock(side_effect=[[None] * 50_000, [None] * 50_000, [None]])

    with pytest.raises(GraphCogError, match='100,000 across all users'):
        asyncio.run(limits.fetch_plot_submissions(['a', 'b', 'c'], status=status))

    assert status.await_args_list == [
        call(handle='a', count=50_001), call(handle='b', count=50_001),
        call(handle='c', count=1),
    ]


def test_empty_user_at_combined_limit_does_not_drop_previous_histories():
    status = AsyncMock(side_effect=[[None] * 50_000, [None] * 50_000, []])

    histories = asyncio.run(limits.fetch_plot_submissions(['a', 'b', 'c'], status=status))

    assert [len(history) for history in histories] == [50_000, 50_000, 0]
    assert status.await_args_list[-1] == call(handle='c', count=1)


@pytest.fixture
def graph(monkeypatch):
    rating = SimpleNamespace(contestId=1, newRating=1500, ratingUpdateTimeSeconds=1000)
    api = SimpleNamespace(status=AsyncMock(return_value=[None] * 50_001),
                          rating=AsyncMock(return_value=[rating]))
    monkeypatch.setattr(limits.cf, 'user', api, raising=False)
    resolver = AsyncMock(return_value=['tourist'])
    monkeypatch.setattr(render.cf_common, 'resolve_handles', resolver)
    filtering = Mock(side_effect=AssertionError('Oversized input reached filtering'))
    monkeypatch.setattr(render.cf_common.SubFilter, 'filter_subs', filtering)
    plot = Mock()
    monkeypatch.setattr(render, 'plt', plot)
    monkeypatch.setattr(render3, 'plt', plot)
    ctx = SimpleNamespace(author=SimpleNamespace(id=1), send=AsyncMock())
    return SimpleNamespace(api=api, resolver=resolver, filtering=filtering,
                           plot=plot, ctx=ctx, cog=SimpleNamespace(converter=None))


@pytest.mark.parametrize('command', [
    render.extreme, render.solved, render.hist, render.curve, render.scatter, render3.speed,
])
def test_graph_commands_reject_large_histories_before_filtering_or_drawing(graph, command):
    with pytest.raises(GraphCogError, match='50,000 per user'):
        asyncio.run(command(graph.cog, graph.ctx))

    graph.api.status.assert_awaited_once_with(handle='tourist', count=50_001)
    graph.filtering.assert_not_called()
    graph.plot.clf.assert_not_called()
    graph.ctx.send.assert_not_called()


def test_cf_virtual_performance_table_uses_the_same_submission_limit(graph):
    with pytest.raises(GraphCogError, match='50,000 per user'):
        asyncio.run(perftable._build_cfvc_rows('tourist'))

    graph.api.status.assert_awaited_once_with(handle='tourist', count=50_001)


@pytest.mark.parametrize(('command', 'argument', 'option'), [
    (render.hist, 'phase_days=garbage', 'phase_days'),
    (render.hist, 'phase_days=0', 'phase_days'),
    (render.hist, 'phase_days=36501', 'phase_days'),
    (render.hist, 'phase_days=' + '9' * 5000, 'phase_days'),
    (render.scatter, 'b=garbage', 'b'),
    (render.scatter, 'b=0', 'b'),
    (render.scatter, 'b=50001', 'b'),
    (render.scatter, 's=garbage', 's'),
    (render.scatter, 's=0', 's'),
    (render.scatter, 's=101', 's'),
    (render3.speed, 's=garbage', 's'),
    (render3.speed, 's=0', 's'),
    (render3.speed, 's=101', 's'),
    (render3.speed, 's=10000000000000000000000000000000000', 's'),
])
def test_bad_numeric_options_are_reported_before_any_cf_request(graph, command, argument, option):
    with pytest.raises(GraphCogError, match=f'{option} must be an integer between'):
        asyncio.run(command(graph.cog, graph.ctx, argument))

    graph.resolver.assert_not_awaited()
    graph.api.status.assert_not_awaited()
    graph.api.rating.assert_not_awaited()
    graph.plot.clf.assert_not_called()


@pytest.mark.parametrize(('value', 'minimum', 'maximum'), [
    ('1', 1, 100), ('100', 1, 100), ('36500', 1, 36_500), ('50000', 1, 50_000),
])
def test_numeric_budget_boundaries_are_valid(value, minimum, maximum):
    assert limits.plot_integer(value, 'option', minimum, maximum) == int(value)
