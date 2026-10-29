"""Country rendering uses a linear scatter fallback for larger guilds."""
import asyncio
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from tle.cogs import _graph_render3 as render
from tle.cogs._graph_helpers import GraphCogError


@pytest.fixture
def graph(monkeypatch):
    users = []
    monkeypatch.setattr(render.cf_common, 'user_db', SimpleNamespace(
        get_cf_users_for_guild=lambda guild_id: users))
    monkeypatch.setattr(render.cf, 'rating2rank',
                        lambda rating: SimpleNamespace(color_embed=0x008000), raising=False)
    frame = Mock(side_effect=lambda data, **kwargs: data)
    monkeypatch.setattr(render.pd, 'DataFrame', frame, raising=False)
    seaborn = SimpleNamespace(swarmplot=Mock(), stripplot=Mock(),
                              axes_style=lambda **kwargs: nullcontext())
    monkeypatch.setattr(render, 'sns', seaborn)
    plot = MagicMock()
    monkeypatch.setattr(render, 'plt', plot)
    monkeypatch.setattr(render.gc, 'get_current_figure_as_file', Mock(), raising=False)
    monkeypatch.setattr(render.discord_common, 'cf_color_embed',
                        lambda **kwargs: SimpleNamespace(**kwargs))
    ctx = SimpleNamespace(guild=SimpleNamespace(id=1), author=SimpleNamespace(id=2),
                          send=AsyncMock())
    return SimpleNamespace(users=users, ctx=ctx, seaborn=seaborn, plot=plot, frame=frame)


def add_users(graph, count, country='India'):
    graph.users.extend((number, SimpleNamespace(country=country, rating=1500))
                       for number in range(count))


@pytest.mark.parametrize('count', [1, 200])
def test_small_country_sets_keep_swarmplot(graph, count):
    add_users(graph, count)

    asyncio.run(render.country(None, graph.ctx, 'india'))

    graph.seaborn.swarmplot.assert_called_once()
    graph.seaborn.stripplot.assert_not_called()
    assert len(graph.frame.call_args.args[0]) == count


@pytest.mark.parametrize('count', [201, 20_000])
def test_larger_country_sets_use_stripplot_without_losing_members(graph, count):
    add_users(graph, count)

    asyncio.run(render.country(None, graph.ctx, 'india'))

    graph.seaborn.swarmplot.assert_not_called()
    graph.seaborn.stripplot.assert_called_once()
    assert graph.seaborn.stripplot.call_args.kwargs['jitter'] is True
    assert graph.seaborn.stripplot.call_args.kwargs['legend'] is False
    assert len(graph.frame.call_args.args[0]) == count


def test_many_country_columns_use_the_same_stripplot_budget(graph):
    countries = ['India', 'Poland', 'Romania', 'Japan', 'Canada', 'France']
    for country in countries:
        add_users(graph, 40, country)

    asyncio.run(render.country(None, graph.ctx, *countries))

    graph.seaborn.swarmplot.assert_not_called()
    graph.seaborn.stripplot.assert_called_once()
    assert len(graph.frame.call_args.args[0]) == 240


def test_oversized_country_plot_is_rejected_before_dataframe_or_drawing(graph):
    add_users(graph, 20_001)

    with pytest.raises(GraphCogError, match='20,000'):
        asyncio.run(render.country(None, graph.ctx, 'india'))

    graph.frame.assert_not_called()
    graph.plot.clf.assert_not_called()
    graph.seaborn.swarmplot.assert_not_called()
    graph.seaborn.stripplot.assert_not_called()
    graph.ctx.send.assert_not_called()


def test_country_overview_reports_empty_data_without_starting_a_figure(graph):
    with pytest.raises(GraphCogError, match='No members with countries'):
        asyncio.run(render.country(None, graph.ctx))

    graph.plot.clf.assert_not_called()
