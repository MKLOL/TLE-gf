"""Rating/performance requests must bound distinct users before replaying."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tle.cogs import _minigame_stats_plots as plots
from tle.cogs._minigame_queens import QUEENS_GAME
from tle.cogs.minigames import Minigames, MinigameCogError


_HANDLERS = (
    '_cmd_akari_rating', '_cmd_akari_performance',
    '_cmd_queens_rating', '_cmd_queens_performance',
)
_COMMANDS = [
    (f'{game}_{kind}{suffix}',
     f'_cmd_{"akari" if game == "akari" else "queens"}_{kind}')
    for game in ('akari', 'queens', 'tango')
    for kind in ('rating', 'performance')
    for suffix in ('', '_debug')
]


@pytest.fixture
def selection(monkeypatch):
    cog = Minigames(bot=None)
    members = {str(i): SimpleNamespace(id=i) for i in range(1, 8)}
    members['alias'] = SimpleNamespace(id='1')
    resolver = AsyncMock(side_effect=lambda _ctx, token: members[token])
    monkeypatch.setattr(cog, '_resolve_member', resolver)
    handlers = {}
    for name in _HANDLERS:
        handler = AsyncMock()
        monkeypatch.setattr(cog, name, handler)
        handlers[name] = handler
    ctx = SimpleNamespace(author=members['1'])
    return SimpleNamespace(cog=cog, ctx=ctx, resolver=resolver,
                           handlers=handlers, members=members)


@pytest.mark.parametrize('command,handler', _COMMANDS)
def test_repeating_one_user_990_times_runs_one_user_request(
        selection, command, handler):
    callback = getattr(Minigames, command).callback

    asyncio.run(callback(selection.cog, selection.ctx, *(['1'] * 990)))

    selection.resolver.assert_awaited_once_with(selection.ctx, '1')
    selection.handlers[handler].assert_awaited_once()
    assert selection.handlers[handler].await_args.args[-1] == [selection.members['1']]


@pytest.mark.parametrize('command,handler', _COMMANDS)
def test_six_distinct_players_stop_before_replay(selection, command, handler):
    callback = getattr(Minigames, command).callback

    with pytest.raises(MinigameCogError, match='at most 5 players'):
        asyncio.run(callback(
            selection.cog, selection.ctx, '1', '2', '3', '4', '5', '6', '7'))

    assert selection.resolver.await_count == 6
    for replay in selection.handlers.values():
        replay.assert_not_awaited()


@pytest.mark.parametrize('parser', ('extended', 'legacy', 'linkedin'))
def test_member_aliases_are_deduplicated_in_first_seen_order(selection, parser):
    args = ('2', '1', 'alias', '2', '3', '4', '5')
    if parser == 'extended':
        call = selection.cog._parse_akari_rating_filter_args(selection.ctx, args)
    elif parser == 'legacy':
        call = selection.cog._parse_akari_rating_args(selection.ctx, args)
    else:
        call = selection.cog._parse_queens_rating_args(
            selection.ctx, QUEENS_GAME, args)

    members = asyncio.run(call)[0]

    assert [member.id for member in members] == [2, 1, 3, 4, 5]


@pytest.mark.parametrize('parser', ('extended', 'legacy', 'linkedin'))
def test_legacy_and_current_parsers_reject_six_distinct_players(selection, parser):
    args = ('1', '2', '3', '4', '5', '6')
    if parser == 'extended':
        call = selection.cog._parse_akari_rating_filter_args(selection.ctx, args)
    elif parser == 'legacy':
        call = selection.cog._parse_akari_rating_args(selection.ctx, args)
    else:
        call = selection.cog._parse_queens_rating_args(
            selection.ctx, QUEENS_GAME, args)

    with pytest.raises(MinigameCogError, match='at most 5 players'):
        asyncio.run(call)


@pytest.mark.parametrize('required', (False, True))
def test_default_self_and_required_member_behaviour(selection, required):
    call = selection.cog._parse_akari_rating_filter_args(
        selection.ctx, (), member_required=required)
    if required:
        with pytest.raises(MinigameCogError, match='A user is required'):
            asyncio.run(call)
    else:
        assert asyncio.run(call)[0] == [selection.ctx.author]


@pytest.mark.parametrize('plotter', (
    plots.plot_akari_rating, plots.plot_akari_performance,
))
def test_renderer_rejects_too_many_series_before_reading_history(plotter):
    # The malformed records would fail unpacking if the cap ran too late.
    with pytest.raises(MinigameCogError, match='at most 5 players'):
        plotter([object()] * 6)


def test_shared_renderer_rejects_too_many_series_before_plotting(monkeypatch):
    clear = Mock()
    monkeypatch.setattr(plots, 'plt', SimpleNamespace(clf=clear))

    with pytest.raises(MinigameCogError, match='at most 5 players'):
        plots._plot_akari_multi([object()] * 6, [])

    clear.assert_not_called()
