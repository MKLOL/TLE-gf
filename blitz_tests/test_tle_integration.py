"""Use TLE's real member database, command registrar and persistent Discord views offline."""
from contextlib import closing
from types import SimpleNamespace

import discord
import pytest
from discord.ext import commands

from tle import constants
from tle.blitz import display, duels, engine, judge, rules
from tle.blitz.competitions import Competitions
from tle.blitz.model import BlitzError, new_match
from tle.blitz.service import Service
from tle.blitz.store import BlitzStore
from tle.util import codeforces_common
from tle.util.db.user_db_conn import UserDbConn

from .test_blitz import pool, submit


@pytest.fixture
def server(tmp_path, monkeypatch):
    with closing(UserDbConn(str(tmp_path / 'user.db'))) as db:
        db.set_handle(3, 1, 'Alice')
        db.set_handle(4, 1, 'Bob')
        db.set_handle(3, 2, 'Carol')
        db.set_duel_channel(1, 22)
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        monkeypatch.setattr(constants, 'DB_DIR', str(tmp_path))
        yield db


def test_server_bindings_and_regular_duel_exclusion(tmp_path, server):
    with closing(BlitzStore(tmp_path / 'blitz.db')) as store:
        games = Competitions(Service(store, None))
        assert duels.check_players(games, 1, [3, 4]) == ['Alice', 'Bob']
        assert games.accounts.public_owner(1, 'ALICE') == 3
        assert games.accounts.public_owner(2, 'Alice') is None
        duels.check_channel(1, 22)
        with pytest.raises(BlitzError, match=';duel set_channel'):
            duels.check_channel(2, 33)
        server.set_duel_channel(2, 33)
        duels.check_channel(2, 33)
        with pytest.raises(BlitzError, match='<#22>'):
            duels.check_channel(1, 33)
        with pytest.raises(BlitzError, match='server handle'):
            duels.check_players(games, 2, [4])
        prob = SimpleNamespace(name='Regular duel', contestId=1, index='A')
        server.create_duel(3, 4, 10, prob, 0, 1)
        with pytest.raises(BlitzError, match='regular duel'):
            duels.check_players(games, 1, [3, 4])
        assert duels.check_players(games, 2, [3]) == ['Carol']


def test_recover_rating_once_without_writing_to_user_db(tmp_path, server):
    changes = server.conn.total_changes
    path = tmp_path / 'blitz.db'
    with closing(BlitzStore(path)) as store:
        games = Competitions(Service(store, None))
        doc = games.invite(1, 22, 3, opponent=4, standard_blitz=True, lineup='D3',
                           **rules.options(rules.DIVISION_RATINGS['D3']))
        doc = games.accept(1, doc['id'], 4)
        game = games.make_game(doc, doc['fixture'], 123)
        engine.prepare(game, pool(), [], 1000)
        assert not game.tiles and game.context['duel_countdown'] == 'ready'
        judge.start(game, 1015)
        for i in range(7):
            if i:
                engine.apply_submissions(game, [], game.next_at)
            stamp = game.tiles[-1].available_at + 10
            engine.apply_submissions(game, [submit(game, 'Alice', stamp, i + 1)], stamp + 3)
        assert game.winner == 'blue'
        store.save(game, feed=display.score_feed(game))
        for db_file in tmp_path.glob('blitz.db*'):
            assert db_file.stat().st_mode & 0o077 == 0
    # Crash after the final AC, before settlement. The next run must settle exactly once.
    with closing(BlitzStore(path)) as store:
        games = Competitions(Service(store, None))
        saved, = store.unsettled_games()
        games.settle(saved)
        games.settle(store.get(saved.id))
        assert not store.unsettled_games()
        assert store.rating(1, 3) == dict(rating=1530, games=1, wins=1, draws=0, losses=0)
        assert store.rating(1, 4)['rating'] == 1470
        assert store.rating(2, 3)['games'] == 0
        assert duels.records(store, 1, 3)['G'] == [1, 1, 10, 1]
        assert not duels.records(store, 2, 3)
        assert server.conn.total_changes == changes


@pytest.mark.asyncio
async def test_reload_preserves_invite_and_adds_only_blitz(server):
    bot = commands.Bot(command_prefix=';', intents=discord.Intents.none())
    async with bot:
        before = set(bot.all_commands)
        await bot.load_extension('tle.cogs.blitz')
        assert set(bot.all_commands) - before == {'blitz'}
        assert [cmd.name for cmd in bot.tree.get_commands()] == ['blitz']
        cog = bot.get_cog('Blitz')
        doc = cog.competitions.invite(1, 22, 3, opponent=4, standard_blitz=True,
                                     lineup='D1', **rules.options())
        doc['message_id'] = 234
        cog.store.save_competition(doc)
        await bot.reload_extension('tle.cogs.blitz')
        assert cog.judge_loop.get_task().done()
        assert any(view.is_persistent() for view in bot.persistent_views)
        saved = bot.get_cog('Blitz').competitions.get(1, doc['id'])
        assert saved['message_id'] == 234 and saved['state'] == 'invited'
        await bot.unload_extension('tle.cogs.blitz')
        assert set(bot.all_commands) == before
        assert not bot.tree.get_commands()
        assert not bot.persistent_views


@pytest.mark.asyncio
async def test_share_fresh_tle_problem_cache_and_filter_nonstandard_rounds(monkeypatch):
    import time

    from tle.blitz.codeforces import CodeforcesClient
    from tle.util import cache_system2
    from tle.util._cf_api_types import Contest, Problem

    cache = cache_system2.CacheSystem(None)
    monkeypatch.setattr(codeforces_common, 'cache2', cache)
    cache.contest_cache.contests = [
        Contest(1, 'Codeforces Round 1', 10, 7200, 'CF', 'FINISHED', None),
        Contest(2, 'April Fools', 20, 7200, 'CF', 'FINISHED', None),
        Contest(3, 'Codeforces Round 3', 1767225600, 7200, 'CF', 'FINISHED', None)]
    cache.problem_cache.problems = [
        Problem(1, None, 'A', 'Normal', 'PROGRAMMING', None, 900, []),
        Problem(1, None, 'B', 'Special', 'PROGRAMMING', None, 1200, ['*special']),
        Problem(2, None, 'A', 'Gag', 'PROGRAMMING', None, 1100, []),
        Problem(3, None, 'A', 'Too recent', 'PROGRAMMING', None, 900, [])]
    cache.problem_cache.problems_last_cache = time.time()
    client = CodeforcesClient()
    try:
        problems = await client.problems()
        assert [(p.key, p.name) for p in problems] == [('1/A', 'Normal')]
        assert client.session is None
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_blitz_api_and_reroll_refill_stop_at_end_of_2025(monkeypatch):
    from unittest.mock import AsyncMock

    from tle.blitz import reroll
    from tle.blitz.codeforces import CodeforcesClient

    monkeypatch.setattr(codeforces_common, 'cache2', None)
    client = CodeforcesClient()
    times = {2400: 1767225599, 2000: 1767225600, 1: None, 2: 'unknown', 3: 0}
    contests = [dict(id=i, name='Round', phase='FINISHED', startTimeSeconds=t) for i, t in times.items()]
    problems = [dict(contestId=i, index='A', name=str(i), type='PROGRAMMING', rating=2200) for i in times]
    client.query = AsyncMock(side_effect=[{'problems': problems}, contests])
    assert [p.key for p in await client.problems()] == ['2400/A']
    client.history = AsyncMock(return_value=[])
    match = new_match(1, 2, 3, **rules.options([2200]))
    engine.prepare(match, pool(), [], 1000)
    match.reserve.clear()
    await reroll.refill(client, match)
    assert [p.key for p in match.reserve] == ['2400/A']


def test_match_recovery_cannot_reuse_another_guilds_board(tmp_path, server):
    with closing(BlitzStore(tmp_path / 'blitz.db')) as store:
        games = Competitions(Service(store, None))
        first = games.practice(1, 22, 3, 'D1', rules.options())
        game = games.make_game(first, first['fixture'], 123)
        server.set_duel_channel(2, 33)
        other = games.practice(2, 33, 3, 'D1', rules.options())
        other['fixture']['game_id'] = game.id
        with pytest.raises(BlitzError, match='does not belong'):
            games.make_game(other, other['fixture'], 456)
        assert games.make_game(first, first['fixture'], 123).id == game.id


@pytest.mark.asyncio
async def test_blocked_blitz_command_only_gets_the_temporary_gate_notice(monkeypatch, tmp_path):
    from blitz_tests import command_harness as harness
    from blitz_tests.helpers import make_bot
    from tle.cogs.channel_gate import ChannelGate

    bot, _, channel = await make_bot(monkeypatch, tmp_path)
    async with bot:
        await bot.add_cog(ChannelGate(bot))
        db = SimpleNamespace(get_command_gate=lambda *_: SimpleNamespace(thread_id=None))
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        message = harness.message(bot, channel, ';blitz rules')
        message.author.mention = '<@3>'
        ctx = await bot.get_context(message, cls=harness.RecordingContext)
        await bot.invoke(ctx)
        assert ctx.command_failed
        notice, = channel.sent
        assert 'disabled' in notice[0] and notice[1]['delete_after'] == 15
