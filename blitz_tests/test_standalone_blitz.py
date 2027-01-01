"""Discord command parsing and the standalone rated and solo flows with an offline judge."""
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import discord
import pytest
from discord.ext import commands
from PIL import Image

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, make_bot, members, runtime, text
from blitz_tests.test_blitz import pool, submit
from tle.blitz import display, duels, judge, rules
from tle.blitz.board import BlitzBoard, skip_problem
from tle.blitz.model import BlitzError
from tle.blitz.standings import render
from tle.cogs.blitz import Blitz

pytestmark = pytest.mark.asyncio


async def prepare(monkeypatch, tmp_path):
    monkeypatch.setattr('time.time', lambda: 1000)
    bot, cog, channel = await make_bot(monkeypatch, tmp_path, Blitz)
    db = SimpleNamespace(get_duel_channel=lambda gid: 2, check_duel_challenge=lambda uid, gid: None)
    monkeypatch.setattr(duels, 'server_database', lambda: db)
    people = members(monkeypatch)
    run = cog.competition_runtime = runtime(cog.competitions)
    monkeypatch.setattr(bot, 'get_channel', run.bot.get_channel)
    handles = {(1, 3): 'Alice', (1, OTHER): 'Bob', (1, THIRD): 'Carol'}
    cog.service.accounts.main_lookup = lambda gid, uid: handles.get((gid, uid))
    cog.service.accounts.owner_lookup = lambda gid, handle: next(
        (uid for (guild, uid), name in handles.items() if guild == gid and name.casefold() == handle.casefold()), None)
    cog.api.problems.return_value = pool()
    cog.api.query = AsyncMock(return_value=[dict(handle='bob', rating=2600), dict(handle='alice', rating=1800)])
    return bot, cog, channel, people


def review_click(people, *, ephemeral=False, uid=3):
    request = click(uid, people=people)
    request.message = SimpleNamespace(flags=SimpleNamespace(ephemeral=ephemeral), delete=AsyncMock())
    request.delete_original_response = AsyncMock()
    return request


async def send_review(channel, people, *, ephemeral=False):
    review = channel.sent[-1][1]['view']
    request = review_click(people, ephemeral=ephemeral)
    await review.send_invitation.callback(request)
    return request


async def slash(bot, channel, name, *, expect_error=False, **opts):
    ctx = await bot.get_context(harness.message(bot, channel, ';blitz'), cls=harness.RecordingContext)
    ctx.command = bot.get_command('blitz ' + name)
    command = bot.tree.get_command('blitz')
    for part in name.split():
        command = command.get_command(part)
    request = ctx.interaction = SimpleNamespace(client=bot, namespace=SimpleNamespace(**opts),
        guild_id=1, channel_id=2, guild=ctx.guild, channel=channel, user=ctx.author,
        command=command, type=discord.InteractionType.application_command)
    with patch.object(bot, 'get_context', AsyncMock(return_value=ctx)):
        await command._invoke_with_namespace(request, request.namespace)
    assert bool(ctx.command_failed) == expect_error, channel.sent[-1]
    assert channel.sent[-1][1]['ephemeral']
    return channel.sent[-1][1]


async def test_short_help_and_command_surface(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        for name in ('tourney', 'bingo', 'debug'):
            assert not bot.get_command(name) and not bot.tree.get_command(name)
        assert bot.get_command('blitz link') is None
        assert bot.tree.get_command('blitz').get_command('link') is None
        for cmd in bot.tree.get_command('blitz').walk_commands():
            assert bot.get_command(cmd.qualified_name)
            if not isinstance(cmd, discord.app_commands.Group):
                assert cmd.binding is cog
        for cmd in (';blitz', ';blitz help', ';help blitz', ';help blitz duel', ';blitz duel'):
            await harness.invoke(bot, channel, cmd)
            help_card = channel.sent[-1][1]['embed']
            assert '+unrated' in help_card.description and '+custom' in help_card.description and 'practice' in help_card.description
            assert len(help_card.description) < 450 and 'tourney' not in str(help_card.to_dict()).lower()
        assert (await slash(bot, channel, 'help'))['embed'].description == help_card.description
        assert 'link' not in help_card.description and '**Ratings & stats**' in help_card.description
        for name in ('duel', 'practice', 'rating', 'stats', 'leaderboard', 'accept', 'decline',
                     'withdraw', 'board', 'reroll', 'skip', 'resign', 'rules'):
            assert f';blitz {name}' in help_card.description
        for name in ('stats', 'rating'):
            assert 'Blitz Elo 1500' in (await slash(bot, channel, name))['embed'].title
        ladder = (await slash(bot, channel, 'leaderboard'))['embed']
        assert 'rated duel' in ladder.description and 'Your Blitz Elo 1500' in ladder.footer.text
        assert not cog.store.competitions()


@pytest.mark.parametrize('mean,expected', [(1999.5, 'D4'), (2000, 'D3'), (2299.5, 'D3'),
                                           (2300, 'D2'), (2599.5, 'D2'), (2600, 'D1')])
async def test_thresholds(mean, expected):
    api = SimpleNamespace(query=AsyncMock(return_value=[
        dict(handle='Bob', rating=int(mean*2)-2000, maxRating=3900), dict(handle='Alice', rating=2000)]))
    assert await duels.difficulty(api, ['ALICE', 'Bob']) == expected
    api.query.return_value = [dict(handle='new')]
    assert await duels.difficulty(api, ['new']) == 'D4'
    with pytest.raises(BlitzError):
        await duels.difficulty(api, ['new', 'missing'])


async def test_duel_to_settlement_and_stats(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        run = cog.competition_runtime
        await harness.invoke(bot, channel, ';blitz duel bob')
        cog.api.query.assert_awaited_once_with('user.info', handles='Alice;Bob')
        assert not cog.store.competitions()
        await send_review(channel, people)
        doc, = cog.store.competitions()
        assert doc['rated'] and doc['lineup'] == 'D3' and doc['expires_at'] == 1300
        assert doc['options']['blitz']['ratings'] == [900, 1100, 1300, 1400, 1500, 1600, 1700]
        message, = run.bot.channels[2].messages
        assert 'Rated Blitz (Div. 3)' in message.content and '7 problems in 40 min' in message.content
        assert 'Div. 3' in display.invitation(doc, 'Blitz').title
        assert [b.label for b in message.view.children] == ['Accept', 'Decline', 'Lineup']
        with pytest.raises(commands.CommandInvokeError, match='already has'):
            await harness.invoke(bot, channel, ';blitz challenge bob')
        await harness.invoke(bot, channel, ';blitz accept', user_id=OTHER)
        assert 'Accept' in channel.sent[-1][0] and cog.store.competition(doc['id'])['state'] == 'invited'
        await message.view.act(click(OTHER), 'accept')
        await run.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        game, = cog.store.live()
        assert game.scheduled_at == 1015 and game.context['rated'] and game.context['lineup'] == 'D3'
        assert 'Rated Blitz (Div. 3)' in text(BlitzBoard(cog, game))
        monkeypatch.setattr('time.time', lambda: 1016)
        await cog.service.tick()
        rows = []
        for i, who in enumerate(['Alice', 'Bob', 'Alice', 'Bob', 'Alice', 'Bob', 'Alice']):
            game = cog.store.get(game.id)
            stamp = game.tiles[-1].available_at + i + 5
            rows.append(submit(game, who, stamp, i))
            cog.api.history.return_value = rows
            monkeypatch.setattr('time.time', lambda: stamp + 5)
            await cog.service.tick()
            if i < 6:
                monkeypatch.setattr('time.time', lambda: stamp + 65)
                await cog.service.tick()
        await run.tick()
        await run.tick()
        game = cog.store.get(game.id)
        assert game.winner == 'blue' and game.state == 'finished'
        solves = [line for *_, line in cog.store.pending_feed() if '**AC**' in line]
        assert len(solves) == 7 and all(line.endswith(f'<@3> <@{OTHER}>') for line in solves[:-1])
        assert '<@' not in solves[-1]
        await cog.publish_feed()
        final = run.bot.channels[game.channel_id].messages[-1]
        assert 'wins' in final.content and final.content.endswith(f'<@3> <@{OTHER}>')
        assert final.allowed_mentions.to_dict() == {'users': [3, OTHER], 'parse': []}
        assert cog.store.rating(1, 3, 'blitz')['rating'] == 1530
        assert cog.store.rating(1, 3, 'solo')['games'] == 0
        assert cog.store.rating(1, OTHER, 'blitz')['rating'] == 1470
        assert duels.records(cog.store, 1, 3)['C'] == [1, 1, 7, 1]
        assert duels.records(cog.store, 1, OTHER)['C'] == [1, 0, 0, 0]
        assert duels.records(cog.store, 2, 3) == {}
        await harness.invoke(bot, channel, ';blitz stats')
        result = channel.sent[-1][1]
        assert result['file'].filename == 'stats.png'
        card = result['embed']
        assert card.image.url == 'attachment://stats.png' and '```' not in card.description
        assert card.table.rows[2] == ('C', '1/1', '100.0%', '00:07')
        assert card.table.rows[3] == ('D', '0/1', '0.0%', '—')
        assert card.table.rows[-1] == ('G', '1/1', '100.0%', '00:11')
        assert (await slash(bot, channel, 'stats'))['embed'].table == card.table
        await harness.invoke(bot, channel, ';blitz leaderboard')
        ladder = channel.sent[-1][1]['embed']
        assert '1530' in ladder.description and 'Your Blitz Elo 1530' in ladder.footer.text


async def test_custom_prefix_slash_modal_and_unrated_publish(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        for cmd in (';blitz +custom', ';blitz +custom bob', ';blitz duel +custom', ';blitz duel +custom bob',
                    f';blitz duel <@{OTHER}> +custom'):
            await harness.invoke(bot, channel, cmd)
            launcher = channel.sent[-1][1]['view']
            with pytest.raises(BlitzError):
                await launcher.children[0].callback(click(OTHER))
            request = click()
            await launcher.children[0].callback(request)
            panel = request.response.send_message.call_args.kwargs['view']
            assert request.response.send_message.call_args.kwargs['ephemeral']
            assert 'Unrated' in text(panel)
            assert panel.draft.players['opponent'] == (None if cmd.endswith(' +custom') and '<@' not in cmd else OTHER)
            assert 'tourney' not in str(panel.to_components()).lower()
            assert 'Playtest' not in str(panel.to_components())
        panel = (await slash(bot, channel, 'duel', opponent=people[OTHER], custom=True))['view']
        assert panel.draft.players['opponent'] == OTHER
        assert not cog.store.competitions()
        req = click(people=people)
        await panel.act(req, 'custom')
        form = req.response.send_modal.call_args.args[0]
        for field, value in zip(form.children, ['800 900 1000', '2 4 7', '12', '15']):
            field.component._value = value
        await form.on_submit(req)
        assert panel.draft.options == rules.options([800, 900, 1000], [2, 4, 7], 15, 12)
        assert not cog.store.competitions()
        with pytest.raises(BlitzError):
            await panel.act(req, 'rated')
        await panel.act(req, 'publish')
        doc, = cog.store.competitions()
        assert not doc['rated'] and doc['options'] == panel.draft.options
        await harness.invoke(bot, channel, ';blitz withdraw')
        await slash(bot, channel, 'duel', opponent=people[OTHER])
        request = await send_review(channel, people, ephemeral=True)
        request.edit_original_response.assert_awaited_once()
        assert 'attachments' not in request.edit_original_response.call_args.kwargs
        assert request.edit_original_response.call_args.kwargs['view'] is None
        standard, = cog.store.competitions(states=('invited',))
        assert standard['rated'] and standard['options'] == rules.options(rules.DIVISION_RATINGS['D3'])
        await harness.invoke(bot, channel, ';blitz decline', user_id=OTHER)
        assert not cog.store.competitions(states=('invited',))


async def test_solo_play_skip_recovery_and_score(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz practice D3')
        run = cog.competition_runtime
        await run.tick()
        await cog.service.tick()
        game, = cog.store.live()
        assert set(game.teams) == {'blue'} and game.ends_at == 3400
        assert not game.context['rated'] and game.blitz['pause'] == 0
        view = BlitzBoard(cog, game)
        assert 'Solo practice' in text(view) and view.is_persistent()
        assert Image.open(BytesIO(render(view.standings))).size == (1120, 162)
        with pytest.raises(BlitzError):
            await view.act(click(OTHER), 'pass-0')
        monkeypatch.setattr('time.time', lambda: 1010)
        await view.act(click(), 'pass-0')
        with pytest.raises(BlitzError):
            await view.act(click(), 'pass-0')
        m = cog.store.get(game.id)
        assert len(m.tiles) == 2 and m.tiles[1].available_at == 1010
        assert m.ends_at == game.ends_at + 10 and judge.scores(m) == {'blue': 0}
        details = str(display.details(m).to_dict())
        assert 'Skipped' in details and '`skip`' not in details and '🔵' not in details
        assert 'skip' in BlitzBoard(cog, m).standings.text()
        cog.api.history.return_value = [submit(game, 'Alice', 1007, 1), submit(m, 'Alice', 1015, 2)]
        monkeypatch.setattr('time.time', lambda: 1020)
        await cog.service.tick()
        m = cog.store.get(game.id)
        assert judge.scores(m) == {'blue': 3} and len(m.tiles) == 3
        await harness.invoke(bot, channel, ';blitz skip')
        for i in range(3, 7):
            await skip_problem(cog, cog.store.get(m.id), 3, i)
        await run.tick()
        m = cog.store.get(m.id)
        assert m.state == 'finished' and m.winner is None
        assert not m.context['result']['rated'] and not duels.records(cog.store, 1, 3)
        assert cog.store.rating(1, 3, 'blitz')['games'] == 0
        assert '1 of 7 solved' in display.stage(m) and 'Draw' not in display.stage(m)
        assert '3/45' in text(BlitzBoard(cog, m))
        feed = [row[-1] for row in cog.store.pending_feed()]
        assert sum('Skipped' in s for s in feed) == 6 and sum('**AC**' in s for s in feed) == 1
        assert not any('🔵' in s or '<@' in s for s in feed)
        assert run.bot.thread_creates == 1


async def test_solo_end_and_clock_expiry(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await slash(bot, channel, 'practice')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        game, = cog.store.live()
        assert game.context['lineup'] == 'D4'
        await harness.invoke(bot, channel, ';blitz board')
        snapshot = channel.sent[-1][1]
        assert 'delete_after' not in snapshot
        await snapshot['view'].on_timeout()
        expired = channel.board.edit.await_args.kwargs['view']
        assert not any(isinstance(item, discord.ui.Button) and not item.url for item in expired.walk_children())
        await harness.invoke(bot, channel, ';blitz resign')
        confirmation = channel.sent[-1][1]
        assert 'delete_after' not in confirmation
        await confirmation['view'].on_timeout()
        assert channel.board.edit.await_args.kwargs['view'] is None
        await harness.invoke(bot, channel, ';blitz resign')
        data = channel.sent[-1][1]
        assert 'End practice' in data['embed'].title
        await data['view'].resign.callback(click())
        assert cog.store.get(game.id).finish_reason == 'resignation'
        await harness.invoke(bot, channel, ';blitz solo')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        m, = cog.store.live()
        monkeypatch.setattr('time.time', lambda: m.ends_at + 5)
        with pytest.raises(BlitzError):
            await skip_problem(cog, m, 3, 0)
        await cog.service.tick()
        await cog.competition_runtime.tick()
        assert cog.store.get(m.id).finish_reason == 'time'
        assert cog.store.rating(1, 3, 'blitz')['games'] == 0


async def test_bad_inputs_no_challenges_and_stale_rating_lookup(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        for cmd in (';blitz duel nobody', ';blitz duel bob alice', ';blitz duel bob +rated',
                    ';blitz duel +div2 bob +div1', ';blitz duel +div0 bob', ';blitz duel bob +div5',
                    ';blitz duel +div10 bob', ';blitz duel +unrated bob +unrated', ';blitz practice +unrated'):
            with pytest.raises(commands.BadArgument):
                await harness.invoke(bot, channel, cmd)
        cog.api.query.side_effect = BlitzError('CF busy')
        with pytest.raises(commands.CommandInvokeError, match='CF busy'):
            await harness.invoke(bot, channel, ';blitz duel bob')
        assert not cog.store.competitions()
        cog.api.query.side_effect = None
        await harness.invoke(bot, channel, ';blitz duel bob')
        await send_review(channel, people)
        doc, = cog.store.competitions()
        previous = cog.service.accounts.main_lookup
        cog.service.accounts.main_lookup = lambda gid, uid: 'otherMain' if uid == 3 else previous(gid, uid)
        message, = cog.competition_runtime.bot.channels[2].messages
        with pytest.raises(BlitzError, match='changed'):
            await message.view.act(click(OTHER), 'accept')
        assert cog.store.competition(doc['id'])['state'] == 'invited'


async def test_restart_preserves_skip(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        assert not cog.store.pending_competitions()
        await harness.invoke(bot, channel, ';blitz practice')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        await harness.invoke(bot, channel, ';blitz skip')
        game, = cog.store.live()
        assert game.events[0]['action'] == 'skip'
    bot, cog, channel = await make_bot(monkeypatch, tmp_path, Blitz)
    async with bot:
        restarted, = cog.store.for_views()
        assert restarted.id == game.id and restarted.ends_at == game.ends_at
        assert restarted.tiles[1].problem == game.tiles[1].problem
        assert 'Skip B' in str(BlitzBoard(cog, restarted).to_components())
        assert not cog.store.pending_competitions()


async def test_channel_restrictions_and_button_accept(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        db = SimpleNamespace(get_duel_channel=lambda gid: 111, check_duel_challenge=lambda uid, gid: None)
        monkeypatch.setattr(duels, 'server_database', lambda: db)
        for cmd in (';blitz duel bob', ';blitz +custom', ';blitz practice'):
            with pytest.raises(commands.CommandInvokeError, match='duel channel'):
                await harness.invoke(bot, channel, cmd)
        db.get_duel_channel = lambda gid: 2
        db.check_duel_challenge = lambda uid, gid: uid == OTHER
        with pytest.raises(commands.CommandInvokeError, match='regular duel'):
            await harness.invoke(bot, channel, ';blitz duel bob')
        db.check_duel_challenge = lambda uid, gid: None
        await harness.invoke(bot, channel, ';blitz challenge bob')
        await send_review(channel, people)
        message, = cog.competition_runtime.bot.channels[2].messages
        with pytest.raises(BlitzError, match='tagged'):
            await message.view.act(click(THIRD), 'accept')
        req = click(OTHER)
        await message.view.act(req, 'lineup')
        response = req.followup.send.call_args.kwargs
        assert 'tourney' not in str(response['embed'].to_dict()).lower()
        assert response['file'].filename == 'lineup.png' and response['ephemeral']
        assert response['embed'].image.url == 'attachment://lineup.png'
        await message.view.act(click(OTHER), 'accept')
        assert cog.store.competitions()[0]['state'] == 'queued'
        _, countdown = cog.competition_runtime.bot.channels[2].messages
        assert countdown.id != message.id and 'Finding problems' in text(countdown.view)
        assert not countdown.content and '·' not in text(countdown.view)


async def test_only_blitz_loads_even_with_legacy_flags(monkeypatch, tmp_path):
    from tle.cogs.blitz import setup
    bot, cog, channel = await make_bot(monkeypatch, tmp_path, Blitz)
    async with bot:
        await bot.remove_cog('Blitz')
        for flag in ('TLE_ENABLE_BINGO', 'TLE_ENABLE_TOURNEY'):
            monkeypatch.setenv(flag, '1')
        await setup(bot)
        assert bot.get_cog('Blitz') and not bot.get_cog('Tourney')
        assert [root.name for root in bot.tree.get_commands()] == ['blitz']
        assert all(cmd.binding is bot.get_cog('Blitz') for cmd in bot.tree.get_command('blitz').walk_commands()
                   if not isinstance(cmd, discord.app_commands.Group))
