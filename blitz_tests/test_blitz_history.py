"""Real prefix/slash routing and paginated results from saved games."""
from unittest.mock import Mock

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click
from blitz_tests.test_blitz import game, submit
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_standalone_blitz import prepare, send_review, slash
from tle.blitz import duels, engine
from tle.blitz.history import HistoryPages

pytestmark = pytest.mark.asyncio


def finish(store, *, winner='blue', reason='time', guild=1, user=3, rated=False,
           kind='challenge', state='finished', demo=False, when=1250):
    match = game()
    match.guild_id, match.demo = guild, demo
    match.context.update(kind=kind, rated=rated, ladder='blitz', lineup='D2', board_channel=2)
    match.teams['blue'].players[0].user_id = user
    match.teams['red'].players[0].user_id = OTHER
    match.message_id = when
    if winner:
        engine.apply_submissions(match, [submit(match, 'Alice', 1010, 1)], 1030)
    engine.finish(match, when, reason, winner)
    match.state = state
    store.create(match)
    if state == 'finished' and kind == 'challenge' and not demo:
        store.commit_result(match)
    return match


async def test_history_handles_and_all_routes_show_final_board_and_actual_winner(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        finish(cog.store, winner='red', rated=True, reason='resignation')
        await harness.invoke(bot, channel, ';blitz duel history')
        title, kwargs = channel.sent[-1]
        assert title == 'Blitz history of `Player`' and not kwargs['ephemeral']
        row = kwargs['embed'].description
        assert 'Loss by resignation' in row and '2–0' in row and '-30 Elo' in row
        assert 'Rated · Div. 2' in row and '3m 50s' in row
        assert '[Alice](https://codeforces.com/profile/Alice)' in row
        assert '[View board](https://discord.com/channels/1/2/1250)' in row and '<t:1250:R>' in row
        assert kwargs['allowed_mentions'].to_dict() == {'parse': []}
        for cmd in ('duel history bob', 'history Bob', f'duel HISTORY <@{OTHER}>', f'history Player{OTHER}'):
            await harness.invoke(bot, channel, ';blitz ' + cmd)
            other = channel.sent[-1][1]['embed'].description
            assert 'Win by resignation' in other and '0–2' in other and '+30 Elo' in other
        data = await slash(bot, channel, 'history', member=people[OTHER])
        assert data['embed'].description == other and data['ephemeral']
        assert (await slash(bot, channel, 'history'))['embed'].description == row
        assert not cog.store.competitions()
        cog.api.history.assert_not_awaited()


async def test_history_filters_unrelated_games_and_keeps_draws_and_unrated(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        for opts in ({'user': THIRD}, {'guild': 2}, {'state': 'cancelled'},
                     {'kind': 'practice', 'user': THIRD}, {'kind': 'practice', 'demo': True},
                     {'demo': True}, {'state': 'active'}):
            finish(cog.store, **opts)
        await harness.invoke(bot, channel, ';blitz duel history')
        assert 'No completed Blitz duels' in channel.sent[-1][1]['embed'].description
        finish(cog.store, winner=None)
        await harness.invoke(bot, channel, ';blitz history')
        description = channel.sent[-1][1]['embed'].description
        assert 'Draw' in description and '0–0' in description and 'Unrated' in description
        assert 'Elo' not in description and description.count('https://discord.com/') == 1
        with pytest.raises(commands.TooManyArguments):
            await harness.invoke(bot, channel, ';blitz duel history bob carol')


async def test_practice_and_unrated_history_link_to_their_own_boards(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob +unrated')
        await send_review(channel, people)
        await bot.get_channel(2).messages[0].view.act(click(OTHER), 'accept')
        await cog.competition_runtime.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        monkeypatch.setattr('time.time', lambda: 1016)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        unrated, = cog.store.live()
        original = bot.get_channel(2).get_partial_message(unrated.message_id)
        cog.competitions.resign(unrated, OTHER)
        await cog.publish_pending()
        monkeypatch.setattr('time.time', lambda: 1300)
        await harness.invoke(bot, channel, ';blitz practice div3')
        await cog.competition_runtime.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        match, = cog.store.live()
        board = bot.get_channel(2).get_partial_message(match.message_id)
        cog.api.history.return_value = [submit(match, 'Alice', 1303, 1)]
        monkeypatch.setattr('time.time', lambda: 1310)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        await harness.invoke(bot, channel, ';blitz skip')
        cog.competitions.resign(cog.store.get(match.id), 3)
        await cog.publish_pending()
        await harness.invoke(bot, channel, ';blitz duel history')
        description = channel.sent[-1][1]['embed'].description
        solo, duel_row = description.split('\n\n')
        assert '**Solo practice**' in solo and 'Div. 3' in solo and '2/45 pts' in solo and '1/7 solved' in solo
        assert all(label not in solo for label in ('Draw', 'Loss', 'Win', 'resignation', 'Bob'))
        assert f'[View board]({board.jump_url})' in solo and 'Elo' not in description
        assert 'Unrated · Div. 3' in duel_row and f'[View board]({original.jump_url})' in duel_row
        assert (await slash(bot, channel, 'history'))['embed'].description == description
        assert 'Solo practice' not in (await slash(bot, channel, 'history', member=people[OTHER]))['embed'].description
        assert not duels.records(cog.store, 1, 3) and not cog.store.rating(1, 3)['games']


async def test_history_uses_thread_starter_when_board_edit_is_pending(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz practice D4')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        match, = cog.store.live()
        assert match.message_id is None
        starter = bot.get_channel(2).get_partial_message(match.channel_id)
        monkeypatch.setattr('time.time', lambda: match.ends_at + 5)
        await cog.service.tick()
        await cog.competition_runtime.settle_pending()
        await harness.invoke(bot, channel, ';blitz history')
        result = channel.sent[-1][1]['embed'].description
        assert f'[View board]({starter.jump_url})' in result and '0/45 pts' in result


async def test_history_newest_first_paged_and_requester_only(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        for index in reversed(range(10)):
            finish(cog.store, when=1300 + index)
        get = Mock(wraps=cog.store.get)
        monkeypatch.setattr(cog.store, 'get', get)
        await harness.invoke(bot, channel, ';blitz history')
        data = channel.sent[-1][1]
        assert get.call_count == 7
        view = data['view']
        assert isinstance(view.pages, HistoryPages) and len(view.pages) == 2
        assert data['embed'].footer.text == 'Page 1 / 2'
        assert '<t:1309:R>' in data['embed'].description.splitlines()[1]
        assert '<t:1302:R>' not in data['embed'].description
        assert not await view.interaction_check(click(OTHER))
        request = click()
        assert await view.interaction_check(request)
        await view.next_button.callback(request)
        second = request.response.edit_message.await_args.kwargs['embed']
        assert second.footer.text == 'Page 2 / 2' and '<t:1300:R>' in second.description
        assert second.description.count('https://discord.com/') == 3
        assert view.next_button.disabled and get.call_count == 10


async def test_real_saved_duel_opens_from_history_after_resign(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        monkeypatch.setattr('time.time', lambda: 1030)
        cog.competitions.resign(match, OTHER)
        await harness.invoke(bot, channel, ';blitz duel history')
        row = channel.sent[-1][1]['embed'].description
        assert board.jump_url in row and 'Win by resignation' in row
        assert '15s' in row and '+30 Elo' in row
        await harness.invoke(bot, channel, ';blitz help')
        assert ';blitz history' in channel.sent[-1][1]['embed'].description
