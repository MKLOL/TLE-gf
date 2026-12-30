"""Drive the live Codeforces poll and Discord outbox through simulated verdict changes."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from blitz_tests import command_harness as harness
from blitz_tests.competition_harness import missing
from blitz_tests.helpers import OTHER, text
from blitz_tests.test_blitz import game, submit
from blitz_tests.test_blitz_debug import staff
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import display, judge, standings
from tle.blitz.store import BlitzStore

pytestmark = pytest.mark.asyncio


def thread(monkeypatch, bot):
    channel = SimpleNamespace(messages=[])

    async def send(content=None, **kwargs):
        message = SimpleNamespace(id=100 + len(channel.messages), content=content, edit=AsyncMock())
        channel.messages.append(message)
        return message

    channel.send = AsyncMock(side_effect=send)
    channel.get_partial_message = lambda mid: channel.messages[mid - 100]
    monkeypatch.setattr(bot, 'get_channel', lambda cid: channel)
    return channel


async def poll(monkeypatch, cog, at, rows, *, publish=True):
    monkeypatch.setattr('time.time', lambda: at)
    cog.api.history.return_value = rows
    await cog.service.tick()
    if publish:
        await cog.publish_feed()


@pytest.mark.parametrize('verdict,code', [('WRONG_ANSWER', 'WA'), ('TIME_LIMIT_EXCEEDED', 'TLE'),
                                          ('RUNTIME_ERROR', 'RE'), ('COMPILATION_ERROR', 'CE')])
async def test_same_message_tracks_progress_through_restart(monkeypatch, tmp_path, verdict, code):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        attempt = submit(match, 'Alice', 1002, 8, 'SUBMITTED')
        await poll(monkeypatch, cog, 1007, [attempt])
        notification, = channel.messages
        assert 'Queued' in notification.content and 'Alice' in notification.content
        assert 'submission/' not in notification.content
        assert channel.send.await_args.kwargs['silent']
        assert channel.send.await_args.kwargs['allowed_mentions'].to_dict() == {'parse': []}
        attempt.update(verdict='TESTING', passedTestCount=4)
        await poll(monkeypatch, cog, 1012, [attempt])
        assert '**Running on test 5**' in notification.edit.await_args.kwargs['content']
        await poll(monkeypatch, cog, 1017, [attempt])
        await poll(monkeypatch, cog, 1022, [])
        assert notification.edit.await_count == 1 and not cog.store.pending_feed()
        cog.store.close()
        cog.store = cog.service.store = cog.competitions.store = BlitzStore(tmp_path / 'blitz.db')
        attempt.update(verdict=verdict, passedTestCount=5)
        await poll(monkeypatch, cog, 1027, [attempt])
        await poll(monkeypatch, cog, 1032, [attempt])
        assert notification.edit.await_count == 2
        final = notification.edit.await_args.kwargs
        assert f'**{code}**' in final['content'] and 'Running' not in final['content']
        if code != 'CE':
            assert 'on test 6' in final['content']
        assert final['allowed_mentions'].to_dict() == {'parse': []}
        channel.send.assert_awaited_once()
        assert not cog.store.connection.execute('SELECT * FROM blitz_live_verdicts').fetchall()


async def test_pending_players_cannot_steal_solve_and_only_one_ping(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'challenge'
        match.teams['red'].players[0].user_id = OTHER
        cog.store.create(match)
        first = submit(match, 'Alice', 1001, 1, 'SUBMITTED')
        later = submit(match, 'Bob', 1002, 2, 'TESTING')
        await poll(monkeypatch, cog, 1008, [later, first])
        blue, red = channel.messages
        assert 'Running' in red.content
        later['verdict'] = 'OK'
        await poll(monkeypatch, cog, 1013, [later])
        assert not cog.store.get(match.id).events
        assert 'Awaiting confirmation' in red.edit.await_args.kwargs['content']
        first['verdict'] = 'OK'
        await poll(monkeypatch, cog, 1100, [first, later])
        saved = cog.store.get(match.id)
        assert saved.events[0]['time'] == 1001 and saved.next_at == 1160
        assert saved.ends_at == match.ends_at + 99
        assert '**AC**' in blue.edit.await_args.kwargs['content']
        assert 'Closed · no score' in red.edit.await_args.kwargs['content']
        assert channel.send.await_count == 3
        assert [call.kwargs['file'].filename for call in channel.send.await_args_list
                if 'file' in call.kwargs] == ['standings.png']
        assert '**A solved**' in channel.messages[-1].content
        assert channel.send.await_args.kwargs['allowed_mentions'].to_dict() == {'parse': [], 'users': [3, OTHER]}
        assert '<@3>' in channel.messages[-1].content and f'<@{OTHER}>' in channel.messages[-1].content
        assert not cog.store.pending_feed()


async def test_delayed_solves_show_each_score_and_only_one_final_board(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game(ratings=[800, 900, 1000], pause=0)
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        for i, who in enumerate(('Alice', 'Bob', 'Bob')):
            match = cog.store.get(match.id)
            at = 1010 + 10 * i
            rows = [submit(match, who, at - 4, 10 + i)]
            if i == 1:
                rows.append(submit(match, 'Alice', at - 6, 20, 'WRONG_ANSWER'))
            await poll(monkeypatch, cog, at, rows, publish=False)
        cog.store.close()
        cog.store = cog.service.store = cog.competitions.store = BlitzStore(tmp_path / 'blitz.db')
        boards = []
        render = standings.render

        def capture(board):
            boards.append(board)
            return render(board)

        monkeypatch.setattr(standings, 'render', capture)
        await cog.publish_feed()
        await cog.publish_feed()
        a, wrong, b, c, result = channel.messages
        assert all('**AC**' in msg.content and '<@3> <@4>' in msg.content for msg in (a, b))
        assert '**AC**' in c.content and '<@' not in c.content
        assert '**WA**' in wrong.content
        assert result.content == display.final_line(cog.store.get(match.id)) + '   <@3> <@4>'
        assert channel.send.await_args.kwargs['allowed_mentions'].to_dict() == {'parse': [], 'users': [3, 4]}
        assert ['file' in call.kwargs for call in channel.send.await_args_list] == [True, False, True, False, True]
        assert [[(p.name, p.points) for p in board.players] for board in boards] == [
            [('Alice', 2), ('Bob', 0)], [('Bob', 3), ('Alice', 2)], [('Bob', 7), ('Alice', 2)]]
        assert boards[0].mark(boards[0].players[0], 1) == ''
        assert boards[1].mark(boards[1].players[1], 1) == '-1'
        assert not cog.store.pending_feed()
        assert not cog.store.connection.execute('SELECT * FROM blitz_live_verdicts').fetchall()


async def test_pending_final_ac_pings_only_on_result_even_with_text_fallback(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game(ratings=[800])
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        attempt = submit(match, 'Alice', 1003, 1, 'TESTING')
        await poll(monkeypatch, cog, 1010, [attempt])
        attempt['verdict'] = 'OK'

        def unavailable(board):
            raise OSError('Renderer unavailable')

        monkeypatch.setattr(standings, 'render', unavailable)
        await poll(monkeypatch, cog, 1016, [attempt])
        await cog.publish_feed()
        progress, result = channel.messages
        edit = progress.edit.await_args.kwargs
        assert '**AC**' in edit['content'] and '<@' not in edit['content']
        assert edit['allowed_mentions'].to_dict() == {'parse': []}
        assert 'Alice wins' in result.content and 'Name      =' in result.content
        assert result.content.count('<@3> <@4>') == 1
        assert channel.send.await_args.kwargs['allowed_mentions'].to_dict() == {'parse': [], 'users': [3, 4]}


async def test_deleted_progress_and_failed_render_keep_one_solve_with_text_board(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        attempt = submit(match, 'Alice', 1003, 1, 'TESTING')
        await poll(monkeypatch, cog, 1010, [attempt])
        channel.messages[0].edit.side_effect = missing()

        def unavailable(board):
            raise OSError('Renderer unavailable')

        monkeypatch.setattr(standings, 'render', unavailable)
        attempt['verdict'] = 'OK'
        await poll(monkeypatch, cog, 1016, [attempt])
        _, solve = channel.messages
        assert '**AC**' in solve.content and 'Name      =' in solve.content
        assert channel.send.await_args.kwargs['allowed_mentions'].to_dict() == {'parse': [], 'users': [3, 4]}
        assert 'file' not in channel.send.await_args.kwargs


async def test_late_delivery_skips_stale_running_and_unrelated_submissions(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'practice'
        cog.store.create(match)
        first = submit(match, 'Alice', 1004, 1, 'TESTING')
        del first['verdict']
        unrelated = submit(match, 'Carol', 1002, 2, 'TESTING')
        await poll(monkeypatch, cog, 1006, [first, unrelated], publish=False)
        first.update(verdict='TESTING', passedTestCount=2)
        await poll(monkeypatch, cog, 1012, [first], publish=False)
        assert len(cog.store.pending_feed()) == 1
        first['verdict'] = 'OK'
        await poll(monkeypatch, cog, 1018, [first])
        message, = channel.messages
        assert '**AC**' in message.content and '<@' not in message.content
        assert 'file' not in channel.send.await_args.kwargs
        assert not cog.store.pending_feed()


async def test_deleted_message_falls_back_and_retry_edits_only_latest(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        cog.store.create(match)
        attempt = submit(match, 'Alice', 1003, 1, 'TESTING')
        await poll(monkeypatch, cog, 1010, [attempt])
        message, = channel.messages
        message.edit.side_effect = [TimeoutError(), missing()]
        attempt['passedTestCount'] = 2
        await poll(monkeypatch, cog, 1016, [attempt])
        assert len(cog.store.pending_feed()) == 1
        cog._publish_retry_at.clear()
        attempt['verdict'] = 'WRONG_ANSWER'
        await poll(monkeypatch, cog, 1022, [attempt])
        assert len(channel.messages) == 2 and '**WA**' in channel.messages[-1].content
        assert not cog.store.pending_feed()


async def test_skipped_practice_closes_pending_notice(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'practice'
        cog.store.create(match)
        await poll(monkeypatch, cog, 1010, [submit(match, 'Alice', 1003, 1, 'TESTING')])
        match = cog.store.get(match.id)
        judge.skip(match, 3, 0, 1015)
        cog.store.save(match, feed=display.score_feed(match))
        await cog.publish_feed()
        assert 'Closed · no score' in channel.messages[0].edit.await_args.kwargs['content']
        assert 'Skipped' in channel.messages[1].content


async def test_simulated_test_progress_stays_private(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    staff(monkeypatch)
    async with bot:
        await harness.invoke(bot, channel, ';blitz debug start')
        await harness.invoke(bot, channel, ';blitz debug pending red')
        await harness.invoke(bot, channel, ';blitz debug test 5')
        panel = (await slash(bot, channel, 'debug board'))['view']
        assert 'Running on test 5' in text(panel)
        result = await slash(bot, channel, 'debug resolve', verdict='wa')
        assert 'WA on test 5' in text(result['view'])
        assert not cog.store.pending_feed() and not cog.store.live()


async def test_solve_while_initial_discord_send_is_in_flight(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        match.context['kind'] = 'challenge'
        cog.store.create(match)
        attempt = submit(match, 'Bob', 1008, 1, 'TESTING')
        await poll(monkeypatch, cog, 1015, [attempt], publish=False)
        send = channel.send.side_effect

        async def delayed(content, **kwargs):
            message = await send(content, **kwargs)
            attempt['verdict'] = 'OK'
            await poll(monkeypatch, cog, 1023, [attempt], publish=False)
            return message

        channel.send.side_effect = delayed
        await cog.publish_feed()
        channel.send.side_effect = send
        await cog.publish_feed()
        running, ping = channel.messages
        assert '**AC**' in running.edit.await_args.kwargs['content']
        assert '<@3>' in ping.content and '<@4>' in ping.content
        assert not cog.store.pending_feed()


async def test_private_or_hidden_attempts_never_create_live_messages(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = thread(monkeypatch, bot)
        match = game()
        cog.store.create(match)
        invalid = [submit(match, 'Alice', 999, 1, 'TESTING'),
                   submit(match, 'Bob', 1004, 2, 'TESTING', match.reserve[0]),
                   submit(match, 'Alice', 1005, 3, 'TESTING')]
        invalid[-1]['author']['members'].append({'handle': 'Bob'})
        await poll(monkeypatch, cog, 1010, invalid)
        match = cog.store.get(match.id)
        match.feed_on = False
        cog.store.save(match, publish=False)
        await poll(monkeypatch, cog, 1020, [submit(match, 'Bob', 1010, 4, 'TESTING')])
        channel.send.assert_not_awaited()
        assert not cog.store.pending_feed()
