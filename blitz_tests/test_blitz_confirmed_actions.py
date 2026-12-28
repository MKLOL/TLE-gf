"""An unavailable Discord message must not undo a committed Blitz action."""
from unittest.mock import AsyncMock, Mock

import pytest

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, text
from blitz_tests.test_blitz_controls import duel
from blitz_tests.test_standalone_blitz import prepare, send_review, slash
from tle.blitz.competition_views import ResignConfirm
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def invitation(bot, cog, channel, people):
    await harness.invoke(bot, channel, ';blitz duel bob')
    await send_review(channel, people)
    message, = cog.competition_runtime.bot.channels[2].messages
    assert not cog.store.pending_competitions()
    return message


@pytest.mark.parametrize('action', ['accept', 'decline'])
async def test_button_confirms_saved_action_during_delivery_outage(monkeypatch, tmp_path, action):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        message = await invitation(bot, cog, channel, people)
        request = click(OTHER, manager=False)
        with monkeypatch.context() as patch:
            target = message.channel if action == 'accept' else message
            patch.setattr(target, 'send' if action == 'accept' else 'edit',
                          AsyncMock(side_effect=TimeoutError()))
            await message.view.act(request, action)
        saved, = cog.store.pending_competitions()
        assert saved['state'] == ('queued' if action == 'accept' else 'cancelled')
        request.followup.send.assert_awaited_once()
        reply = request.followup.send.await_args
        assert reply.kwargs['ephemeral'] and 'pending' in reply.args[0]
        assert ('Accepted.' if action == 'accept' else 'Invitation closed.') in reply.args[0]
        await cog.competition_runtime.publish_pending()
        assert not cog.store.pending_competitions()
        assert ('Accepted' if action == 'accept' else 'Challenge closed') in message.content
        assert len(message.channel.messages) == (2 if action == 'accept' else 1)


@pytest.mark.parametrize('route', ['prefix', 'slash'])
async def test_saved_withdraw_survives_message_timeout(monkeypatch, tmp_path, route):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        message = await invitation(bot, cog, channel, people)
        with monkeypatch.context() as patch:
            patch.setattr(message, 'edit', AsyncMock(side_effect=TimeoutError()))
            if route == 'slash':
                await slash(bot, channel, 'withdraw')
            else:
                await harness.invoke(bot, channel, ';blitz withdraw')
        content, options = channel.sent[-1]
        assert 'Challenge closed.' in content and 'pending' in content
        assert options['ephemeral'] == (route == 'slash')
        await cog.competition_runtime.publish_pending()
        assert not cog.store.pending_competitions()
        assert 'Challenge closed' in message.content


async def test_unauthorized_click_is_not_acknowledged_as_success(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        message = await invitation(bot, cog, channel, people)
        request = click(THIRD, manager=False)
        with pytest.raises(BlitzError, match='tagged players'):
            await message.view.act(request, 'accept')
        request.followup.send.assert_not_awaited()
        assert cog.store.competitions()[0]['state'] == 'invited'


async def test_expired_followup_cannot_trigger_a_second_accept_prompt(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        message = await invitation(bot, cog, channel, people)
        request = click(OTHER, manager=False)
        request.followup.send.side_effect = TimeoutError()
        await message.view.act(request, 'accept')
        request.followup.send.assert_awaited_once_with('Accepted.', ephemeral=True)
        assert cog.store.competitions()[0]['state'] == 'queued'
        assert 'Accepted' in message.content


async def test_early_accept_keeps_invitation_separate_from_countdown(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        with monkeypatch.context() as patch:
            patch.setattr(cog.store, 'save_competition', Mock(side_effect=OSError()))
            with pytest.raises(OSError):
                await send_review(channel, people)
        runtime = cog.competition_runtime
        parent = runtime.bot.channels[2]
        original, = parent.messages
        assert cog.store.competitions()[0]['message_id'] is None
        request = click(OTHER, manager=False)
        request.message = original
        request.channel_id = 99
        with pytest.raises(BlitzError, match='original invitation'):
            await original.view.act(request, 'accept')
        assert cog.store.competitions()[0]['message_id'] is None
        request.channel_id = parent.id
        await original.view.act(request, 'accept')
        await runtime.tick()
        await runtime.tick()
        invitation_message, countdown = parent.messages
        saved, = cog.store.competitions()
        game, = cog.store.live()
        assert saved['invitation_id'] == invitation_message.id == original.id
        assert saved['message_id'] == countdown.id == game.channel_id
        assert countdown.jump_url in original.content and original.view is None
        assert runtime.bot.thread_creates == 1
        assert not cog.store.pending_competitions()


async def test_resign_acknowledged_once_while_board_is_unreachable(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        confirm = ResignConfirm(cog, match.id, 3)
        request = click()
        with monkeypatch.context() as patch:
            patch.setattr(board, 'edit', AsyncMock(side_effect=TimeoutError()))
            await confirm.resign.callback(request)
        assert confirm.is_finished()
        assert 'Resignation recorded.' in request.edit_original_response.await_args.kwargs['content']
        request.followup.send.assert_not_awaited()
        assert [m.id for m in cog.store.pending_boards()] == [match.id]
        assert cog.store.rating(1, 3)['losses'] == 1
        cog._publish_retry_at.clear()
        await cog.publish_pending()
        assert not cog.store.pending_boards()
        assert 'Resignation' in text(board.view)
        assert cog.store.rating(1, 3)['losses'] == 1


async def test_resign_waits_for_rating_retry_and_falls_back_to_private_reply(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, board, _ = await duel(bot, cog, channel, people, monkeypatch)
        confirm = ResignConfirm(cog, match.id, 3)
        request = click()

        held = []

        async def lost_confirmation(**kwargs):
            held.append((cog.service.lock(1, match.channel_id).locked(), cog.competitions.lock(1).locked()))
            raise TimeoutError()

        request.edit_original_response = AsyncMock(side_effect=lost_confirmation)
        with monkeypatch.context() as patch:
            patch.setattr(cog.store, 'commit_result', Mock(side_effect=OSError()))
            await confirm.resign.callback(request)
        assert held == [(False, False)]
        assert cog.store.get(match.id).state == 'finished'
        assert not cog.store.rating(1, 3)['games']
        assert 'Resignation' not in text(board.view)
        request.followup.send.assert_awaited_once_with(
            'Resignation recorded. Blitz rating update pending.', ephemeral=True)
        await cog.competition_runtime.settle_pending()
        await cog.publish_pending()
        assert 'Resignation' in text(board.view)
        assert cog.store.rating(1, 3)['losses'] == 1


async def test_uncommitted_resignation_does_not_claim_success(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        match, _, _ = await duel(bot, cog, channel, people, monkeypatch)
        confirm = ResignConfirm(cog, match.id, 3)
        request = click()
        monkeypatch.setattr(cog.store, 'save', Mock(side_effect=OSError()))
        with pytest.raises(OSError):
            await confirm.resign.callback(request)
        assert cog.store.get(match.id).state == 'active'
        request.edit_original_response.assert_not_awaited()
        request.followup.send.assert_not_awaited()
        assert not confirm.is_finished()
