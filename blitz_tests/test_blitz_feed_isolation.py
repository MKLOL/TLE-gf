"""An unavailable thread must not prevent other games from posting results."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import aiohttp
import discord
import pytest

from blitz_tests.test_blitz import game
from blitz_tests.test_standalone_blitz import prepare


pytestmark = pytest.mark.asyncio


def enqueue(cog, channel, lines):
    match = game()
    match.channel_id = channel
    cog.store.create(match)
    cog.store.save(match, feed=lines, publish=False)
    return match


@pytest.mark.parametrize('failure', [
    discord.Forbidden(SimpleNamespace(status=403, reason='Forbidden'), 'Missing permission'),
    TimeoutError(),
    aiohttp.ClientConnectionError(),
])
async def test_backlog_cannot_silence_other_games(monkeypatch, tmp_path, failure):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        denied = SimpleNamespace(send=AsyncMock(side_effect=failure))
        healthy = SimpleNamespace(send=AsyncMock())
        monkeypatch.setattr(bot, 'get_channel', {88: denied, 99: healthy}.get)
        lines = [f'blocked {i}' for i in range(110)]
        enqueue(cog, 88, lines)
        other = enqueue(cog, 99, ['first', 'second'])
        await cog.publish_feed()
        denied.send.assert_awaited_once()
        assert [call.args[0] for call in healthy.send.await_args_list] == ['first', 'second']

        # Cooldown applies just to the failed channel, even beyond one batch.
        cog.store.save(other, feed=['third'], publish=False)
        await cog.publish_feed()
        assert healthy.send.await_args.args == ('third',)
        assert denied.send.await_count == 1
        assert [row[-1] for row in cog.store.pending_feed(200)] == lines

        denied.send.side_effect = None
        cog._publish_retry_at.clear()
        await cog.publish_feed()
        assert denied.send.await_count == 51
        calls = denied.send.await_args_list
        assert calls[0].kwargs['nonce'] == calls[1].kwargs['nonce']
        assert [call.args[0] for call in calls[1:]] == lines[:50]
        assert [row[-1] for row in cog.store.pending_feed(200)] == lines[50:]


async def test_replacement_waiting_for_board_does_not_block_other_channels(monkeypatch, tmp_path):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        channel = SimpleNamespace(send=AsyncMock())
        monkeypatch.setattr(bot, 'get_channel', lambda _: channel)
        game_a = enqueue(cog, 88, ['New **[A](<url>)**'] + ['wait'] * 50)
        game_a.context['unpublished_problem'] = game_a.tiles[0].problem.key
        cog.store.save(game_a, publish=False)
        enqueue(cog, 99, ['other channel'])
        await cog.publish_feed()
        channel.send.assert_awaited_once()
        assert channel.send.await_args.args == ('other channel',)
        assert len(cog.store.pending_feed(100)) == 51
