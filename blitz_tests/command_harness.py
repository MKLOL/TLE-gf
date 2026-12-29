"""Use discord.py's real command registration and parsing without a gateway."""
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
from discord.ext import commands

from tle.blitz.model import Problem


class Channel:
    id = 2

    def __init__(self):
        self.sent = []
        self.board = SimpleNamespace(id=100, jump_url='https://discord.com/channels/1/2/100',
                                     edit=AsyncMock())

    async def send(self, content=None, **kwargs):
        self.sent.append((content, kwargs))
        return self.board

    def get_partial_message(self, message_id):
        return self.board


class RecordingContext(commands.Context):
    async def send(self, content=None, **kwargs):
        return await self.channel.send(content, **kwargs)

    async def defer(self, **kwargs):
        pass


def message(bot, channel, content, user_id=3):
    return SimpleNamespace(content=content, author=SimpleNamespace(id=user_id, bot=False,
        display_name='Player', avatar=None, roles=[], guild_permissions=discord.Permissions.all()),
        guild=SimpleNamespace(id=1, me=SimpleNamespace(id=999, display_name='TLE')),
        channel=channel, _state=bot._connection,
        id=123456789012345678, created_at=datetime.now(timezone.utc), edited_at=None,
        attachments=[], jump_url='https://discord.com/channels/1/2/123456789012345678')


async def invoke(bot, channel, content, user_id=3):
    ctx = await bot.get_context(message(bot, channel, content, user_id), cls=RecordingContext)
    assert ctx.command is not None, content
    await ctx.command.invoke(ctx)
    return ctx


def fake_api():
    async def canonical(raw):
        return raw.replace(',', ' ').split()

    return SimpleNamespace(canonical_handles=AsyncMock(side_effect=canonical),
        problems=AsyncMock(return_value=[Problem(i, 'A', f'Problem {i}', 800) for i in range(30)]),
        history=AsyncMock(return_value=[]), close=AsyncMock())
