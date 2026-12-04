"""Moderator exclusions exercised through commands and raw reaction listeners."""
import asyncio
from copy import copy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.starboard_fallback_utils import (
    board, Channel, Reaction, SOURCE, STAR_CHANNEL, PILL_CHANNEL, STAR, PILL,
)
from tests.starboard_test_utils import GUILD_A, GUILD_B
from tle.util import discord_common

THREAD, SIBLING, UNRELATED, CUSTOM_BOARD = 301, 302, 303, 304
CUSTOM, ALIAS = '🏆', '🥇'


def add_channel(h, channel_id, parent=None):
    channel = h.channels[channel_id] = Channel(channel_id)
    if parent is not None:
        channel.parent_id = parent.id
        channel.parent = parent
    return channel


async def command(h, name, channel, guild_id=GUILD_A):
    ctx = SimpleNamespace(channel=channel, guild=SimpleNamespace(id=guild_id), send=AsyncMock())
    subcommand = h.cog.starboard.all_commands[name]
    await subcommand.callback(h.cog, ctx)
    return ctx.send.call_args.kwargs['embed']


async def react_to_message(h, channel, emoji=STAR, sequence=0):
    msg = copy(h.message)
    msg.channel = channel
    msg.id = channel.id * 1000 + sequence
    msg.jump_url = f'https://discord.com/channels/{GUILD_A}/{channel.id}/{msg.id}'
    msg.reactions = [Reaction(emoji, [1, 2, 3, 4])]
    channel.messages[msg.id] = msg
    await h.add(emoji, 4, channel=channel.id, message=msg.id)
    return msg


@pytest.mark.parametrize('disable_parent', [False, True])
@pytest.mark.parametrize('emoji,main,destination', [
    (STAR, STAR, STAR_CHANNEL), (PILL, PILL, PILL_CHANNEL),
    (CUSTOM, CUSTOM, CUSTOM_BOARD), (ALIAS, CUSTOM, CUSTOM_BOARD),
    ('💀', PILL, PILL_CHANNEL),
])
def test_scope_and_routing(board, disable_parent, emoji, main, destination):
    h, db = board
    parent = h.channels[SOURCE]
    thread = add_channel(h, THREAD, parent)
    db.add_starboard_emoji(GUILD_A, CUSTOM, 3, 0x123456)
    db.set_starboard_channel(GUILD_A, CUSTOM, CUSTOM_BOARD)
    db.add_starboard_alias(GUILD_A, ALIAS, CUSTOM)
    add_channel(h, CUSTOM_BOARD)
    target = parent if disable_parent else thread
    asyncio.run(command(h, 'disable', target))
    h.restart()
    # New threads must inherit a parent rule, even on a Discord cache miss.
    sibling = add_channel(h, SIBLING, parent)
    sibling.parent = None
    unrelated = add_channel(h, UNRELATED)
    h.bot.get_channel = lambda cid: None if cid in (THREAD, SIBLING) else h.channels.get(cid)
    h.bot.fetch_channel = AsyncMock(side_effect=h.channels.__getitem__)
    for source, allowed in [(thread, False), (parent, not disable_parent),
                            (sibling, not disable_parent), (unrelated, True)]:
        before = len(h.channels[destination].sent)
        msg = asyncio.run(react_to_message(h, source, emoji))
        assert db.check_exists_starboard_message_v1(msg.id, main) == allowed
        assert len(h.channels[destination].sent) == before + int(allowed)
        if not allowed:
            assert db.get_reactors(msg.id, emoji) == []


def test_enabling_exact_scope_preserves_other_denials(board, monkeypatch):
    h, db = board
    parent = h.channels[SOURCE]
    thread = add_channel(h, THREAD, parent)
    sibling = add_channel(h, SIBLING, parent)
    monkeypatch.setattr(discord_common, 'embed_success', str)
    asyncio.run(command(h, 'disable', parent))
    asyncio.run(command(h, 'disable', thread))
    inherited = asyncio.run(command(h, 'enable', sibling))
    assert f'still excluded by its parent <#{SOURCE}>' in inherited
    assert not db.check_exists_starboard_message_v1(
        asyncio.run(react_to_message(h, sibling)).id, STAR)
    asyncio.run(command(h, 'enable', parent))
    msg = asyncio.run(react_to_message(h, thread))
    assert not db.check_exists_starboard_message_v1(msg.id, STAR)
    assert db.check_exists_starboard_message_v1(
        asyncio.run(react_to_message(h, sibling, sequence=1)).id, STAR)
    asyncio.run(command(h, 'enable', thread, guild_id=GUILD_B))
    assert db.is_starboard_source_disabled(GUILD_A, THREAD)
    asyncio.run(command(h, 'enable', thread))
    assert db.check_exists_starboard_message_v1(
        asyncio.run(react_to_message(h, thread, sequence=1)).id, STAR)
    parent.nsfw = True
    asyncio.run(command(h, 'enable', thread))
    assert not db.check_exists_starboard_message_v1(
        asyncio.run(react_to_message(h, thread, sequence=2)).id, STAR)


@pytest.mark.parametrize('disable_parent', [False, True])
def test_existing_post_cannot_refresh_or_cross_to_pillboard(board, disable_parent):
    h, db = board
    parent = h.channels[SOURCE]
    thread = add_channel(h, THREAD, parent)
    msg = asyncio.run(react_to_message(h, thread))
    post = h.channels[STAR_CHANNEL].sent[0]
    old_content = post.content
    asyncio.run(command(h, 'disable', parent if disable_parent else thread))
    msg.content = 'edited after exclusion'
    msg.reactions = [Reaction(STAR, [1, 2, 3]), Reaction(PILL, [1, 2, 3, 4])]
    asyncio.run(h.remove(STAR, 4, channel=THREAD, message=msg.id))
    asyncio.run(h.add(PILL, 5, channel=STAR_CHANNEL, message=post.id))
    assert post.content == old_content
    assert h.channels[PILL_CHANNEL].sent == []
    assert db.get_proxy_reactors(msg.id, PILL) == []
    assert not db.check_exists_starboard_message_v1(msg.id, PILL)


@pytest.mark.parametrize('already_posted', [False, True])
def test_disable_during_render_stops_publication(board, already_posted):
    h, _ = board
    parent = h.channels[SOURCE]
    thread = add_channel(h, THREAD, parent)
    if already_posted:
        asyncio.run(react_to_message(h, thread))
        post = h.channels[STAR_CHANNEL].sent[0]
        post.edit = AsyncMock()
    build = h.cog._build_board_message

    async def disable_while_rendering(*args, **kwargs):
        await command(h, 'disable', parent)
        return await build(*args, **kwargs)

    h.cog._build_board_message = disable_while_rendering
    asyncio.run(react_to_message(h, thread))
    if already_posted:
        post.edit.assert_not_awaited()
    else:
        assert h.channels[STAR_CHANNEL].sent == []
