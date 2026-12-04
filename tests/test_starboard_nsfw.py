"""NSFW sources must never reach either board, including through proxies."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.starboard_test_utils import FakeUserDb, GUILD_A, STAR
from tests.test_starboard_proxy_reactions import (
    ORIGINAL_MSG, SB_POST_MSG, SOURCE_CHANNEL, STAR_CHANNEL, PILL_CHANNEL,
    PILL, _FakeMessage, _FakePayload, _FakeReaction, _build_cog, _setup_boards,
)


@pytest.fixture
def setup(monkeypatch):
    db = FakeUserDb()
    _setup_boards(db)
    message = _FakeMessage(ORIGINAL_MSG, [
        _FakeReaction(STAR, 4), _FakeReaction(PILL, 4)])
    cog, updates, boards = _build_cog(monkeypatch, db, message)
    source = cog.bot._source_channel
    source.fetch_message = AsyncMock(return_value=message)
    yield db, cog, updates, boards, source
    db.close()


def configure_source(cog, boards, source, kind, nsfw=True):
    parent = SimpleNamespace(id=1234, nsfw=nsfw)
    source.nsfw = nsfw if kind == 'channel' else False
    if kind.startswith('thread'):
        source.parent_id = parent.id
        source.parent = parent if kind == 'thread' else None
    channels = {**boards, SOURCE_CHANNEL: source, parent.id: parent}
    cog.bot.get_channel = lambda channel_id: (
        channels.get(channel_id) if kind in ('channel', 'thread') else
        boards.get(channel_id))
    cog.bot.fetch_channel = AsyncMock(side_effect=lambda channel_id: channels[channel_id])


@pytest.mark.parametrize('emoji', [STAR, PILL])
@pytest.mark.parametrize('proxy', [False, True])
@pytest.mark.parametrize('kind', ['channel', 'uncached', 'thread', 'thread_uncached'])
def test_nsfw_reaction_cannot_post_or_refresh(setup, emoji, proxy, kind):
    db, cog, updates, boards, source = setup
    configure_source(cog, boards, source, kind)
    # An uncached ordinary source is still age-restricted.
    if kind == 'uncached':
        source.nsfw = True
    payload = _FakePayload(
        GUILD_A, STAR_CHANNEL if proxy else SOURCE_CHANNEL,
        SB_POST_MSG if proxy else ORIGINAL_MSG, 'new-user', emoji)
    asyncio.run(cog._handle_reaction_add(payload))
    assert updates == []
    assert all(not board.sent for board in boards.values())
    source.fetch_message.assert_not_awaited()
    assert db.get_proxy_reactors(ORIGINAL_MSG, emoji) == []
    assert not db.check_exists_starboard_message_v1(ORIGINAL_MSG, PILL)


@pytest.mark.parametrize('kind', ['channel', 'thread', 'thread_uncached'])
def test_refresh_does_not_read_nsfw_source(setup, kind):
    _, cog, updates, boards, source = setup
    configure_source(cog, boards, source, kind)
    asyncio.run(cog._refresh_starboard_display(
        GUILD_A, ORIGINAL_MSG, SOURCE_CHANNEL, STAR))
    source.fetch_message.assert_not_awaited()
    assert updates == []


@pytest.mark.parametrize('kind', ['thread', 'thread_uncached'])
def test_safe_thread_still_posts(setup, kind):
    db, cog, _, boards, source = setup
    configure_source(cog, boards, source, kind, nsfw=False)
    asyncio.run(cog._handle_reaction_add(_FakePayload(
        GUILD_A, SOURCE_CHANNEL, ORIGINAL_MSG, 'new-user', PILL)))
    assert len(boards[PILL_CHANNEL].sent) == 1
    assert db.check_exists_starboard_message_v1(ORIGINAL_MSG, PILL)


@pytest.mark.parametrize('kind', ['channel', 'thread', 'thread_uncached'])
def test_manual_update_does_not_render_nsfw_source(setup, kind):
    from tle.cogs._starboard_core import CoreMixin
    _, cog, _, boards, source = setup
    configure_source(cog, boards, source, kind)
    boards[STAR_CHANNEL].fetch_message = AsyncMock()
    asyncio.run(CoreMixin._update_starboard_message(
        cog, GUILD_A, ORIGINAL_MSG, STAR, 4))
    source.fetch_message.assert_not_awaited()
    boards[STAR_CHANNEL].fetch_message.assert_not_awaited()


def test_unknown_thread_parent_cannot_publish(setup):
    _, cog, updates, boards, source = setup
    configure_source(cog, boards, source, 'thread_uncached')
    cog.bot.fetch_channel = AsyncMock(side_effect=lambda channel_id: (
        source if channel_id == SOURCE_CHANNEL else None))
    asyncio.run(cog._handle_reaction_add(_FakePayload(
        GUILD_A, SOURCE_CHANNEL, ORIGINAL_MSG, 'new-user', PILL)))
    assert updates == []
    assert all(not board.sent for board in boards.values())
    source.fetch_message.assert_not_awaited()
