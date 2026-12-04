"""Groups must first qualify, then keep their live counts below threshold."""
import asyncio

import pytest

from tests.starboard_fallback_utils import (
    board, GASP, ELEPHANT, MESSAGE, SOURCE, STAR_CHANNEL, PILL_CHANNEL,
)
from tests.starboard_test_utils import GUILD_A, _FakeAttachment
from tle.util.starboard_routing import STAR, PILL


def test_reported_header_hides_two_stars(board):
    h, db = board
    h.react(STAR, [1, 2])
    h.react(GASP, range(1, 6))
    h.react(ELEPHANT, range(1, 8))
    asyncio.run(h.add(GASP, 5))
    post = h.channels[STAR_CHANNEL].sent[0]
    assert post.content == f'{GASP} **5** {ELEPHANT} **7** | {h.message.jump_url}'
    assert db.get_starboard_message_v1(MESSAGE, STAR).star_count == 7


@pytest.mark.parametrize('full_render', [True, False])
@pytest.mark.parametrize('main,fallback,threshold,channel', [
    (STAR, GASP, 3, STAR_CHANNEL), (PILL, '💀', 4, PILL_CHANNEL),
])
def test_symbol_appears_at_threshold_and_remains_below_it(
        board, monkeypatch, full_render, main, fallback, threshold, channel):
    from tle.cogs import _starboard_core
    monkeypatch.setattr(_starboard_core, 'FULL_RE_RENDER', full_render)
    h, db = board
    h.react(fallback, range(10, 10 + threshold))
    h.react(main, range(1, threshold))
    asyncio.run(h.add(fallback, 10))
    post = h.channels[channel].sent[0]
    assert main not in post.content

    h.react(main, range(1, threshold + 1))
    asyncio.run(h.add(main, threshold))
    assert post.content.startswith(f'{main} **{threshold}** {fallback} **{threshold}** |')

    h.react(main, range(1, threshold))
    asyncio.run(h.remove(main, threshold))
    assert post.content == (
        f'{main} **{threshold - 1}** {fallback} **{threshold}** | {h.message.jump_url}')
    assert len(h.channels[channel].sent) == 1
    # Header eligibility does not change distinct-user statistics.
    assert db.get_starboard_message_v1(MESSAGE, main).star_count == threshold * 2 - 1


def test_header_uses_configured_threshold_and_alias_union(board):
    h, db = board
    db.update_starboard_threshold(GUILD_A, STAR, 5)
    db.add_starboard_alias(GUILD_A, '👍', STAR)
    h.react(GASP, range(10, 15))
    h.react(STAR, [1, 2])
    h.react('👍', [2, 3, 4])
    asyncio.run(h.add(GASP, 14))
    post = h.channels[STAR_CHANNEL].sent[0]
    assert STAR not in post.content
    h.react('👍', [2, 3, 4, 5])
    asyncio.run(h.add('👍', 5))
    assert post.content.startswith(f'{STAR} **5** {GASP} **5** |')


@pytest.mark.parametrize('full_render', [True, False])
def test_existing_post_keeps_its_count_below_threshold(
        board, monkeypatch, full_render):
    from tle.cogs import _starboard_core
    monkeypatch.setattr(_starboard_core, 'FULL_RE_RENDER', full_render)
    h, db = board
    h.react(STAR, [1, 2, 3])
    asyncio.run(h.add(STAR, 3))
    post = h.channels[STAR_CHANNEL].sent[0]
    h.react(STAR, [1, 2])
    asyncio.run(h.remove(STAR, 3))
    assert post.content == f'{STAR} **2** | {h.message.jump_url}'
    assert db.get_starboard_message_v1(MESSAGE, STAR).star_count == 2
    h.react(STAR, [1, 2, 3])
    asyncio.run(h.add(STAR, 3))
    assert post.content == f'{STAR} **3** | {h.message.jump_url}'


@pytest.mark.parametrize('emoji,board_channel', [(STAR, STAR_CHANNEL), (PILL, PILL_CHANNEL)])
@pytest.mark.parametrize('new_count', [3, 5])
def test_original_reaction_repairs_legacy_post(board, emoji, board_channel, new_count):
    h, db = board
    h.react(emoji, [1, 2, 3, 4])
    asyncio.run(h.add(emoji, 4))
    post = h.channels[board_channel].sent[0]
    # Older tracked posts had no source channel ID.
    db.conn.execute('UPDATE starboard_message_v1 SET channel_id = NULL '
                    'WHERE original_msg_id = ? AND emoji = ?', (str(MESSAGE), emoji))
    db.conn.commit()

    h.react(emoji, range(1, new_count + 1))
    if new_count == 3:
        asyncio.run(h.remove(emoji, 4))
    else:
        asyncio.run(h.add(emoji, 5))

    assert post.content == f'{emoji} **{new_count}** | {h.message.jump_url}'
    row = db.get_starboard_message_v1(MESSAGE, emoji)
    assert row.star_count == new_count
    assert row.channel_id == str(SOURCE)


def test_video_keeps_author_and_count_after_dropping_below_threshold(board):
    h, _ = board
    h.message.attachments = [_FakeAttachment('clip.mp4', 'https://example.test/clip.mp4')]
    h.react(STAR, [1, 2, 3])
    asyncio.run(h.add(STAR, 3))
    h.react(STAR, [1, 2])
    asyncio.run(h.remove(STAR, 3))
    assert h.channels[STAR_CHANNEL].sent[0].content == (
        f'{STAR} **2** · **{h.message.author.display_name}** | {h.message.jump_url}')


@pytest.mark.parametrize('full_render', [True, False])
@pytest.mark.parametrize('main,fallback,channel,threshold', [
    (PILL, '<:pillfake:12345>', PILL_CHANNEL, 4),
    (STAR, GASP, STAR_CHANNEL, 4),
    (STAR, ELEPHANT, STAR_CHANNEL, 5),
])
def test_each_fallback_only_appears_after_it_has_met_threshold(
        board, monkeypatch, full_render, main, fallback, channel, threshold):
    from tle.cogs import _starboard_core
    monkeypatch.setattr(_starboard_core, 'FULL_RE_RENDER', full_render)
    h, db = board
    db.update_starboard_threshold(GUILD_A, main, threshold)
    h.react(main, range(1, threshold + 1))
    h.react(fallback, [10, 11])
    asyncio.run(h.add(main, threshold))
    post = h.channels[channel].sent[0]
    expected_main = f'{main} **{threshold}** | {h.message.jump_url}'
    assert post.content == expected_main
    # Updating via the fallback itself must not reveal it prematurely.
    asyncio.run(h.add(fallback, 11))
    assert post.content == expected_main
    h.react(fallback, range(10, 10 + threshold))
    asyncio.run(h.add(fallback, 10 + threshold - 1))
    assert post.content == (
        f'{main} **{threshold}** {fallback} **{threshold}** | {h.message.jump_url}')
    h.react(fallback, range(10, 10 + threshold - 1))
    asyncio.run(h.remove(fallback, 10 + threshold - 1))
    assert post.content == (
        f'{main} **{threshold}** {fallback} **{threshold - 1}** | {h.message.jump_url}')
    assert len(h.channels[channel].sent) == 1
    assert db.get_starboard_message_v1(MESSAGE, main).star_count == 2 * threshold - 1


def test_qualifying_fallback_does_not_reveal_other_subthreshold_fallbacks(board):
    h, db = board
    db.update_starboard_threshold(GUILD_A, STAR, 4)
    h.react(GASP, [1, 2, 3, 4])
    h.react(ELEPHANT, [5, 6])
    asyncio.run(h.add(ELEPHANT, 6))
    assert h.channels[STAR_CHANNEL].sent[0].content == f'{GASP} **4** | {h.message.jump_url}'
