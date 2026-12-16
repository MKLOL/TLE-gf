"""One-number reporting, confirmation buttons and LLM token standings."""

import asyncio
import datetime as dt
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import discord
import pytest
from discord.ext import commands

from tle.cogs import _llmtokens_standings as standings
from tle.cogs import llmtokens, meta
from tle.util.db.user_db_conn import DummyUserDbConn, UserDbConn


TODAY = dt.date(2026, 12, 16)


def _member(user_id, name='Ada', bot=False):
    return SimpleNamespace(id=user_id, display_name=name, bot=bot)


@pytest.fixture
def env(monkeypatch):
    db = UserDbConn(':memory:')
    db.set_guild_config(1, 'llmtokens', '1')
    monkeypatch.setattr(llmtokens.cf_common, 'user_db', db)
    monkeypatch.setattr(llmtokens.discord_common, 'embed_alert', lambda text: text)
    render = Mock(return_value='image')
    monkeypatch.setattr(standings, '_get_standings_table_image', render)
    members = {1: _member(1), 2: _member(2, 'Minh'), 3: _member(3, 'Sora')}
    guild = SimpleNamespace(id=1, get_member=members.get)
    ctx = SimpleNamespace(guild=guild, author=members[1], send=AsyncMock())
    interaction = SimpleNamespace(
        guild=guild, guild_id=guild.id, user=ctx.author, id=71, channel_id=135, client=None,
        response=SimpleNamespace(defer=AsyncMock(), send_message=AsyncMock(), edit_message=AsyncMock()),
        followup=SimpleNamespace(send=AsyncMock()))
    yield SimpleNamespace(db=db, members=members, cog=llmtokens.LLMTokens(), ctx=ctx,
                          interaction=interaction, render=render)
    db.close()


def prefix(env, command='llmtokens', *args, **kwargs):
    env.ctx.send.reset_mock()
    callback = getattr(env.cog, command).callback
    asyncio.run(callback(env.cog, env.ctx, *args, **kwargs))
    env.ctx.send.assert_awaited_once()
    return env.ctx.send.call_args


def slash(env, command, **kwargs):
    interaction = env.interaction
    interaction.response.defer.reset_mock()
    interaction.followup.send.reset_mock()
    asyncio.run(getattr(env.cog, 'slash_' + command)(interaction, **kwargs))
    interaction.response.defer.assert_awaited_once_with(ephemeral=command in ('report', 'forget'))
    interaction.followup.send.assert_awaited_once()
    return interaction.followup.send.call_args


def click(env, preview, agent='codex', *, rejected=False):
    response = env.interaction.response
    response.edit_message.reset_mock()
    response.send_message.reset_mock()
    view = preview.kwargs['view']
    button, = [button for button in view.children if button.agent == agent]
    asyncio.run(button.callback(env.interaction))
    if rejected:
        response.edit_message.assert_not_awaited()
        response.send_message.assert_awaited_once()
        assert response.send_message.call_args.kwargs['ephemeral']
        return response.send_message.call_args.args[0]
    response.send_message.assert_not_awaited()
    response.edit_message.assert_awaited_once()
    assert response.edit_message.call_args.kwargs['view'] is None
    return response.edit_message.call_args.kwargs['content']


def test_short_instructions_show_the_exact_counter_and_how_to_update(env):
    assert 'llmtokens' in meta._KNOWN_FEATURES
    assert env.cog.llmtokens_slash.name == env.cog.llmtokens.name == 'llmtokens'
    assert env.cog.llmtokens.all_commands['ranklist'] is env.cog.ratings
    assert env.cog.llmtokens.all_commands['leaderboard'] is env.cog.ratings
    text = prefix(env).args[0]
    assert len(text) < 280
    assert text == env.cog.llmtokens.extras['compact_help']
    assert ';llmtokens 12.3B' in text and ';llmtokens ratings' in text and 'update' in text
    assert '/usage' in text and 'Lifetime tokens' in text
    assert '/stats' in text and 'All time' in text and 'Total tokens' in text
    assert 'Gemini' in text and 'across sessions' in text
    assert 'Other' in text and 'remaining agents combined' in text
    assert 'Lifetime tokens' in prefix(env, 'codex').args[0]
    assert 'Total tokens' in prefix(env, 'claude').args[0]
    assert 'across sessions' in prefix(env, 'gemini').args[0]
    assert 'combined' in prefix(env, 'other').args[0]
    assert env.db.get_agent_standings(1) == []


def test_one_number_waits_for_matching_button_before_saving(env):
    preview = prefix(env, total='12.3B')
    assert '12,300,000,000 tokens' in preview.args[0]
    assert 'leaderboard' in preview.args[0]
    assert [b.label for b in preview.kwargs['view'].children] == [
        'Save Codex', 'Save Claude Code', 'Save Gemini', 'Save Other', 'Cancel']
    assert env.db.get_agent_standings(1) == []
    assert 'Saved' in click(env, preview)
    assert env.db.get_agent_usage(1, 1) == {'codex': 12_300_000_000}
    assert not env.cog._pending
    assert 'closed' in click(env, preview, 'claude', rejected=True)
    assert env.db.get_agent_usage(1, 1) == {'codex': 12_300_000_000}


def test_selecting_claude_and_confirming_subsequent_corrections(env):
    click(env, prefix(env, total='Total tokens: 650M'), 'claude')
    click(env, prefix(env, 'codex', total='1.5B'))
    for total in ('650M', '706.5M', '706.5M'):
        click(env, prefix(env, total=total), 'claude')
    row, = env.db.get_agent_standings(1)
    assert row.total == 2_206_500_000
    preview = prefix(env, 'claude', total='705M')
    assert 'was 706,500,000' in preview.args[0]
    lower, cancel = preview.kwargs['view'].children
    assert lower.label == 'Lower Claude Code total' and lower.style == discord.ButtonStyle.danger
    assert cancel.label == 'Cancel'
    click(env, preview, 'claude')
    assert env.db.get_agent_usage(1, 1) == {'codex': 1_500_000_000, 'claude': 705_000_000}


@pytest.mark.parametrize('agent', ['gemini', 'other'])
def test_new_buttons_update_one_total_and_show_combined_receipt(env, agent):
    env.db.save_agent_usage(1, 1, {'codex': 100, 'claude': 200}, TODAY)
    other = 'gemini' if agent == 'other' else 'other'
    click(env, prefix(env, total='1M'), other)
    preview = slash(env, 'report', total='1.5B')
    assert env.db.get_agent_usage(1, 1) == {'codex': 100, 'claude': 200, other: 1_000_000}
    reply = click(env, preview, agent)
    assert f'for {agent.capitalize()}' in reply
    assert '1,501,000,300' in reply
    again = prefix(env, agent, total='1.5B')
    assert [b.agent for b in again.kwargs['view'].children] == [agent, None]
    click(env, again, agent)
    assert env.db.get_agent_standings(1)[0].total == 1_501_000_300
    lower = prefix(env, total='2M')
    (button,) = [b for b in lower.kwargs['view'].children if b.agent == agent]
    assert button.style == discord.ButtonStyle.danger
    click(env, lower, agent)
    assert env.db.get_agent_usage(1, 1) == {
        'codex': 100, 'claude': 200, other: 1_000_000, agent: 2_000_000}
    assert '3,000,300' in prefix(env, 'rating').kwargs['embed'].description
    assert 'Removed' in slash(env, 'forget', agent=agent).args[0]
    assert env.db.get_agent_usage(1, 1) == {'codex': 100, 'claude': 200, other: 1_000_000}
    assert 'Removed' in prefix(env, 'remove', env.members[1], other).args[0]
    assert env.db.get_agent_usage(1, 1) == {'codex': 100, 'claude': 200}


def test_exact_preview_for_close_values(env):
    preview = prefix(env, total='101,000,123')
    assert '101,000,123 tokens' in preview.args[0] and '101M' not in preview.args[0]


def test_small_numbers_flag_possible_missing_unit_without_guessing(env):
    preview = prefix(env, total='12')
    assert '12 tokens' in preview.args[0] and 'missing K, M, B or T' in preview.args[0]
    assert not env.db.get_agent_standings(1)
    click(env, preview)
    assert env.db.get_agent_usage(1, 1) == {'codex': 12}
    assert '1 token**' in prefix(env, total='1').args[0]


def test_slash_report_is_private_and_shows_server_visibility_before_save(env):
    env.interaction.user = env.members[2]
    preview = slash(env, 'report', total='1.25M')
    assert 'leaderboard' in preview.args[0]
    assert env.db.get_agent_standings(1) == []
    assert 'Saved' in click(env, preview, 'claude')
    assert env.db.get_agent_usage(1, 2) == {'claude': 1_250_000}
    assert not env.db.get_agent_usage(1, 1) and not env.db.get_agent_standings(2)
    query = prefix(env, 'rating', env.members[2]).kwargs['embed']
    assert query.title.startswith('Minh')
    assert '#1 of 1' in query.description and '1,250,000' in query.description
    assert slash(env, 'rating').kwargs['embed'].to_dict() == query.to_dict()


@pytest.mark.parametrize('total', [
    '100%', '35% left', '12.3', 'stuff', '$5', '20B 4B', '0', 'Peak tokens 5B',
    'Session: 4M', 'Daily 120M', '1/3', '7h', '2026-01-02', 'llm secret text',
])
def test_bad_input_never_offers_save_and_points_to_source(env, total):
    for receipt in (prefix(env, total=total), slash(env, 'report', total=total)):
        assert 'view' not in receipt.kwargs
        error = receipt.kwargs['embed']
        assert 'Lifetime tokens' in error and 'All time' in error
        assert 'secret' not in error
    assert not env.cog._pending
    assert not env.db.get_agent_standings(1)


def test_only_the_author_in_this_guild_can_confirm_or_cancel(env):
    preview = prefix(env, total='1B')
    env.interaction.user = env.members[3]
    click(env, preview, rejected=True)
    click(env, preview, None, rejected=True)
    env.interaction.user = env.members[1]
    env.interaction.guild_id = 2
    click(env, preview, rejected=True)
    assert not env.db.get_agent_standings(1)
    env.interaction.guild_id = 1
    assert 'Saved' in click(env, preview)


def test_cancel_new_preview_and_timeout_leave_old_value_intact(env):
    click(env, prefix(env, total='2B'))
    stale = prefix(env, total='2T')
    newer = slash(env, 'report', total='2.5B')
    assert 'expired' in click(env, stale)
    assert 'Cancelled' in click(env, newer, None)
    timed = prefix(env, total='25B')
    timed.kwargs['view'].expires = 0
    assert 'expired' in click(env, timed)
    view = prefix(env, total='25B').kwargs['view']
    asyncio.run(view.on_timeout())
    view.message.edit.assert_awaited_once()
    assert view.message.edit.call_args.kwargs['view'] is None
    assert not env.cog._pending
    assert env.db.get_agent_usage(1, 1) == {'codex': 2_000_000_000}


def test_forgetting_while_preview_open_cannot_restore_data(env):
    click(env, prefix(env, total='25M'))
    preview = prefix(env, total='26M')
    assert 'Removed' in slash(env, 'forget').args[0]
    assert 'expired' in click(env, preview)
    assert not env.db.get_agent_standings(1)
    empty = prefix(env, total='30M')
    prefix(env, 'remove', env.members[1])
    assert 'expired' in click(env, empty)
    assert not env.db.get_agent_standings(1)


def test_cog_unload_closes_outstanding_previews(env):
    preview = prefix(env, total='1B')
    env.cog.cog_unload()
    assert not env.cog._pending
    assert 'closed' in click(env, preview, rejected=True)
    assert not env.db.get_agent_standings(1)


def test_flag_rechecked_at_confirmation_and_forgetting_works_while_disabled(env):
    click(env, prefix(env, total='30K'))
    preview = prefix(env, total='2B')
    env.db.delete_guild_config(1, 'llmtokens')
    assert 'enable llmtokens' in click(env, preview)
    assert 'enable llmtokens' in slash(env, 'report', total='999B').kwargs['embed']
    assert 'enable llmtokens' in prefix(env, 'ratings').kwargs['embed']
    assert env.db.get_agent_usage(1, 1) == {'codex': 30000}
    assert 'Removed' in slash(env, 'forget').args[0]
    assert not env.db.get_agent_standings(1)


def test_send_failure_frees_preview(env):
    env.ctx.send.side_effect = discord.HTTPException('failed')
    with pytest.raises(discord.HTTPException):
        prefix(env, total='30K')
    assert not env.cog._pending
    assert not env.db.get_agent_standings(1)


def test_no_database_or_dm_or_bot_submission(env):
    env.ctx.author.bot = True
    assert 'Only members' in prefix(env, total='30K').kwargs['embed']
    assert not env.db.get_agent_standings(1)
    env.ctx.guild = None
    assert 'server' in prefix(env, 'ratings').kwargs['embed']
    for db in (None, DummyUserDbConn()):
        # The env fixture already restores this attribute. Older pytest versions
        # probe __class__ on setattr, which the disabled database disallows.
        llmtokens.cf_common.user_db = db
        assert 'unavailable' in slash(env, 'ratings').kwargs['embed']


def test_forgetting_one_agent_or_one_member_only(env):
    env.db.save_agent_usage(1, 1, {'codex': 25_000, 'claude': 50_000}, TODAY)
    env.db.save_agent_usage(1, 2, {'codex': 5_000}, TODAY)
    assert 'Choose' in prefix(env, 'forget', 'invalid').kwargs['embed']
    assert 'Removed' in prefix(env, 'forget', 'Codex').args[0]
    assert [r.total for r in env.db.get_agent_standings(1)] == [50_000, 5_000]
    prefix(env, 'remove', env.members[2])
    assert [r.user_id for r in env.db.get_agent_standings(1)] == ['1']
    assert 'Removed' in prefix(env, 'forget').args[0]
    assert not env.db.get_agent_standings(1)


def test_single_agent_boards_prefix_and_slash(env):
    click(env, prefix(env, total='2B'))
    click(env, prefix(env, total='300M'), 'claude')
    assert prefix(env, 'ratings', '+codex').kwargs['file'] == 'image'
    args, kwargs = env.render.call_args
    assert args[0][0][:3] == [1, 'Ada', '2B']
    assert 'Codex' in kwargs['title']
    assert kwargs['header'] == ['#', 'Name', 'Total', 'Updated']
    assert slash(env, 'ratings', agent='codex').kwargs['file'] == 'image'
    assert env.render.call_args == (args, kwargs)


def test_all_four_standings_columns_filters_and_member_summary(env):
    for who, counts in [(1, {'codex': 20, 'claude': 30, 'gemini': 40, 'other': 10}),
                        (2, {'other': 50}), (3, {'gemini': 50})]:
        env.db.save_agent_usage(1, who, counts, TODAY)
    prefix(env, 'ratings')
    assert env.render.call_args.args[0] == [
        [1, 'Ada', '100', '20', '30', '40', '10', TODAY.isoformat()],
        [2, 'Minh', '50', '—', '—', '—', '50', TODAY.isoformat()],
        [2, 'Sora', '50', '—', '—', '50', '—', TODAY.isoformat()]]
    fields = prefix(env, 'rating').kwargs['embed'].to_dict()['fields']
    assert {field['name']: field['value'] for field in fields} == {
        'Codex': '20', 'Claude Code': '30', 'Gemini': '40', 'Other': '10'}
    for agent, first in [('gemini', 'Sora'), ('other', 'Minh')]:
        prefix(env, 'ratings', '+' + agent)
        args, kwargs = env.render.call_args
        assert [row[1] for row in args[0]] == [first, 'Ada']
        assert agent.capitalize() in kwargs['title']
        slash(env, 'ratings', agent=agent)
        assert env.render.call_args == (args, kwargs)


def test_ties_departed_users_bots_and_pages(env, monkeypatch):
    env.members[4] = _member(4, 'Bot', bot=True)
    for user, total in [(1, 100), (2, 100), (3, 80), (4, 400), (5, 500)]:
        env.db.save_agent_usage(1, user, {'claude': total}, TODAY)
    monkeypatch.setattr(standings, '_AKARI_IMAGE_MAX_ROWS', 1)
    for page, rank in [(1, 1), (2, 1), (3, 3)]:
        prefix(env, 'ratings', str(page))
        args, kwargs = env.render.call_args
        assert args[0][0][:2] == [rank, env.members[page].display_name]
        assert kwargs['header'] == [
            '#', 'Name', 'Total', 'Codex', 'Claude', 'Gemini', 'Other', 'Updated']
        assert f'Page {page}/3' in kwargs['footer']
        assert 'Self-reported' in kwargs['footer']
        assert ';llmtokens' in kwargs['footer']
        assert 'Lifetime tokens' in kwargs['title']
        assert kwargs['filename'] == 'llmtokens-ratings.png'
        assert kwargs['flexible_cols'] == (1,)
    assert '#3 of 3' in prefix(env, 'rating', env.members[3]).kwargs['embed'].description
    assert 'page' in prefix(env, 'ratings', '0').kwargs['embed']
    assert 'page' in slash(env, 'ratings', page=4).kwargs['embed']


def test_rounding_does_not_make_close_scores_look_tied(env):
    env.db.save_agent_usage(1, 1, {'claude': 200_000_001}, TODAY)
    env.db.save_agent_usage(1, 2, {'claude': 200_000_000}, TODAY)
    prefix(env, 'ratings')
    rows = env.render.call_args.args[0]
    assert [row[2] for row in rows] == ['200,000,001', '200,000,000']


@pytest.mark.parametrize('args', [
    ('+active',), ('+weekly',), ('+codex', '+claude'), ('1', '2'), ('-1',),
])
def test_bad_filters_fail_clearly(env, args):
    with pytest.raises(commands.BadArgument, match='llmtokens ratings'):
        prefix(env, 'ratings', *args)
    env.render.assert_not_called()
