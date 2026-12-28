"""Review, confirm and hand off to a durable, single countdown message."""
import asyncio

import discord
import pytest

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click, runtime, text
from blitz_tests.test_standalone_blitz import prepare, review_click, send_review, slash
from tle.blitz import duels, rules
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def test_preview_is_owner_only_and_cancel_has_no_side_effects(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        data = channel.sent[-1][1]
        view, card = data['view'], data['embed']
        assert [b.label for b in view.children] == ['Send invitation', 'Cancel']
        assert 'delete_after' not in data and not data['allowed_mentions'].users
        assert 'Div. 3' in card.title and '2200' in card.description
        assert 'Alice' in card.description and 'Bob' in card.description and '1800' in card.description
        assert '40 min' in card.description and '60s' in card.description
        assert not card.footer.text and '+custom' not in card.description
        assert 'average' in duels.help_card().footer.text
        assert '`;blitz duel @player +div[1–4]` Unrated' in duels.help_card().description
        assert card.image.url == 'attachment://lineup.png' and data['file'].filename == 'lineup.png'
        assert [int(row[1]) for row in card.table.rows] == rules.DIVISION_RATINGS['D3']
        assert '```' not in card.description
        for action in (view.cancel, view.send_invitation):
            with pytest.raises(BlitzError, match='challenger'):
                await action.callback(review_click(people, uid=OTHER))
        req = review_click(people)
        await view.cancel.callback(req)
        req.message.delete.assert_not_awaited()
        req.edit_original_response.assert_awaited_once_with(content='Review cancelled.', view=None)
        with pytest.raises(BlitzError, match='closed'):
            await send_review(channel, people)
        assert not cog.store.competitions() and not cog.competition_runtime.bot.channels[2].messages
        cog.api.problems.assert_not_awaited()


async def test_recheck_before_send_and_only_one_invite(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        accounts = cog.service.accounts
        previous = accounts.main_lookup
        accounts.main_lookup = lambda gid, uid: 'NewUser' if uid == 3 else previous(gid, uid)
        with pytest.raises(BlitzError, match='handle changed'):
            await send_review(channel, people)
        assert not cog.store.competitions()
        accounts.main_lookup = previous
        results = await asyncio.gather(send_review(channel, people), send_review(channel, people),
                                       return_exceptions=True)
        assert sum(isinstance(r, BlitzError) for r in results) == 1
        assert len(cog.store.competitions()) == 1
        invitation, = cog.competition_runtime.bot.channels[2].messages
        assert [u.id for u in invitation.allowed_mentions.users] == [OTHER]
        assert not invitation.allowed_mentions.roles and not invitation.allowed_mentions.everyone
        assert 'Rated Blitz (Div. 3)' in invitation.content and 'average' not in invitation.content


async def test_slash_unrated_rating_and_expiry(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        harness.message(bot, channel, ';blitz')
        cog.api.query.return_value = [dict(handle='Alice'), dict(handle='Bob', rating=3199)]
        data = await slash(bot, channel, 'duel', opponent=people[OTHER])
        assert data['ephemeral'] and 'Div. 4' in data['embed'].title
        assert '1999.5' in data['embed'].description and '800' in data['embed'].description
        data['view'].deadline = 0
        with pytest.raises(BlitzError, match='closed'):
            await send_review(channel, people, ephemeral=True)
        assert not cog.store.competitions()


@pytest.mark.parametrize('args,division', [('bob +div2', 'D2'), ('+div1 bob', 'D1'), ('+d4 bob', 'D4'),
                                            ('bob +Div3', 'D3'), (None, 'D2')])
async def test_picked_division_previews_then_plays_unrated(monkeypatch, tmp_path, args, division):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        if args:
            await harness.invoke(bot, channel, ';blitz duel ' + args)
            data = channel.sent[-1][1]
        else:
            harness.message(bot, channel, ';blitz')  # Populate the guild's Discord members.
            data = await slash(bot, channel, 'duel', division=division, opponent=people[OTHER])
        title = f'Unrated Blitz (Div. {division[1:]})'
        card = data['embed']
        assert card.title == title and 'Alice' in card.description and 'Bob' in card.description
        assert card.footer.text == (f'Omit +div{division[1:]} for a rated duel.' if args else
                                    'Leave the division blank for a rated duel.')
        assert 'Avg.' not in card.description and '+custom' not in str(card.to_dict())
        assert [int(row[1]) for row in card.table.rows] == rules.DIVISION_RATINGS[division]
        assert not cog.store.competitions()
        cog.api.query.assert_not_awaited()
        await send_review(channel, people, ephemeral=not args)
        doc, = cog.store.competitions()
        assert not doc['rated'] and doc['lineup'] == division and doc['expires_at'] == 1300
        assert doc['options'] == rules.options(rules.DIVISION_RATINGS[division])
        messages = cog.competition_runtime.bot.channels[2].messages
        invitation, = messages
        assert title in invitation.content and 'average' not in invitation.content
        req = click(OTHER)
        await invitation.view.act(req, 'lineup')
        detail = req.followup.send.call_args.kwargs['embed']
        assert 'Unrated' in detail.title and 'average' not in detail.description
        await invitation.view.act(click(OTHER), 'accept')
        _, countdown = messages
        assert title in text(countdown.view) and not countdown.content
        await cog.competition_runtime.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert '1015:R' in text(countdown.view)
        monkeypatch.setattr('time.time', lambda: 1016)
        await cog.service.tick()
        game, = cog.store.live()
        assert not game.context['rated'] and game.context['lineup'] == division
        cog.competitions.resign(game, OTHER)
        assert not cog.store.get(game.id).context['result']['rated']
        assert not duels.records(cog.store, 1, 3)
        for uid in (3, OTHER):
            assert cog.store.rating(1, uid, 'blitz')['games'] == 0


async def test_custom_division_is_explicit_and_always_unrated(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        for args in ('duel bob +custom +div2', 'duel +div2 bob +custom', '+custom +DIV2 bob'):
            await harness.invoke(bot, channel, ';blitz ' + args)
            draft = channel.sent[-1][1]['view'].draft
            assert not draft.rated and draft.options == rules.options(rules.DIVISION_RATINGS['D2'])
        draft = (await slash(bot, channel, 'duel', custom=True, division='D1', opponent=people[OTHER]))['view'].draft
        assert not draft.rated and draft.options == rules.options(rules.DIVISION_RATINGS['D1'])
        assert not cog.store.competitions()
        await draft.publish(click(people=people))
        doc, = cog.store.competitions()
        assert not doc['rated']
        invitation, = cog.competition_runtime.bot.channels[2].messages
        await invitation.view.act(click(OTHER), 'accept')
        _, countdown = cog.competition_runtime.bot.channels[2].messages
        assert 'Unrated' in text(countdown.view) and 'Finding problems' in text(countdown.view)
        assert [u.id for u in countdown.allowed_mentions.users] == [3, OTHER]


async def test_button_to_selection_countdown_and_live_board(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        run = cog.competition_runtime
        await send_review(channel, people)
        parent = run.bot.channels[2]
        invitation, = parent.messages
        with pytest.raises(BlitzError, match='tagged'):
            await invitation.view.act(click(THIRD), 'accept')
        with pytest.raises(BlitzError, match='already joined'):
            await invitation.view.act(click(), 'accept')
        assert len(parent.messages) == 1 and not cog.store.live()
        old_view = invitation.view
        await old_view.children[0].callback(click(OTHER))
        with pytest.raises(BlitzError, match='no longer open'):
            await old_view.act(click(OTHER), 'accept')
        original, countdown = parent.messages
        assert original is invitation and original.view is None
        assert 'Accepted' in original.content and countdown.jump_url in original.content
        assert countdown.id != invitation.id
        assert not countdown.content and not countdown.embeds
        assert all(f'<@{uid}>' in text(countdown.view) for uid in (3, OTHER))
        assert 'Finding problems…' in text(countdown.view) and 'Starting' not in text(countdown.view)
        assert [u.id for u in countdown.allowed_mentions.users] == [3, OTHER]
        assert not countdown.allowed_mentions.everyone and not countdown.allowed_mentions.roles
        await run.tick()
        game, = cog.store.live()
        assert game.channel_id == countdown.id
        await cog.publish_pending()
        assert 'Finding problems…' in text(countdown.view)
        cog.api.problems.assert_not_awaited()
        default_pool = cog.api.problems.return_value

        async def slow_selection():
            assert 'Finding problems' in text(countdown.view)
            assert not cog.store.get(game.id).tiles
            monkeypatch.setattr('time.time', lambda: 1021)
            return default_pool

        cog.api.problems.side_effect = slow_selection
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        ready = cog.store.get(game.id)
        assert ready.scheduled_at == 1036 and not ready.tiles and ready.reserve
        assert not ready.starts_at and not ready.ends_at
        assert 'Starting <t:1036:R>' in text(countdown.view)
        assert all(p.url not in str(countdown.view.to_components()) for p in ready.reserve)
        monkeypatch.setattr('time.time', lambda: 1035)
        await cog.restore_boards()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert not cog.store.get(game.id).tiles and '1036:R' in text(countdown.view)
        monkeypatch.setattr('time.time', lambda: 1036)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        saved = cog.store.get(game.id)
        cog.api.problems.assert_awaited_once()
        assert saved.starts_at == 1036 and saved.ends_at == 1036 + 2400
        assert saved.tiles[0].problem.url in text(countdown.view)
        assert all(p.url not in text(countdown.view) for p in saved.reserve)
        assert len(parent.messages) == 2 and run.bot.thread_creates == 1


@pytest.mark.parametrize('phase', ['invite', 'countdown'])
async def test_retry_after_uncertain_discord_send_never_double_pings(monkeypatch, tmp_path, phase):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        run = cog.competition_runtime
        parent = run.bot.channels[2]
        if phase == 'invite':
            run.bot.crash_after_send = True
            with pytest.raises(RuntimeError, match='crash after'):
                await send_review(channel, people)
        await send_review(channel, people)
        invitation, = parent.messages
        if phase == 'countdown':
            run.bot.crash_after_send = True
            request = click(OTHER)
            await invitation.view.act(request, 'accept')
            reply = request.followup.send.await_args
            assert reply.kwargs['ephemeral'] and reply.args[0].startswith('Accepted.')
            assert 'pending' in reply.args[0]
            queued, = cog.store.pending_competitions()
            assert queued['state'] == 'queued' and queued['message_id'] is None
            assert len(parent.messages) == 2
        else:
            await invitation.view.act(click(OTHER), 'accept')
        restored = runtime(cog.competitions, run.bot)
        await restored.tick()
        await restored.tick()
        _, countdown = parent.messages
        assert parent.bot.message_id == 102 and parent.bot.thread_creates == 1
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        game, = cog.store.live()
        assert game.channel_id == countdown.id and game.scheduled_at == 1015
        assert not cog.store.pending_competitions()


async def test_selection_retry_and_failed_countdown_edit_do_not_spend_time(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        await send_review(channel, people)
        parent = cog.competition_runtime.bot.channels[2]
        await parent.messages[0].view.act(click(OTHER), 'accept')
        _, board = parent.messages
        await cog.competition_runtime.tick()
        cog.api.problems.side_effect = [BlitzError('Retrying Codeforces'), cog.api.problems.return_value]
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        await cog.publish_pending()
        assert 'Starting' not in text(board.view) and 'Retrying Codeforces' in text(board.view)
        monkeypatch.setattr('time.time', lambda: 1031)
        await cog.service.tick()
        ready, = cog.store.live()
        assert ready.reserve and not ready.last_error
        with monkeypatch.context() as patch:
            async def fail(**kwargs):
                raise RuntimeError('Discord unavailable')
            patch.setattr(board, 'edit', fail)
            with pytest.raises(RuntimeError, match='Discord unavailable'):
                await cog.publish(ready)
        monkeypatch.setattr('time.time', lambda: 1071)
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        assert not cog.store.get(ready.id).tiles
        await cog.publish_pending()
        assert 'Starting <t:1086:R>' in text(board.view)
        assert cog.api.problems.await_count == 2 and cog.store.get(ready.id).reserve == ready.reserve


async def test_timer_opens_first_problem_without_waiting_for_poll(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel bob')
        await send_review(channel, people)
        parent = cog.competition_runtime.bot.channels[2]
        await parent.messages[0].view.act(click(OTHER), 'accept')
        await cog.competition_runtime.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        ready, = cog.store.live()
        assert ready.scheduled_at == 1015
        monkeypatch.setattr('time.time', lambda: 1015)
        await asyncio.wait_for(cog._countdowns[ready.id], timeout=2)
        saved = cog.store.get(ready.id)
        assert saved.starts_at == 1015 and saved.ends_at == 3415
        assert len(saved.tiles) == 1 and saved.tiles[0].problem.url in text(parent.messages[-1].view)
        assert not cog._countdowns and not cog.service.start_prepared(saved, 1016)
        cog.api.problems.assert_awaited_once()


async def test_prefix_replies_stay_in_chat_after_timeout_and_send(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        for cmd in ('help', 'rating', 'stats', 'leaderboard', 'rules', 'duel bob', 'practice +custom'):
            await harness.invoke(bot, channel, f';blitz {cmd}')
            data = channel.sent[-1][1]
            assert 'delete_after' not in data
            if cmd in ('duel bob', 'practice +custom'):
                channel.board.edit.reset_mock()
                await data['view'].on_timeout()
                assert channel.board.edit.await_args.kwargs['view'] is None
        await harness.invoke(bot, channel, ';blitz duel bob')
        req = await send_review(channel, people)
        req.message.delete.assert_not_awaited()
        link = cog.competition_runtime.bot.channels[2].messages[0].jump_url
        req.edit_original_response.assert_awaited_once_with(content=f'[View invitation]({link})', view=None)


@pytest.mark.parametrize('args', ['+unrated bob', 'bob +UNRATED', None])
async def test_unrated_keeps_the_standard_lineup_and_skips_elo(monkeypatch, tmp_path, args):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        if args:
            await harness.invoke(bot, channel, ';blitz duel ' + args)
            data = channel.sent[-1][1]
        else:
            harness.message(bot, channel, ';blitz')
            data = await slash(bot, channel, 'duel', opponent=people[OTHER], unrated=True)
        assert data['embed'].title == 'Unrated Blitz (Div. 3)'
        assert 'Avg. 2200' in data['embed'].description and not data['embed'].footer.text
        assert not cog.store.competitions()
        await send_review(channel, people, ephemeral=args is None)
        doc, = cog.store.competitions()
        assert not doc['rated'] and doc['standard_blitz'] and doc['lineup'] == 'D3'
        assert doc['options'] == rules.options(rules.DIVISION_RATINGS['D3'])
        run = cog.competition_runtime
        invitation, = run.bot.channels[2].messages
        assert 'Unrated Blitz (Div. 3)' in invitation.content
        await invitation.view.act(click(OTHER), 'accept')
        await run.tick()
        await cog.service.tick(on_blitz_update=cog.publish_pending)
        monkeypatch.setattr('time.time', lambda: 1016)
        await cog.service.tick()
        game, = cog.store.live()
        assert not game.context['rated']
        cog.competitions.resign(game, OTHER)
        for uid in (3, OTHER):
            assert cog.store.rating(1, uid, 'blitz')['games'] == 0


async def test_unrated_picker_edits_into_review_without_sending(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel +unrated')
        picker = channel.sent[-1][1]['view']
        assert isinstance(picker.choose, discord.ui.UserSelect)
        assert not cog.store.competitions()
        with pytest.raises(BlitzError, match='challenger'):
            await picker.choose.callback(click(OTHER))
        req = click(people=people)
        picker.choose._values = [req.user]
        with pytest.raises(BlitzError, match='another player'):
            await picker.choose.callback(req)
        picker.choose._values = [people[OTHER]]
        await picker.choose.callback(req)
        data = req.edit_original_response.await_args.kwargs
        assert data['embed'].title == 'Unrated Blitz (Div. 3)'
        assert data['attachments'][0].filename == 'lineup.png'
        assert picker.is_finished() and not cog.store.competitions()
        await data['view'].send_invitation.callback(review_click(people))
        doc, = cog.store.competitions()
        assert not doc['rated'] and doc['lineup'] == 'D3'
        assert doc['entries'][1]['users'] == [OTHER]
