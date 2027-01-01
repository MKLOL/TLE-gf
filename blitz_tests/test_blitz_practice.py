"""Standalone solo aliases, private customization and starting again with a changed main."""
import discord
import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, click, text
from blitz_tests.test_blitz import submit
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import display, judge, rules
from tle.blitz.board import BlitzBoard
from tle.blitz.model import BlitzError
from tle.blitz.setup import PracticeDraft

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize('alias,expected', [('div1', 'D1'), ('+Div1', 'D1'), ('d2', 'D2'), ('+d3', 'D3'),
                                            ('DIV4', 'D4'), ('D1', 'D1'), ('+div4', 'D4')])
async def test_practice_chat_division(monkeypatch, tmp_path, alias, expected):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, f';blitz practice {alias}')
        doc, = cog.store.competitions()
        assert doc['lineup'] == expected
        assert f'Solo practice (Div. {expected[1:]})' in display.challenge_text(doc)
        assert doc['options'] == rules.options(rules.DIVISION_RATINGS[expected], pause=0)
        assert not doc['rated']
        cog.api.query.assert_not_awaited()


async def test_practice_bad_arguments_and_help(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        for invalid in ('div0', '+div5', 'D10', 'div1 d2', 'div1 ++custom', '+custom +custom', 'foo', 'minutes=30'):
            with pytest.raises(commands.BadArgument, match='div1'):
                await harness.invoke(bot, channel, ';blitz practice ' + invalid)
        await harness.invoke(bot, channel, ';help blitz practice')
        help_text = channel.sent[-1][1]['embed'].description
        assert ';blitz practice div2 +custom' in help_text and 'duration, breaks' in help_text
        await harness.invoke(bot, channel, ';blitz help')
        short = channel.sent[-1][1]['embed'].description
        assert len(short) < 450 and 'div1' in short and 'div4' in short
        assert not cog.store.competitions()
        cmd = bot.tree.get_command('blitz').get_command('practice')
        for name in ('practice', 'custom', 'duel'):
            choices = bot.tree.get_command('blitz').get_command(name).get_parameter('division').choices
            assert [(opt.name, opt.value) for opt in choices] == [(f'Div. {i}', f'D{i}') for i in range(1, 5)]
        assert cmd.parameters[1].name == 'custom' and not cmd.parameters[1].required


@pytest.mark.parametrize('mode', ['custom', 'practice'])
@pytest.mark.parametrize('ratings', [[800, 800, 900, 900, 1000, 1100, 1200],
                                     [800, 900, 1000, 1100, 1200, 1300, 1400],
                                     [1000, 1100, 1200, 1300, 1400, 1500, 1600]])
async def test_old_lineups_remain_editable_as_custom(monkeypatch, tmp_path, mode, ratings):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        saved = rules.options(ratings)
        cog.store.save_setup_prefs(1, 3, {'blitz_' + mode: saved})
        opts = {'custom': True} if mode == 'practice' else {}
        panel = (await slash(bot, channel, mode, **opts))['view']
        picker = next(item for item in panel.walk_children() if isinstance(item, discord.ui.Select))
        assert [option.value for option in picker.options] == ['D1', 'D2', 'D3', 'D4', 'Custom']
        assert [option.label for option in picker.options if option.default] == ['Custom lineup']
        for value in ('Beginner', 'Intermediate', 'Advanced', 'D5'):
            with pytest.raises(BlitzError, match='available preset'):
                await panel.choose(click(), 'preset', value)
        assert panel.draft.options == saved
        await panel.choose(click(), 'preset', 'D2')
        choices, selected = panel.draft.presets()
        assert selected == 'D2' and [key for key, *_ in choices] == ['D1', 'D2', 'D3', 'D4']


@pytest.mark.parametrize('args', ['div1 +custom', '+CUSTOM +div1', '+custom D1'])
async def test_solo_editor_and_manual_publish(monkeypatch, tmp_path, args):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz practice ' + args)
        launcher = channel.sent[-1][1]['view']
        assert launcher.children[0].label == 'Customize practice'
        with pytest.raises(BlitzError):
            await launcher.children[0].callback(click(OTHER))
        req = click(people=people)
        await launcher.children[0].callback(req)
        data = req.response.send_message.call_args.kwargs
        assert data['ephemeral']
        panel = data['view']
        draft = panel.draft
        assert isinstance(draft, PracticeDraft)
        assert draft.options == rules.options(rules.DIVISION_RATINGS['D1'], pause=0)
        assert 'Alice' in text(panel) and '40 min' in text(panel) and 'no breaks' in text(panel)
        assert 'Start practice' in str(panel.to_components())
        assert not any(isinstance(item, discord.ui.UserSelect) for item in panel.walk_children())
        await panel.choose(req, 'preset', 'D2')
        assert draft.options == rules.options(rules.DIVISION_RATINGS['D2'], pause=0)
        await panel.act(req, 'reset')
        assert draft.options == rules.options(rules.DIVISION_RATINGS['D1'], pause=0)
        await panel.act(req, 'custom')
        modal = req.response.send_modal.call_args.args[0]
        assert len(modal.children) == 4
        assert (modal.minutes.value, modal.pause.value) == ('40', '0')
        assert 'Tourney scoring' in modal.children[1].text
        assert modal.points.placeholder == '2 3 4 6 8 10 12' and not modal.points.value
        modal.ratings._value = '900 1000 1300'
        modal.points._value = '1 2'
        with pytest.raises(BlitzError, match='Tourney scoring .*`2 3 4`'):
            await modal.on_submit(req)
        modal.points._value = '1 2 3'
        await modal.on_submit(req)
        assert not cog.store.competitions()
        with pytest.raises(BlitzError):
            await panel.act(click(OTHER), 'publish')
        await panel.act(req, 'publish')
        doc, = cog.store.competitions()
        assert doc['practice'] and doc['lineup'] == 'Custom' and not doc['rated']
        assert doc['options'] == rules.options([900, 1000, 1300], [1, 2, 3], pause=0)
        assert doc['state'] == 'queued' and len(doc['entries']) == 1
        assert 'blitz_custom' not in cog.store.setup_prefs(1, 3)
        with pytest.raises(BlitzError):
            await panel.act(req, 'publish')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        game, = cog.store.live()
        assert game.ends_at - game.starts_at == 2400 and len(game.teams) == 1
        assert game.blitz == doc['options']['blitz']
        assert '0/6 pts' in text(BlitzBoard(cog, game))
        another = (await slash(bot, channel, 'practice', custom=True))['view']
        assert another.draft.options == doc['options']
        chosen = (await slash(bot, channel, 'practice', division='D4', custom=True))['view']
        assert chosen.draft.options == rules.options(rules.DIVISION_RATINGS['D4'], pause=0)
        with pytest.raises(BlitzError, match='active game'):
            await chosen.act(click(), 'publish')
        assert len(cog.store.competitions()) == 1


async def test_restart_from_old_practice_after_fix(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await slash(bot, channel, 'practice', division='D4')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        m, = cog.store.live()
        cog.service.accounts.main_lookup = lambda gid, uid: 'Verified'
        cog.api.query.return_value = [dict(handle='Verified', rating=2400)]
        board = BlitzBoard(cog, m)
        assert 'Div. 4' in text(board)
        assert 'End practice' in str(board.to_components())
        row, = [c for c in board.walk_children() if isinstance(c, discord.ui.ActionRow)]
        assert [c.label for c in row.children] == ['Reroll', 'Skip A', 'Solves', 'Rules', 'End practice']
        assert sum(bool(c.url) for c in board.walk_children() if isinstance(c, discord.ui.Button)) == 1
        assert cog.store.get(m.id).handles == ['Alice']
        with pytest.raises(BlitzError):
            await board.act(click(OTHER), 'resign')
        req = click()
        await board.act(req, 'resign')
        assert cog.store.live()
        confirm = req.response.send_message.call_args.kwargs['view']
        await confirm.resign.callback(click())
        old = cog.store.get(m.id)
        assert old.state == 'finished' and old.context['result']['rated'] is False
        board = BlitzBoard(cog, old)
        assert 'New practice' in str(board.to_components())
        req = click()
        await board.act(req, 'practice')
        panel = req.edit_original_response.call_args.kwargs['view']
        assert 'Verified' in text(panel)
        await panel.act(click(), 'publish')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        new, = cog.store.live()
        assert new.handles == ['Verified'] and new.context['lineup'] == 'D2'
        assert new.id != old.id and cog.store.rating(1, 3, 'blitz')['games'] == 0


async def test_practice_custom_follows_tle_and_checks_again_before_start(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz practice +custom')
        launcher = channel.sent[-1][1]['view']
        assert launcher.draft.options == rules.options(rules.DIVISION_RATINGS['D4'], pause=0)
        cog.service.accounts.main_lookup = lambda gid, uid: 'Verified'
        with pytest.raises(BlitzError, match='main handle changed'):
            await launcher.draft.publish(click())
        assert not cog.store.competitions()
        await slash(bot, channel, 'practice', division='D2')
        doc, = cog.store.competitions()
        assert doc['entries'][0]['name'] == 'Verified' and doc['lineup'] == 'D2'


@pytest.mark.parametrize('minutes,pause', [('4', '0'), ('241', '0'), ('40', '301'), ('10', '100'), ('abc', '0')])
async def test_invalid_practice_time_keeps_draft(monkeypatch, tmp_path, minutes, pause):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        panel = (await slash(bot, channel, 'practice', division='D2', custom=True))['view']
        req = click()
        await panel.act(req, 'custom')
        modal = req.response.send_modal.call_args.args[0]
        modal.minutes._value, modal.pause._value = minutes, pause
        with pytest.raises(BlitzError):
            await modal.on_submit(req)
        assert panel.draft.options == rules.options(rules.DIVISION_RATINGS['D2'], pause=0)
        assert not cog.store.competitions()
        assert 'blitz_practice' not in cog.store.setup_prefs(1, 3)


async def test_custom_practice_clock_breaks_and_saved_settings(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        panel = (await slash(bot, channel, 'practice', division='D2', custom=True))['view']
        req = click()
        await panel.act(req, 'custom')
        modal = req.response.send_modal.call_args.args[0]
        modal.ratings._value, modal.points._value = '800 900 1000', '2 4 7'
        modal.minutes._value, modal.pause._value = '12', '15'
        await modal.on_submit(req)
        updated = req.response.edit_message.call_args.kwargs['view']
        assert '12 min with 15s breaks' in text(updated)
        await updated.act(click(), 'publish')
        doc, = cog.store.competitions()
        assert doc['options'] == rules.options([800, 900, 1000], [2, 4, 7], pause=15, minutes=12)
        assert not doc['rated']
        await cog.competition_runtime.tick()
        await cog.service.tick()
        m, = cog.store.live()
        assert m.starts_at == 1000 and m.ends_at == 1720
        card = display.rules(m)
        assert '15s' in card.description and '15s after the bot confirms a solve' in card.fields[0].value

        cog.api.history.return_value = [submit(m, 'Alice', 1007, 1)]
        monkeypatch.setattr('time.time', lambda: 1012)
        await cog.service.tick()
        m = cog.store.get(m.id)
        assert m.next_at == 1027 and not judge.current(m)
        board = BlitzBoard(cog, m)
        assert 'Solved A for 2 pts' in text(board) and '1027:R' in text(board)
        assert 'End practice' in str(board.to_components()) and 'Skip B' not in str(board.to_components())
        monkeypatch.setattr('time.time', lambda: 1026)
        await cog.service.tick()
        assert len(cog.store.get(m.id).tiles) == 1
        monkeypatch.setattr('time.time', lambda: 1027)
        await cog.service.tick()
        m = cog.store.get(m.id)
        assert judge.current(m).available_at == 1027

        monkeypatch.setattr('time.time', lambda: 1029)
        await BlitzBoard(cog, m).act(click(), 'pass-1')
        m = cog.store.get(m.id)
        assert judge.current(m).available_at == 1029 and m.ends_at == 1727
        monkeypatch.setattr('time.time', lambda: 1730)
        await cog.service.tick()
        await cog.competition_runtime.tick()
        done = cog.store.get(m.id)
        assert done.finish_reason == 'time' and done.finished_at == 1727
        assert not done.context['result']['rated']

        saved = (await slash(bot, channel, 'practice', custom=True))['view']
        assert saved.draft.options == doc['options']
        await saved.choose(click(), 'preset', 'D1')
        assert saved.draft.options == rules.options(rules.DIVISION_RATINGS['D1'], pause=15, minutes=12)
        await saved.act(click(), 'reset')
        assert saved.draft.options == doc['options']
        await harness.invoke(bot, channel, ';blitz practice D3')
        active, = cog.store.competitions(states=('queued',))
        assert active['options'] == rules.options(rules.DIVISION_RATINGS['D3'], pause=0)
