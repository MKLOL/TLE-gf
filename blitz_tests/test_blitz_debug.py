"""Exercise moderator-only simulation through both Discord command adapters."""
from types import SimpleNamespace

import pytest
from discord.ext import commands

from blitz_tests import command_harness as harness
from blitz_tests.helpers import button, check, click, command_size, text
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import rules
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio
KEY = (1, 2, 3)


def staff(monkeypatch, role='Moderator'):
    make_message = harness.message

    def message(*args, **kwargs):
        msg = make_message(*args, **kwargs)
        msg.author.roles = [SimpleNamespace(name=role)]
        return msg

    monkeypatch.setattr(harness, 'message', message)


async def test_block_members_on_both_routes_and_aliases(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        for sub in ('debug', 'debug start', 'debug help', 'debug ac red', 'playtest run RRBBRRB', 'debug stop'):
            with pytest.raises(commands.CommandInvokeError, match='Moderator'):
                await harness.invoke(bot, channel, ';blitz ' + sub)
        data = await slash(bot, channel, 'debug start', expect_error=True)
        assert data['ephemeral'] and 'Moderator' in data['embed'].description
        assert not cog.playtests.rows


async def test_private_controls_recheck_staff_roles(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    staff(monkeypatch, 'Admin')
    async with bot:
        await harness.invoke(bot, channel, ';blitz debug start +div3 20')
        row = cog.playtests.get(KEY)
        assert row.match.blitz['ratings'] == rules.DIVISION_RATINGS['D3']
        assert row.match.duration_minutes == 20
        launcher = channel.sent[-1][1]['view']
        with pytest.raises(BlitzError, match='Moderator'):
            await launcher.reopen.callback(click(manager=False))
        with pytest.raises(BlitzError, match='own'):
            await launcher.reopen.callback(click(4))
        req = click()
        await launcher.reopen.callback(req)
        data = req.response.send_message.call_args.kwargs
        panel = data['view']
        check(panel)
        assert data['ephemeral'] and 'Playtest' in text(panel)
        await button(panel, 'Clock').callback(req)
        modal = req.response.send_modal.call_args.args[0]
        for callback in (modal.on_submit, button(panel, 'Blue AC').callback):
            with pytest.raises(BlitzError, match='Moderator'):
                await callback(click(manager=False))
        assert cog.playtests.get(KEY) is row
        await button(panel, 'Blue AC').callback(req)
        assert cog.playtests.get(KEY).match.tiles[0].owner == 'blue'


async def test_play_both_sides_and_leave_real_match_untouched(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    staff(monkeypatch)
    async with bot:
        await harness.invoke(bot, channel, ';blitz practice')
        await cog.competition_runtime.tick()
        await cog.service.tick()
        real, = cog.store.live()
        cog.api.history.reset_mock()
        cog.api.problems.reset_mock()
        root = bot.tree.get_command('blitz')
        assert len(root.commands) <= 25 and command_size(root.to_dict(bot.tree)) < 8000
        choices = root.get_command('debug').get_command('start').get_parameter('division').choices
        assert [o.name for o in choices] == ['Div. 1', 'Div. 2', 'Div. 3', 'Div. 4']
        await harness.invoke(bot, channel, ';blitz debug')
        await harness.invoke(bot, channel, ';blitz debug start div3')
        for op in ('help', 'wa red', 'tle blue', 're red', 'pending blue', 'resolve ac', 'time next', 'ac red'):
            await harness.invoke(bot, channel, ';blitz debug ' + op)
        assert [t.owner for t in cog.playtests.get(KEY).match.tiles] == ['blue', 'red']
        await slash(bot, channel, 'debug undo')
        await slash(bot, channel, 'debug reset')
        for op in ('help', 'log', 'rules'):
            view = (await slash(bot, channel, 'debug board'))['view']
            req = click()
            await view.act(req, op)
            card = req.response.send_message.call_args.kwargs['embed']
            assert 'tourney' not in str(card.to_dict()).lower()
        await slash(bot, channel, 'debug start', division='D4', minutes=25)
        await slash(bot, channel, 'debug ac', side='red')
        assert cog.playtests.get(KEY).match.duration_minutes == 25
        await slash(bot, channel, 'debug reset')
        result = await slash(bot, channel, 'debug run', moves='RRBBRRB')
        assert '23' in text(result['view']) and '22' in text(result['view'])
        assert cog.playtests.get(KEY).match.state == 'finished'
        await slash(bot, channel, 'debug stop')
        assert not cog.playtests.rows and not cog.store.pending_feed()
        assert cog.store.get(real.id) == real and not cog.store.rating(1, 3, 'blitz')['games']
        cog.api.problems.assert_not_awaited()
        cog.api.history.assert_not_awaited()
