"""Only confirm the opponent and settings shown on the clicked menu."""
import discord
import pytest

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD, click
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz.model import BlitzError

pytestmark = pytest.mark.asyncio


async def test_failed_edit_cannot_launch_unseen_practice_division(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        panel = (await slash(bot, channel, 'practice', custom=True, division='D4'))['view']
        failed = click()
        failed.response.edit_message.side_effect = TimeoutError()
        with pytest.raises(TimeoutError):
            await panel.choose(failed, 'preset', 'D1')
        with pytest.raises(BlitzError, match='settings have changed'):
            await panel.act(click(), 'publish')
        assert not cog.store.competitions()
        assert not cog.store.setup_prefs(1, 3)
        retry = click()
        await panel.choose(retry, 'preset', 'D2')
        updated = retry.response.edit_message.await_args.kwargs['view']
        await updated.act(click(), 'publish')
        doc, = cog.store.competitions()
        assert doc['lineup'] == 'D2'


async def test_separate_private_menus_cannot_invite_unseen_opponent(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz duel +custom bob')
        launcher = channel.sent[-1][1]['view']

        async def open_panel():
            request = click(people=people)
            await launcher.launch.callback(request)
            return request.response.send_message.await_args.kwargs['view']

        first, second = await open_panel(), await open_panel()
        assert first.draft.players['opponent'] == OTHER
        changed = click(people=people)
        picker = next(i for i in second.walk_children() if isinstance(i, discord.ui.UserSelect))
        picker._values = [people[THIRD]]
        await picker.callback(changed)
        with pytest.raises(BlitzError, match='settings have changed'):
            await first.act(click(people=people), 'publish')
        assert not cog.store.competitions()
        updated = changed.response.edit_message.await_args.kwargs['view']
        await updated.act(click(people=people), 'publish')
        doc, = cog.store.competitions()
        assert doc['entries'][1]['users'] == [THIRD]


async def test_settings_rechecked_after_defer(monkeypatch, tmp_path):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        panel = (await slash(bot, channel, 'practice', custom=True, division='D4'))['view']
        send = click()

        async def another_edit(**kwargs):
            await panel.choose(click(), 'preset', 'D1')

        send.response.defer.side_effect = another_edit
        with pytest.raises(BlitzError, match='settings have changed'):
            await panel.act(send, 'publish')
        assert not cog.store.competitions()
