"""Fixtures for Discord command routing, UI responses and server-specific player accounts."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
from discord.ext import commands

from tle import constants
from tle.blitz.competition_runtime import CompetitionRuntime
from tle.blitz.simulation.panel import Panel
from tle.blitz.simulation.session import Session, Sessions, settings
from tle.cogs.blitz import Blitz
from tle.util import codeforces_common  # noqa: F401  Load TLE's cache before the API, as in __main__.
from tle.util.discord_common import TleHelp

from . import command_harness as harness
from .command_harness import Channel, fake_api
from .competition_harness import Bot

KEY = (1, 2, 3)

OTHER = 123456789012345678
THIRD = 234567890123456789


def members(monkeypatch):
    original = harness.message
    people = {uid: SimpleNamespace(id=uid, display_name=f'Player{uid}', bot=False,
              roles=[], guild_permissions=discord.Permissions.none()) for uid in (OTHER, THIRD)}
    def message(bot, channel, content, user_id=3):
        value = original(bot, channel, content, user_id)
        for uid in (OTHER, THIRD):
            people[uid] = discord.Member(data={'user': {'id': str(uid), 'username': f'Player{uid}',
                'discriminator': '0', 'avatar': None}, 'roles': [], 'joined_at': None, 'flags': 0},
                guild=value.guild, state=bot._connection)
        value.guild.get_member = people.get
        value.guild.get_member_named = lambda name: next((m for m in people.values() if m.display_name == name), None)
        value.mentions = []
        return value
    monkeypatch.setattr(harness, 'message', message)
    return people


def click(uid=3, *, manager=True, people=None, guild_id=1):
    user = SimpleNamespace(id=uid, bot=False, roles=[], guild_permissions=discord.Permissions(administrator=manager))
    if manager:
        user.roles = [SimpleNamespace(name='Moderator')]
    people = {**(people or {}), uid: user}
    return SimpleNamespace(guild_id=guild_id, channel_id=2, user=user,
        guild=SimpleNamespace(id=guild_id, get_member=people.get, fetch_member=AsyncMock()),
        response=SimpleNamespace(defer=AsyncMock(), edit_message=AsyncMock(), send_message=AsyncMock(),
                                 send_modal=AsyncMock(), is_done=lambda: False),
        followup=SimpleNamespace(send=AsyncMock()), edit_original_response=AsyncMock())


def text(view):
    return '\n'.join(i.content for i in view.walk_children() if isinstance(i, discord.ui.TextDisplay))


def runtime(c, bot=None):
    cog = SimpleNamespace(bot=bot or Bot(), competitions=c, store=c.store, service=c.service)
    result = CompetitionRuntime(cog)
    cog.competition_runtime = result
    return result


def command_size(payload):
    if isinstance(payload, list):
        return sum(command_size(p) for p in payload)
    if isinstance(payload, dict):
        return sum(command_size(v) for k, v in payload.items()
                   if k in ('name', 'description', 'value', 'options', 'choices'))
    return len(str(payload))


def button(view, label):
    found = [i for i in view.walk_children() if isinstance(i, discord.ui.Button) and
             (i.label == label or i.label.split()[0] == label)]
    assert len(found) == 1, label
    return found[0]


def check(view):
    items = list(view.walk_children())
    assert view.total_children_count == len(items) <= 40
    ids = []
    for item in items:
        if isinstance(item, discord.ui.ActionRow):
            assert 1 <= len(item.children) <= 5
        if isinstance(item, discord.ui.Button):
            assert len(item.label) <= 80
            assert item.url is None
            ids.append(item.custom_id)
    assert len(ids) == len(set(ids))
    assert view.content_length() <= 4000
    text = str(view.to_components())
    assert 'Playtest' in text and 'Unrated' in text
    assert 'codeforces.com' not in text and '<t:' not in text and '<@' not in text
    assert 'Send invitation' not in text and 'Resign' not in text
    return text


async def tap(panel, name):
    interaction = click()
    target = button(panel, name)
    assert not target.disabled, name
    await target.callback(interaction)
    result = interaction.response.edit_message.call_args.kwargs['view']
    check(result)
    return result


async def run_modal(panel, value, name='Run moves'):
    interaction = click()
    await button(panel, name).callback(interaction)
    modal = interaction.response.send_modal.call_args.args[0]
    modal.input._value = value
    await modal.on_submit(interaction)
    return interaction.response.edit_message.call_args.kwargs['view']


def make_panel(mode='blitz', **kwargs):
    sessions = Sessions()
    row = Session(KEY, settings(mode, **kwargs))
    sessions.put(row)
    return Panel(sessions, row)


async def make_bot(monkeypatch, tmp_path, cog_type=Blitz):
    monkeypatch.setattr(constants, 'DB_DIR', str(tmp_path))
    monkeypatch.setattr(cog_type, 'cog_load', AsyncMock())
    bot = commands.Bot(command_prefix=';', intents=discord.Intents.default(),
                       help_command=TleHelp(), owner_id=3)
    await bot._async_setup_hook()
    bot._connection.user = SimpleNamespace(id=999)
    channel = Channel()
    monkeypatch.setattr(bot, 'get_channel', lambda channel_id: channel)
    cog = cog_type(bot)
    api = fake_api()
    cog.api = cog.service.api = api
    await bot.add_cog(cog)
    return bot, cog, channel
