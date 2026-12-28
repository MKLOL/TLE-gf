"""Reusable menus for Blitz duels and practice."""
import asyncio

import discord

from .model import BlitzError
from .rules import ACCENT


class SettingSelect(discord.ui.Select):
    def __init__(self, panel, setting, choices, current, *, custom=None):
        """choices: (value, label, description or None). custom: label for a typed-in value."""
        self.panel, self.setting = panel, setting
        values = [str(value) for value, _, _ in choices]
        options = [discord.SelectOption(label=label, value=str(value), description=about,
                                        default=str(value) == str(current))
                   for value, label, about in choices]
        if custom:
            if str(current) not in values:
                options.append(discord.SelectOption(label=custom, value=str(current), default=True))
            options.append(discord.SelectOption(label='Custom…', value='custom', description='Type your own value'))
        super().__init__(options=options, custom_id=f'blitz-setup:{setting}')

    async def callback(self, interaction):
        await self.panel.choose(interaction, self.setting, self.values[0])


class PlayerSelect(discord.ui.UserSelect):
    def __init__(self, panel, key, label):
        self.panel, self.key = panel, key
        uid = panel.draft.players.get(key)
        super().__init__(placeholder=label, min_values=0, max_values=1,
            default_values=[discord.Object(id=uid)] if uid else [], custom_id=f'blitz-setup:{key}')

    async def callback(self, interaction):
        draft = self.panel.draft
        async with draft.lock:
            draft.check(interaction, editing=True)
            member = self.values[0] if self.values else None
            if member and (not isinstance(member, discord.Member) or member.guild.id != draft.guild_id or member.bot):
                raise BlitzError('Choose a human member of this server.')
            uid = member.id if member else None
            if uid and (uid == draft.owner_id or uid in [v for k, v in draft.players.items() if k != self.key]):
                raise BlitzError('Each player can appear in only one seat.')
            draft.players[self.key] = uid
            await self.panel.refresh(interaction)


class SetupButton(discord.ui.Button):
    def __init__(self, panel, action, label, style=discord.ButtonStyle.secondary):
        super().__init__(label=label, style=style, custom_id=f'blitz-setup:{action}')
        self.panel, self.action = panel, action

    async def callback(self, interaction):
        await self.panel.act(interaction, self.action)


def notice(content):
    """A finished setup message; menus use the new layout, so replies must too."""
    view = discord.ui.LayoutView()
    view.add_item(discord.ui.Container(discord.ui.TextDisplay(content), accent_color=ACCENT))
    return view


async def answer_closed_menu(interaction):
    """A menu from before a restart, or past its 15 minutes, says so instead of failing silently."""
    data = interaction.data or {}
    if (interaction.type != discord.InteractionType.component
            or not str(data.get('custom_id', '')).startswith('blitz-setup:')):
        return
    from .setup import has_open_draft
    if has_open_draft(interaction.user.id):
        await asyncio.sleep(2)  # A live menu answers first. Step in only if nothing did.
    if interaction.response.is_done():
        return
    try:
        await interaction.response.edit_message(
            view=notice('This menu has closed.\n-# Run the command again to open a new one.'))
    except discord.HTTPException:
        pass
