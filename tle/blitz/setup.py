"""Private Blitz builder. No invitation or contestant exists until the host confirms."""
import asyncio
import time
import weakref
from copy import deepcopy

import discord

from tle.blitz.model import BlitzError
from tle.blitz.setup_view import PlayerSelect, SettingSelect, SetupButton, notice

from . import rules, tables
from .feed import clean
from .season import division_label
from .standings import add_table, deliver

OPEN = weakref.WeakSet()  # Drafts in this process, so clicks on dead menus can be told apart.


def has_open_draft(user_id):
    return any(d.owner_id == user_id and not d.closed and time.monotonic() < d.expires_at for d in list(OPEN))


class BlitzDraft:
    publish_label = 'Send invitation'

    def __init__(self, cog, guild_id, channel_id, owner_id, *, opponent=None, division=None):
        self.cog, self.guild_id, self.channel_id, self.owner_id = cog, guild_id, channel_id, owner_id
        self.kind = 'solo'
        self.players = {'opponent': opponent}
        self.rated = False
        prefs = cog.store.setup_prefs(guild_id, owner_id)
        saved = None if division else prefs.get('blitz_custom')
        self.initial = saved or rules.options(rules.DIVISION_RATINGS[division or 'D4'])
        self.options = deepcopy(self.initial)
        self.lock, self.code, self.closed = asyncio.Lock(), None, False
        self.expires_at = time.monotonic() + 900
        OPEN.add(self)
        self.validate()

    def presets(self):
        choices = []
        selected = rules.preset_name(self.options['blitz'])
        for key in rules.DIVISIONS:
            levels = rules.DIVISION_RATINGS[key]
            name = division_label(key)
            choices.append((key, f'{name} ({levels[0]}–{levels[-1]})', ' · '.join(map(str, levels))))
        if selected == 'Custom':
            choices.append(('Custom', 'Custom lineup', 'Edit duration, breaks, ratings and points'))
        return choices, selected

    def validate(self, options=None):
        o = options or self.options
        rules.validate(o['blitz'], o['duration_minutes'])

    def remember(self):
        store = self.cog.store
        prefs = store.setup_prefs(self.guild_id, self.owner_id)
        prefs['blitz_custom'] = self.options
        store.save_setup_prefs(self.guild_id, self.owner_id, prefs)

    async def validate_players(self, interaction):
        ids = [self.owner_id] + [uid for uid in self.players.values() if uid]
        if len(ids) != len(set(ids)):
            raise BlitzError('Each player can appear in only one seat.')
        for uid in ids:
            member = interaction.guild.get_member(uid)
            if member is None:
                try:
                    member = await interaction.guild.fetch_member(uid)
                except discord.NotFound as exc:
                    raise BlitzError('A selected player has left the server. Choose another player.') from exc
            if member.bot:
                raise BlitzError('Players must be human server members.')
        from .duels import check_channel, check_players
        check_channel(self.guild_id, self.channel_id)
        check_players(self.cog.competitions, self.guild_id, ids)

    def reset(self):
        self.options = deepcopy(self.initial)

    def check(self, interaction, *, editing=False, displayed=None):
        if interaction.guild_id != self.guild_id or interaction.user.id != self.owner_id:
            command = '/blitz practice' if self.kind == 'practice' else '/blitz custom'
            raise BlitzError(f'This setup belongs to another player. Run {command} to open your own menu.')
        if self.closed or time.monotonic() >= self.expires_at:
            raise BlitzError('This setup is closed or expired. Run the command again for a new menu.')
        if editing and self.code:
            raise BlitzError(f'This setup already created {self.code}. Press {self.publish_label} again to open it.')
        if displayed is not None and displayed != (self.options, self.players):
            raise BlitzError('These settings have changed. Reopen the setup and review it before confirming.')

    async def publish(self, interaction, *, displayed=None):
        self.check(interaction)
        await interaction.response.defer(ephemeral=True)
        async with self.lock:
            self.check(interaction, displayed=displayed)
            self.validate()
            async with self.cog.competitions.lock(self.guild_id):
                if self.code:
                    doc = self.cog.competitions.open_invitation(self.guild_id, self.code)
                else:
                    await self.validate_players(interaction)
                    args = (self.guild_id, self.channel_id, self.owner_id)
                    doc = self.cog.competitions.invite(*args, opponent=self.players.get('opponent'),
                        rated=False, **self.options)
                    self.code = doc['id']  # A retry reuses this saved document after Discord delivery failure.
                message = await self.cog.competition_runtime.announce(doc)
            text = f'### Invitation sent\n[Open it]({message.jump_url}). Players confirm there.'
            await interaction.edit_original_response(view=notice(text), attachments=[])
            self.closed = True
            self.remember()

    async def error(self, interaction, error):
        if not isinstance(error, BlitzError):
            self.cog.logger.error('Blitz setup failed', exc_info=(type(error), error, error.__traceback__))
        text = str(error) if isinstance(error, BlitzError) else (
            f'Your game was saved as {self.code}. Press {self.publish_label} again to open it.' if self.code else
            'Could not apply that setting. Try again or reopen the setup menu.')
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send(text, ephemeral=True)


class PracticeDraft(BlitzDraft):
    """Solo practice has its own settings and starts directly without an invitation."""
    @classmethod
    async def open(cls, cog, gid, channel, uid, division=None):
        from .duels import difficulty
        main = cog.service.accounts.player(gid, uid).handle
        saved = cog.store.setup_prefs(gid, uid).get('blitz_practice')
        if division or not saved:
            division = division or await difficulty(cog.api, [main])
            saved = rules.options(rules.DIVISION_RATINGS[division], pause=0)
        draft = cls(cog, gid, channel, uid)
        draft.kind, draft.players, draft.main = 'practice', {}, main
        draft.initial = saved
        draft.reset()
        return draft

    @property
    def publish_label(self):
        return 'Start practice'

    def reset(self):
        self.options = deepcopy(self.initial)

    def remember(self):
        prefs = self.cog.store.setup_prefs(self.guild_id, self.owner_id)
        prefs['blitz_practice'] = self.options
        self.cog.store.save_setup_prefs(self.guild_id, self.owner_id, prefs)

    async def publish(self, interaction, *, displayed=None):
        self.check(interaction)
        await interaction.response.defer(ephemeral=True)
        async with self.lock:
            self.check(interaction, displayed=displayed)
            self.validate()
            args = self.guild_id, self.channel_id, self.owner_id
            service = self.cog.competitions
            async with service.lock(self.guild_id):
                if self.code:
                    doc = service.get(self.guild_id, self.code, 'challenge')
                else:
                    await self.validate_players(interaction)
                    if service.accounts.player(self.guild_id, self.owner_id).handle != self.main:
                        raise BlitzError('Your main handle changed. Reopen practice to use your new handle.')
                    config = self.options['blitz']
                    key = rules.preset_name(config)
                    doc = service.practice(*args, key, self.options)
                    self.code = doc['id']
                message = await self.cog.competition_runtime.announce(doc)
            await interaction.edit_original_response(view=notice(f'[Open practice]({message.jump_url})'), attachments=[])
            self.closed = True
            self.remember()


class Customize(discord.ui.Modal):
    def __init__(self, panel):
        super().__init__(title='Customize Blitz', timeout=300)
        self.panel = panel
        draft = panel.draft
        o, config = draft.options, draft.options['blitz']
        self.ratings = self.field('Ratings (1–12 values in steps of 100)', ' '.join(map(str, config['ratings'])), 95)
        default = rules.cup_points(len(config['ratings']))
        points = '' if config['points'] == default else ' '.join(map(str, config['points']))
        self.points = self.field(rules.POINTS_LABEL, points, 60, optional=True,
                                 placeholder=' '.join(map(str, default)))
        self.minutes = self.field('Duration (5–240 minutes)', o['duration_minutes'], 3)
        self.pause = self.field('Break after a solve (0–300 seconds)', config['pause'], 3)

    def field(self, label, value, limit, optional=False, placeholder=None):
        item = discord.ui.TextInput(default=str(value), max_length=limit, required=not optional,
                                    placeholder=placeholder)
        self.add_item(discord.ui.Label(text=label, component=item))
        return item

    async def on_submit(self, interaction):
        draft = self.panel.draft
        async with draft.lock:
            draft.check(interaction, editing=True)
            draft.options = rules.parse(self.ratings.value, self.points.value, self.minutes.value, self.pause.value)
            await self.panel.refresh(interaction)

    async def on_error(self, interaction, error):
        await self.panel.draft.error(interaction, error)


class BlitzSetup(discord.ui.LayoutView):
    def __init__(self, draft):
        super().__init__(timeout=900)
        self.draft = draft
        # Multiple private menus can share one draft. A failed edit can also
        # leave older settings visible on Discord.
        self.displayed = deepcopy((draft.options, draft.players))
        o, config = draft.options, draft.options['blitz']
        self.box = discord.ui.Container(accent_color=rules.ACCENT)
        if draft.kind == 'practice':
            self.text(f'**Solo practice** for {clean(draft.main)}')
        else:
            self.text('**Custom Blitz duel** (Unrated)')
        choices, current = draft.presets()
        self.row(SettingSelect(self, 'preset', choices, current))
        self.text('**' + rules.summary(o) + '**')
        self.table = tables.lineup(config)
        add_table(self.box, self.table)
        self.row(SetupButton(self, 'custom', 'Edit settings'), SetupButton(self, 'reset', 'Reset'))
        if draft.kind == 'practice':
            breaks = config['pause'] and len(config['ratings']) > 1
            self.text('-# Unrated. Reroll replaces a problem. Skip moves on for zero points.' +
                      (' Breaks count toward your time limit.' if breaks else ''))
        else:
            self.row(PlayerSelect(self, 'opponent', 'Select an opponent or leave open'))
        self.row(SetupButton(self, 'publish', draft.publish_label, discord.ButtonStyle.success),
                 SetupButton(self, 'cancel', 'Cancel'))
        self.add_item(self.box)

    def row(self, *items):
        self.box.add_item(discord.ui.ActionRow(*items))

    def text(self, content):
        self.box.add_item(discord.ui.TextDisplay(content))

    async def interaction_check(self, interaction):
        self.draft.check(interaction)
        return True

    async def refresh(self, interaction):
        updated = BlitzSetup(self.draft)
        await deliver(interaction.response.edit_message, updated, edit=True)
        self.displayed = updated.displayed

    async def choose(self, interaction, setting, value):
        draft = self.draft
        async with draft.lock:
            draft.check(interaction, editing=True)
            if value == 'Custom':
                await interaction.response.send_modal(Customize(self))
                return
            if value not in rules.DIVISIONS:
                raise BlitzError('Select an available preset.')
            draft.options = rules.options(rules.DIVISION_RATINGS[value], pause=draft.options['blitz']['pause'],
                                          minutes=draft.options['duration_minutes'])
            await self.refresh(interaction)

    async def act(self, interaction, action):
        d = self.draft
        if action not in ('publish', 'custom', 'reset', 'cancel'):
            raise BlitzError('Custom Blitz games are unrated.')
        if action == 'publish':
            return await d.publish(interaction, displayed=self.displayed)
        async with d.lock:
            d.check(interaction, editing=True)
            if action == 'cancel':
                d.closed = True
                return await interaction.response.edit_message(
                    view=notice('Blitz setup closed. Nothing posted.'), attachments=[])
            if action == 'custom':
                return await interaction.response.send_modal(Customize(self))
            if action == 'reset':
                d.reset()
            await self.refresh(interaction)

    async def on_error(self, interaction, error, item):
        await self.draft.error(interaction, error)
