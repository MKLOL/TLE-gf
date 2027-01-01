"""Persistent Blitz scoreboards and private snapshots."""
import time

import discord

from tle.blitz.competition_views import ResignConfirm, resign_embed

from . import display, judge, rules, timing
from .model import BlitzError
from .standings import deliver


async def skip_problem(cog, saved, uid, index, *, key=None):
    if saved.context.get('kind') != 'practice' or saved.host_id != uid:
        raise BlitzError('Only the player can skip a problem in solo practice.')
    async with cog.service.lock(saved.guild_id, saved.channel_id):
        match = cog.store.get(saved.id)
        if not match or match.guild_id != saved.guild_id:
            raise BlitzError('This practice board is no longer available.')
        tile = judge.current(saved)
        current = judge.current(match)
        if not tile or not current or (key or tile.problem.key) != current.problem.key:
            raise BlitzError('That problem is no longer open. Check the current board.')
        judge.skip(match, uid, index, time.time())
        cog.store.save(match, feed=display.score_feed(match))
    # The normal settlement job handles the final skip after a restart as well.
    if match.state in ('cancelled', 'finished'):
        async with cog.competitions.lock(match.guild_id):
            cog.competitions.settle(cog.store.get(match.id))
    await cog.publish_pending(match)


def preparing_board(doc):
    # The thread (and hence persisted match) doesn't exist until Discord
    # accepts this message. Only attach interactive controls once it does.
    players = '  vs  '.join(f'<@{e["users"][0]}>' for e in doc['entries'])
    meta = display.duel_title(doc['rated'], doc.get('lineup'))
    status = doc['fixture'].get('error') or 'Finding problems…'
    box = discord.ui.Container(
        discord.ui.TextDisplay(f'**{players}**\n-# {meta}   {rules.summary(doc["options"])}'),
        discord.ui.TextDisplay(f'**{status}**'),
        accent_color=rules.ACCENT, id=int(doc['id'], 16))
    return discord.ui.LayoutView(timeout=None).add_item(box)


class BlitzBoard(discord.ui.LayoutView):
    def match(self, interaction):
        match = self.cog.store.get(self.match_id)
        homes = (match.channel_id, match.context.get('board_channel')) if match else ()
        if not match or match.guild_id != interaction.guild_id or interaction.channel_id not in homes:
            raise BlitzError('This match is not available in this channel.')
        latest = self.cog.store.latest(match.guild_id, match.channel_id)
        if latest and latest.id != match.id and match.message_id is None:
            raise BlitzError('A new match uses this board now. Open the latest board.')
        return match

    def __init__(self, cog, match, *, snapshot=False):
        super().__init__(timeout=900 if snapshot else None)
        self.cog, self.match_id = cog, match.id
        self.snapshot_message = None
        box = discord.ui.Container(accent_color=rules.ACCENT)
        duel = not snapshot and bool(display.duel_users(match))
        practice = not snapshot and match.context.get('kind') == 'practice'
        tile = display.scoreboard(self, box, match, inline_link=duel or practice)
        if snapshot:
            box.add_item(discord.ui.TextDisplay('-# Snapshot. Use `/blitz board` to refresh.'))
        if match.last_error:
            box.add_item(discord.ui.TextDisplay('-# ' + match.last_error[:400]))
        tools = [self.button('details', 'Solves'), self.button('rules', 'Rules')]
        if tile and not (duel or practice):
            p = tile.problem
            tools.insert(0, discord.ui.Button(label=f'Open {p.contest_id}{p.index}', url=p.url))
        if practice and display.playing(match):
            if tile:
                index = len(match.events)
                tools.insert(0, self.button(f'pass-{index}-{tile.problem.key}', f'Skip {rules.LETTERS[index]}'))
            tools.append(self.button('resign', 'End practice'))
        if tile and (practice or duel):
            tools.insert(0, self.button(f'reroll-{tile.problem.key}', 'Reroll'))
        if duel:
            # Resign stays available during a break, even with no open tile.
            if display.playing(match):
                tools.append(self.button('resign', 'Resign', discord.ButtonStyle.danger))
                tools.append(self.button('pause', 'Pause'))
            elif timing.paused(match) and not match.context.get('reroll'):
                tools.append(self.button('resume', 'Resume', discord.ButtonStyle.primary))
        if match.context.get('kind') == 'practice' and match.state in ('finished', 'cancelled'):
            tools.append(self.button('practice', 'New practice', discord.ButtonStyle.primary))
        elif match.state in ('finished', 'cancelled'):
            tools.append(self.button('duel', 'Custom duel', discord.ButtonStyle.primary))
        box.add_item(discord.ui.ActionRow(*tools))
        self.add_item(box)

    async def on_timeout(self):
        if self.snapshot_message:
            # Keep the snapshot and problem link once its callbacks have expired.
            box = self.children[0]
            for row in list(box.children):
                if isinstance(row, discord.ui.ActionRow):
                    for item in list(row.children):
                        if not item.url:
                            row.remove_item(item)
                    if not row.children:
                        box.remove_item(row)
            try:
                await self.snapshot_message.edit(view=self)
            except discord.HTTPException:
                pass

    def button(self, action, label, style=discord.ButtonStyle.secondary):
        button = discord.ui.Button(label=label, style=style, custom_id=f'blitz:{self.match_id}:{action}')
        async def callback(interaction):
            await self.act(interaction, action)
        button.callback = callback
        return button

    async def act(self, interaction, action):
        match = self.match(interaction)
        if action in ('pause', 'resume'):
            from .duel_controls import toggle_pause
            return await toggle_pause(self.cog, match, interaction, action)
        if action.startswith('reroll-'):
            from .duel_controls import request_reroll
            await interaction.response.defer(ephemeral=True, thinking=True)
            note = await request_reroll(self.cog, match, interaction.user.id, action.partition('-')[2])
            return await interaction.followup.send(note, ephemeral=True)
        if action.startswith('pass-'):
            await interaction.response.defer()
            index, _, key = action[len('pass-'):].partition('-')
            return await skip_problem(self.cog, match, interaction.user.id, int(index), key=key)
        if action in ('rules', 'details'):
            card = display.rules(match) if action == 'rules' else display.details(match)
            extra = {}
            player = action == 'details' and not display.duel_users(match) and display.playing(match) and any(
                p.user_id == interaction.user.id for t in match.teams.values() for p in t.players)
            if player:
                controls = discord.ui.View(timeout=120)
                controls.on_error = self.on_error
                controls.add_item(self.button('resign', 'End practice'))
                extra['view'] = controls
            await deliver(interaction.response.send_message, embed=card, ephemeral=True, **extra)
        elif action == 'resign':
            if not display.playing(match) or not any(
                    p.user_id == interaction.user.id for t in match.teams.values() for p in t.players):
                raise BlitzError('Only a player in this active duel can resign.')
            solo = match.context.get('kind') == 'practice'
            view = ResignConfirm(self.cog, match.id, interaction.user.id, solo=solo)
            reply = await interaction.response.send_message(
                embed=resign_embed(match.context['rated'], 'Blitz', solo=solo), view=view, ephemeral=True)
            view.message = reply.resource
        elif action in ('practice', 'duel'):
            from .duels import check_channel
            from .setup import BlitzDraft, BlitzSetup, PracticeDraft
            channel = match.context.get('board_channel', match.channel_id)
            check_channel(match.guild_id, channel)
            if action == 'practice':
                await interaction.response.defer(ephemeral=True, thinking=True)
                draft = await PracticeDraft.open(self.cog, match.guild_id, channel, interaction.user.id)
                await deliver(interaction.edit_original_response, BlitzSetup(draft), edit=True)
            else:
                draft = BlitzDraft(self.cog, match.guild_id, channel, interaction.user.id)
                await deliver(interaction.response.send_message, BlitzSetup(draft), ephemeral=True)

    async def on_error(self, interaction, error, item):
        if not isinstance(error, BlitzError):
            self.cog.logger.error('Blitz control failed', exc_info=(type(error), error, error.__traceback__))
        message = str(error) if isinstance(error, BlitzError) else 'That action failed. Reopen the latest board.'
        if interaction.response.is_done():
            await interaction.followup.send(message, ephemeral=True)
        else:
            await interaction.response.send_message(message, ephemeral=True)
