"""Persistent invitation buttons and explicit resignation confirmation."""
import logging
import time

import discord

from . import display, rules
from .accounts import is_moderator
from .model import LIVE_STATES, BlitzError

logger = logging.getLogger(__name__)


async def announce_saved(cog, doc):
    """Send a committed change under the guild lock, leaving retries to the outbox."""
    try:
        return await cog.competition_runtime.announce(doc), ''
    except Exception:
        logger.warning('Blitz invitation %s saved, announcement pending', doc['id'], exc_info=True)
        return None, ' The public update is pending. I’ll retry it automatically.'


async def confirm_saved(send, text, *, ephemeral=True):
    # Never turn an expired interaction into an instruction to repeat an
    # irreversible action. The public board is independently retryable.
    try:
        await send(text, ephemeral=ephemeral)
    except Exception:
        logger.warning('Could not send confirmation for a saved Blitz action', exc_info=True)


class CompetitionControls(discord.ui.View):
    def __init__(self, cog, doc):
        super().__init__(timeout=None)
        self.cog, self.code = cog, doc['id']
        if doc['state'] != 'invited':
            return
        actions = [('accept', 'Accept'), ('decline', 'Decline')]
        if not doc['entries'][1]['users']:
            actions[1] = ('decline', 'Withdraw')
        actions.append(('lineup', 'Lineup'))
        for action, label in actions:
            self.button(action, label, style=discord.ButtonStyle.primary if action == 'accept' else discord.ButtonStyle.secondary)

    def button(self, action, label, **options):
        button = discord.ui.Button(label=label, custom_id=f'blitz-comp:{self.code}:{action}', **options)
        async def callback(interaction):
            await self.act(interaction, action)
        button.callback = callback
        self.add_item(button)

    async def act(self, interaction, action):
        await interaction.response.defer(ephemeral=True)
        async with self.cog.competitions.lock(interaction.guild_id):
            doc = self.cog.competitions.get(interaction.guild_id, self.code)
            if action == 'lineup':
                from tle.blitz.standings import deliver
                await deliver(interaction.followup.send, embed=display.invitation(doc, f"Blitz {doc['id']}"), ephemeral=True)
                return
            if action == 'accept':
                if getattr(interaction.user, 'bot', False):
                    raise BlitzError('Only human players can accept a challenge.')
                if interaction.channel_id != doc['channel_id']:
                    raise BlitzError('Use the original invitation in the duel channel.')
                message_id = getattr(getattr(interaction, 'message', None), 'id', None)
                doc = self.cog.competitions.accept(interaction.guild_id, self.code, interaction.user.id,
                                                  invitation_id=message_id)
                message = 'Accepted.'
            else:
                doc = self.cog.competitions.decline(interaction.guild_id, self.code, interaction.user.id,
                                                   manager=is_moderator(interaction.user))
                message = 'Invitation closed.'
            _, pending = await announce_saved(self.cog, doc)
        await confirm_saved(interaction.followup.send, message + pending)

    async def on_error(self, interaction, error, item):
        if not isinstance(error, BlitzError):
            self.cog.logger.error('Competition control failed', exc_info=(type(error), error, error.__traceback__))
        message = str(error) if isinstance(error, BlitzError) else 'That action failed. Try the command again.'
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send(message, ephemeral=True)


class ResignConfirm(discord.ui.View):
    def __init__(self, cog, match_id, user_id, *, solo=False):
        super().__init__(timeout=120)
        self.cog, self.match_id, self.user_id = cog, match_id, user_id
        self.message = None
        if solo:
            self.resign.label = 'End practice'

    async def on_timeout(self):
        if self.message:
            try:
                await self.message.edit(content='Confirmation expired.', view=None, embed=None)
            except discord.HTTPException:
                pass

    def check_owner(self, interaction):
        if interaction.user.id != self.user_id:
            raise BlitzError('This confirmation belongs to another player.')
        if self.is_finished():
            raise BlitzError('This confirmation has already closed.')

    @discord.ui.button(label='Cancel')
    async def cancel(self, interaction, button):
        self.check_owner(interaction)
        self.stop()
        await interaction.response.edit_message(content='Confirmation cancelled.', view=None, embed=None)

    @discord.ui.button(label='Resign and record loss', style=discord.ButtonStyle.danger)
    async def resign(self, interaction, button):
        self.check_owner(interaction)
        await interaction.response.defer(ephemeral=True)
        async with self.cog.competitions.lock(interaction.guild_id):
            match = self.cog.store.get(self.match_id)
            if not match or match.guild_id != interaction.guild_id:
                raise BlitzError('That game is not available here.')
            async with self.cog.service.lock(match.guild_id, match.channel_id):
                match = self.cog.store.get(self.match_id)
                self.check_owner(interaction)
                revision = match.revision
                try:
                    self.cog.competitions.resign(match, interaction.user.id)
                except Exception:
                    # The result receipt is a separate transaction. A successful
                    # save advances the revision even if settlement must retry.
                    if match.revision == revision or match.finish_reason != 'resignation':
                        raise
                    logger.warning('Blitz resignation %s saved, settlement pending', match.id, exc_info=True)
                self.stop()
        rating = 'Unrated game, so ratings are unchanged.'
        if match.context.get('rated', True):
            rating = 'Blitz ratings updated.' if 'result' in match.context else 'Blitz rating update pending.'
        text = 'Practice ended.' if match.context.get('kind') == 'practice' else 'Resignation recorded. ' + rating
        try:
            await interaction.edit_original_response(content=text, embed=None, view=None)
        except Exception:
            await confirm_saved(interaction.followup.send, text)
        # The normal publisher waits for settlement and retries failed edits.
        await self.cog.publish_pending(match)

    async def on_error(self, interaction, error, item):
        message = str(error) if isinstance(error, BlitzError) else 'Could not resign. Check the current board.'
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send(message, ephemeral=True)


def resign_embed(rated=True, label='Blitz', *, solo=False):
    if solo:
        return discord.Embed(title='End practice?', color=rules.ACCENT,
                             description='Keep your current score and stop the clock. This ends your run.')
    return discord.Embed(title='Resign this game?', color=rules.ACCENT,
        description='This records a loss for your side and a win for the opponent. '
                    + (f'{label} ratings will change. ' if rated else 'This is unrated, so ratings stay unchanged. ')
                    + 'This cannot be undone.')


class CancelDuel(discord.ui.View):
    """A confirmation belongs to one moderator and one saved duel."""
    def __init__(self, cog, match, actor):
        super().__init__(timeout=60)
        self.cog, self.actor = cog, actor
        self.guild, self.thread, self.match_id = match.guild_id, match.channel_id, match.id
        self.message = None

    def check(self, interaction):
        if (interaction.guild_id, interaction.channel_id, interaction.user.id) != (
                self.guild, self.thread, self.actor) or not is_moderator(interaction.user):
            raise BlitzError('Only the moderator who requested cancellation can confirm here.')
        if self.is_finished():
            raise BlitzError('This confirmation has closed.')

    async def on_timeout(self):
        if self.message:
            try:
                await self.message.edit(content='Cancellation expired.', view=None)
            except discord.HTTPException:
                pass

    @discord.ui.button(label='Keep playing')
    async def keep(self, interaction, button):
        self.check(interaction)
        self.stop()
        await interaction.response.edit_message(content='Cancellation dismissed.', view=None)

    @discord.ui.button(label='Cancel duel', style=discord.ButtonStyle.danger)
    async def confirm(self, interaction, button):
        self.check(interaction)
        await interaction.response.defer()
        cog = self.cog
        async with cog.service.lock(self.guild, self.thread):
            self.check(interaction)
            match = cog.store.latest(self.guild, self.thread)
            if (not display.duel_users(match) or match.id != self.match_id
                    or match.state not in LIVE_STATES or cog.store.result_receipt(match.id)):
                raise BlitzError('This duel has already ended.')
            match.state, match.finish_reason, match.finished_at = 'cancelled', 'moderator', time.time()
            match.winner = match.next_at = match.last_error = None
            match.reserve.clear()
            if match.context.get('unpublished_problem') and len(match.tiles) > len(match.events):
                match.tiles.pop()
            for key in ('unpublished_problem', 'duel_countdown', 'queued_attempts', 'pending_at',
                        'paused_at', 'player_pause', 'reroll'):
                match.context.pop(key, None)
            match.context['cancelled_by'] = self.actor
            cog.store.save(match)
            self.stop()
        # The normal settlement loop retries a saved cancellation after a crash.
        async with cog.competitions.lock(self.guild):
            try:
                cog.competitions.settle(cog.store.get(self.match_id))
            except Exception:
                logger.warning('Blitz cancellation %s saved, settlement pending', self.match_id, exc_info=True)
        try:
            await interaction.edit_original_response(content='Duel cancelled. Ratings unchanged.', view=None)
        except discord.HTTPException:
            logger.warning('Could not update cancellation prompt for %s', self.match_id)
        await cog.publish_pending(match)

    async def on_error(self, interaction, error, item):
        await CompetitionControls.on_error(self, interaction, error, item)
