"""Persistent invitation buttons and explicit resignation confirmation."""
import discord

from . import display, rules
from .accounts import is_moderator
from .model import BlitzError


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
                doc = self.cog.competitions.accept(interaction.guild_id, self.code, interaction.user.id)
                message = 'Accepted.'
            else:
                doc = self.cog.competitions.decline(interaction.guild_id, self.code, interaction.user.id,
                                                   manager=is_moderator(interaction.user))
                message = 'Invitation closed.'
            await self.cog.competition_runtime.announce(doc)
        await interaction.followup.send(message, ephemeral=True)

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
                self.cog.competitions.resign(match, interaction.user.id)
                self.stop()
                await self.cog.publish(match)
        label = 'Blitz'
        rating = f'{label} ratings updated.' if match.context.get('rated', True) else 'Unrated game, so ratings are unchanged.'
        text = 'Practice ended.' if match.context.get('kind') == 'practice' else 'Resignation recorded. ' + rating
        await interaction.edit_original_response(content=text, embed=None, view=None)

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
