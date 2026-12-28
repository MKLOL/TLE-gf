"""Review a standard duel. Only Send creates a saved Blitz invitation."""
import time

import discord

from tle.blitz.model import BlitzError
from tle.util._cf_api_types import DEFAULT_RATING

from . import duels, rules, tables
from .feed import clean
from .season import division_label
from .standings import deliver


class DuelReview(discord.ui.View):
    def __init__(self, cog, gid, channel_id, ids, handles, ratings, division=None, *, unrated=False):
        super().__init__(timeout=120)
        self.cog, self.gid, self.channel_id = cog, gid, channel_id
        self.ids, self.handles, self.ratings = ids, handles, ratings
        self.explicit_unrated = unrated
        self.rated = division is None and not unrated
        self.division = division or duels.division_for(ratings)
        self.options = rules.options(rules.DIVISION_RATINGS[self.division])
        self.deadline = time.monotonic() + self.timeout
        self.code = None
        self.closed = False
        self.message = None

    @classmethod
    async def open(cls, cog, ctx, ids, division=None, *, unrated=False):
        gid, channel_id = ctx.guild.id, ctx.channel.id
        duels.check_channel(gid, channel_id)
        slash = ctx.interaction is not None
        if len(ids) == 1:
            picker = OpponentPicker(cog, gid, channel_id, ids[0], division, unrated, slash)
            picker.message = await ctx.send(view=picker, ephemeral=slash)
            return
        await ctx.defer(ephemeral=True)
        view = await cls.build(cog, gid, channel_id, ids, division, unrated)
        view.message = await deliver(ctx.send, view, embed=view.card(slash=slash), ephemeral=slash)

    @classmethod
    async def build(cls, cog, gid, channel_id, ids, division, unrated):
        handles = duels.check_players(cog.competitions, gid, ids)
        ratings = await duels.cf_ratings(cog.api, handles) if division is None else None
        view = cls(cog, gid, channel_id, ids, handles, ratings, division, unrated=unrated)
        view.check_players()
        return view

    def card(self, *, slash=False):
        mode = 'Rated' if self.rated else 'Unrated'
        card = tables.TableEmbed(title=f'{mode} Blitz ({division_label(self.division)})', color=rules.ACCENT)
        players = [f'**{clean(handle)}**' for handle in self.handles]
        if self.ratings is not None:
            ratings = [r if r is not None else f'unrated, {DEFAULT_RATING}' for r in self.ratings]
            pair = ' vs '.join(f'{name} ({rating})' for name, rating in zip(players, ratings))
            pair += f' · Avg. {duels.average(self.ratings):g}'
        else:
            pair = ' vs '.join(players)
        if self.ratings is None and not self.explicit_unrated:
            hint = 'Leave the division blank' if slash else f'Omit +div{self.division[1:]}'
            card.set_footer(text=f'{hint} for a rated duel.')
        card.description = f'{pair}\n{rules.summary(self.options)}'
        card.attach(tables.lineup(self.options['blitz']))
        return card

    def check_players(self):
        duels.check_channel(self.gid, self.channel_id)
        if duels.check_players(self.cog.competitions, self.gid, self.ids) != self.handles:
            raise BlitzError('A server handle changed. Run the duel command again to check the division.')

    def check(self, interaction):
        if interaction.guild_id != self.gid or interaction.user.id != self.ids[0]:
            raise BlitzError('Only the challenger can use this review.')
        if self.closed or time.monotonic() >= self.deadline:
            raise BlitzError('This review has closed. Run the duel command again.')

    @discord.ui.button(label='Send invitation', style=discord.ButtonStyle.success)
    async def send_invitation(self, interaction, button):
        self.check(interaction)
        await interaction.response.defer()
        c = self.cog.competitions
        async with c.lock(self.gid):
            self.check(interaction)
            if self.code:
                doc = c.open_invitation(self.gid, self.code)
            else:
                opponent = interaction.guild.get_member(self.ids[1])
                if opponent is None:
                    try:
                        opponent = await interaction.guild.fetch_member(self.ids[1])
                    except discord.NotFound as exc:
                        raise BlitzError('Your opponent has left the server.') from exc
                if opponent.bot:
                    raise BlitzError('Choose a human opponent.')
                self.check(interaction)
                self.check_players()
                doc = c.invite(self.gid, self.channel_id, self.ids[0], opponent=self.ids[1],
                               rated=self.rated, lineup=self.division, standard_blitz=True, **self.options)
                self.code = doc['id']
            message = await self.cog.competition_runtime.announce(doc)
            self.closed = True
        self.stop()
        try:
            await interaction.edit_original_response(content=f'[View invitation]({message.jump_url})', view=None)
        except discord.NotFound:
            pass  # The original review was removed while posting the invitation.

    @discord.ui.button(label='Cancel')
    async def cancel(self, interaction, button):
        self.check(interaction)
        await interaction.response.defer()
        async with self.cog.competitions.lock(self.gid):
            self.check(interaction)
            if self.code:
                raise BlitzError('The invitation was saved. Use `;blitz withdraw` to close it.')
            self.closed = True
        self.stop()
        await interaction.edit_original_response(content='Review cancelled.', view=None)

    async def on_timeout(self):
        async with self.cog.competitions.lock(self.gid):
            if self.closed:
                return
            self.closed = True
        if self.message:
            try:
                await self.message.edit(content='Review expired.', view=None)
            except discord.HTTPException:
                pass

    async def on_error(self, interaction, error, item):
        if isinstance(error, BlitzError):
            message = str(error)
        else:
            self.cog.logger.error('Blitz review failed', exc_info=error)
            message = ('The invitation was saved. Check the channel or retry Send invitation.'
                       if self.code else 'Could not send the invitation. Try again.')
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send(message, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())


class OpponentPicker(discord.ui.View):
    """Turn the original picker into the usual review once both players are known."""
    def __init__(self, cog, gid, channel_id, owner, division, unrated, slash):
        super().__init__(timeout=120)
        self.cog, self.gid, self.channel_id, self.owner = cog, gid, channel_id, owner
        self.division, self.unrated, self.slash = division, unrated, slash
        self.message = None
        self.busy = False

    @discord.ui.select(cls=discord.ui.UserSelect, placeholder='Choose an opponent for unrated Blitz')
    async def choose(self, interaction, select):
        if interaction.user.id != self.owner or interaction.guild_id != self.gid:
            raise BlitzError('Only the challenger can choose an opponent.')
        opponent, = select.values
        if opponent.bot or opponent.id == self.owner:
            raise BlitzError('Choose another player.')
        if self.busy or self.is_finished():
            raise BlitzError('This selection is already closed.')
        self.busy = True
        try:
            await interaction.response.defer()
            view = await DuelReview.build(self.cog, self.gid, self.channel_id, [self.owner, opponent.id],
                                          self.division, self.unrated)
            if self.is_finished():
                raise BlitzError('Selection expired. Run the duel command again.')
            view.message = await deliver(interaction.edit_original_response, view, edit=True,
                                         embed=view.card(slash=self.slash))
            self.stop()
        finally:
            self.busy = False

    async def on_timeout(self):
        if self.message:
            try:
                await self.message.edit(content='Opponent selection expired.', view=None)
            except discord.HTTPException:
                pass

    async def on_error(self, interaction, error, item):
        if isinstance(error, BlitzError):
            message = str(error)
        else:
            self.cog.logger.error('Blitz opponent selection failed', exc_info=error)
            message = 'Could not open the review. Try again.'
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send(message, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())
