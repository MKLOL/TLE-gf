"""Finished Blitz duels and solo practice, linked to the original boards."""
from urllib.parse import quote

import discord

from tle.util import discord_common, paginator
from tle.util._cf_api_types import PROFILE_BASE_URL
from tle.util.cf_format import pretty_time_format

from . import judge, timing
from .feed import clean
from .season import division_label


def profile(match, side):
    handle = match.teams[side].players[0].handle
    return f'[{clean(handle)}]({PROFILE_BASE_URL}{quote(handle, safe="")})'


def duel_summary(match, user_id):
    # Keep the requested player on the left, even after a loss or a handle change.
    side = 'blue' if match.teams['blue'].players[0].user_id == user_id else 'red'
    opponent = 'red' if side == 'blue' else 'blue'
    outcome = 'Draw' if not match.winner else 'Win' if match.winner == side else 'Loss'
    if match.finish_reason == 'resignation':
        outcome += ' by resignation'
    totals = judge.scores(match)
    score = f'{totals[side]}–{totals[opponent]}'
    result = match.context.get('result', {})
    mode = 'Rated' if result.get('rated', match.context.get('rated')) else 'Unrated'
    change = result.get('changes', {}).get(str(user_id))
    delta = f' · {change["delta"]:+d} Elo' if change else ''
    return f'**{outcome}** · {profile(match, side)} **{score}** {profile(match, opponent)}{delta}', mode


def history_line(match, user_id):
    label = division_label(match.context.get('lineup') or 'Custom')
    if match.context['kind'] == 'practice':
        points = match.blitz['points']
        score = judge.scores(match)['blue']
        solved = sum(e['team'] == 'blue' for e in match.events)
        summary = (f'**Solo practice** · {profile(match, "blue")} **{score}/{sum(points)} pts**'
                   f' · {solved}/{len(points)} solved')
    else:
        summary, mode = duel_summary(match, user_id)
        label = f'{mode} · {label}'
    elapsed = timing.game_elapsed(match, match.finished_at)
    duration = pretty_time_format(elapsed, shorten=True, always_seconds=True)
    details = f'{label} · {duration} · <t:{int(match.finished_at)}:R>'
    parent = match.context.get('board_channel')
    # A thread's ID is also the starter message ID in its parent channel.
    message = match.message_id or (match.channel_id if parent else None)
    if message:
        details += f' · [View board](https://discord.com/channels/{match.guild_id}/{parent or match.channel_id}/{message})'
    return f'{summary}\n{details}'


class HistoryPages:
    """Snapshot the order, then load at most seven match records per page."""
    def __init__(self, store, guild_id, member):
        self.store, self.user_id = store, member.id
        name = discord.utils.escape_mentions(member.display_name.replace('`', 'ˋ'))
        self.title = f'Blitz history of `{name}`'
        self.pages = paginator.chunkify(store.duel_history_ids(guild_id, member.id), 7)

    def __len__(self):
        return len(self.pages)

    def __getitem__(self, index):
        lines = [history_line(self.store.get(mid), self.user_id) for mid in self.pages[index]]
        embed = discord_common.cf_color_embed(description='\n\n'.join(lines))
        if len(self) > 1:
            embed.set_footer(text=f'Page {index + 1} / {len(self)}')
        return self.title, embed


async def send_history(ctx, store, member):
    pages = HistoryPages(store, ctx.guild.id, member)
    kwargs = dict(ephemeral=ctx.interaction is not None, allowed_mentions=discord.AllowedMentions.none())
    if not pages:
        embed = discord_common.cf_color_embed(description='No completed Blitz duels or practice sessions yet.')
        return await ctx.send(pages.title, embed=embed, **kwargs)
    content, embed = pages[0]
    if len(pages) == 1:
        return await ctx.send(content, embed=embed, **kwargs)
    view = paginator.PaginatorView(pages, author_id=ctx.author.id)
    view.message = await ctx.send(content, embed=embed, view=view, **kwargs)
