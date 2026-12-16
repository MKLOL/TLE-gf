"""LLM token standings in the same table as Queens and Tango."""

from collections import Counter

import discord

from tle.cogs._minigame_helpers import _safe_member_name
from tle.cogs._minigame_standings_image import _get_standings_table_image
from tle.cogs._minigame_tables import _AKARI_IMAGE_FONTS, _AKARI_IMAGE_MAX_ROWS
from tle.util import ranking
from tle.util.agent_usage import ReportError


AGENT_NAMES = {'codex': 'Codex', 'claude': 'Claude Code'}
_BLACK = (27, 35, 40)
_BLUE = (19, 75, 141)
_PODIUM = {1: (151, 92, 0), 2: (78, 94, 119), 3: (150, 66, 25)}
# Let Pango find emoji as a fallback. Explicitly listing the emoji family
# selects full-width bitmap digits for plain numbers on some fontconfigs.
_FONTS = [font for font in _AKARI_IMAGE_FONTS if 'Emoji' not in font]


def rank_members(guild, rows):
    """Filter departed members before ranking. Ties span page boundaries."""
    def visible(row):
        member = guild.get_member(int(row.user_id))
        return member is not None and not member.bot

    return ranking.rank_items([row for row in rows if visible(row)], lambda r: r.total)


def compact_tokens(tokens):
    if not tokens:
        return '—'
    for scale, suffix in ((10**12, 'T'), (10**9, 'B'), (10**6, 'M'), (1000, 'K')):
        if tokens >= scale:
            return f'{tokens / scale:.3f}'.rstrip('0').rstrip('.') + suffix
    return str(tokens)


def standings_file(guild, ranked, agent, page):
    if not ranked:
        raise ReportError('No totals yet. Use `;llmtokens` to see which number to copy.')
    pages = (len(ranked) + _AKARI_IMAGE_MAX_ROWS - 1) // _AKARI_IMAGE_MAX_ROWS
    if not 1 <= page <= pages:
        raise ReportError(f'Choose a page from 1 to {pages}.')
    start = (page - 1) * _AKARI_IMAGE_MAX_ROWS
    shown = ranked[start:start + _AKARI_IMAGE_MAX_ROWS]

    label = AGENT_NAMES.get(agent, 'LLM')
    title = f'{label} usage · Lifetime tokens'
    header = ['#', 'Name', 'Total']
    widths = [56, 282, 146]
    if not agent:
        header.extend(['Codex', 'Claude'])
        widths.extend([132, 132])
    header.append('Updated')
    widths.append(156)

    # Don't display two different scores as a tie, even across a page break.
    labels = Counter(compact_tokens(total) for total in {row.total for _, row in ranked})
    table = []
    colors = []
    for rank, row in shown:
        name = _safe_member_name(guild.get_member(int(row.user_id)))
        total = compact_tokens(row.total)
        if labels[total] > 1:
            total = f'{row.total:,}'
        cells = [rank, name, total]
        if not agent:
            cells.extend([compact_tokens(row.codex), compact_tokens(row.claude)])
        cells.append(row.latest)
        table.append(cells)
        color = _PODIUM.get(rank, _BLACK)
        colors.append([color, color, _BLUE] + [_BLACK] * (len(cells) - 3))

    notes = ['Join or update with ;llmtokens', 'Self-reported', 'Dates in UTC']
    if pages > 1:
        notes.append(f'Page {page}/{pages}')
    return _get_standings_table_image(
        table, title=title, footer=' · '.join(notes), header=header, cols=widths,
        right_align_cols=[i for i in range(len(header)) if i != 1],
        flexible_cols=(1,), cell_colors=colors, row_colors=None,
        column_margins=None, fonts=_FONTS,
        width=sum(widths) + 40, filename='llmtokens-ratings.png')


def member_summary(ranked, member):
    for rank, row in ranked:
        if row.user_id != str(member.id):
            continue
        embed = discord.Embed(
            title=f'{_safe_member_name(member)} · LLM usage',
            description=(f'**#{rank} of {len(ranked)}** with '
                         f'**{row.total:,} lifetime tokens**'),
            color=0x198BCC)
        for key, name in AGENT_NAMES.items():
            tokens = getattr(row, key)
            embed.add_field(name=name, value=f'{tokens:,}' if tokens else '—')
        embed.set_footer(text=f'Self-reported · Last update {row.latest} UTC')
        return embed
    raise ReportError('No totals for this member. See `;llmtokens` to join.')
