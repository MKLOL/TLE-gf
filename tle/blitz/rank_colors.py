"""Share the Blitz rank palette and two-tone initials across handles and ratings."""
from tle.blitz.accounts import server_database
from tle.util._cf_api_types import rating2rank

# Codeforces community.css hues adapted for the dark rows in Blitz.
LEGENDARY = 'Legendary Grandmaster'
PALETTE = {
    LEGENDARY: '#FF0000',
    'International Grandmaster': '#FF4D6D',
    'Grandmaster': '#FF3030',
    'International Master': '#F57500',
    'Master': '#FF8C00',
    'Candidate Master': '#B475FF',
    'Expert': '#668BFF',
    'Specialist': '#03A89E',
    'Pupil': '#39B939',
    'Newbie': '#A8A8A8',
    'Unrated': '#E6E6E6',
}


def draw_label(draw, xy, text, *, font, anchor, fill, rank=None, legendary_initial=None):
    """Keep the entire label aligned even when its first character changes color."""
    if rank == LEGENDARY and text:
        x, y = xy
        width = font.getlength(text)
        if anchor == 'mm':
            x -= round(width / 2)
        # Keep the outlined black initial for handles. Ratings use a solid
        # first digit so all four digits have the same weight at Discord size.
        if legendary_initial is None:
            draw.text((x, y), text[0], font=font, anchor='lm', fill='#000000',
                      stroke_width=1, stroke_fill='#CDD1D8')
        else:
            draw.text((x, y), text[0], font=font, anchor='lm', fill=legendary_initial)
        text = text[1:]
        xy, anchor = (x + round(width - font.getlength(text)), y), 'lm'
    draw.text(xy, text, font=font, anchor=anchor, fill=PALETTE.get(rank, fill))


def board_ranks(cog, match):
    """Use the server rank, then the linked main's cached CF rating."""
    if match.demo or not cog:
        return {}
    get_guild = getattr(getattr(cog, 'bot', None), 'get_guild', None)
    guild = get_guild(match.guild_id) if get_guild else None
    lookup = getattr(server_database(), 'fetch_cf_user', None)
    ranks = {}
    for side, team in match.teams.items():
        if len(team.players) != 1:
            continue
        player = team.players[0]
        member = guild.get_member(player.user_id) if guild and player.user_id else None
        roles = {role.name for role in getattr(member, 'roles', ())}
        rank = next((name for name in PALETTE if name in roles), None)
        if not rank and lookup:
            user = lookup(player.handle)
            if user is not None:
                rank = rating2rank(user.rating).title
        if rank:
            ranks[side] = rank
    return ranks
