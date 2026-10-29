"""Bound the players selected for a minigame rating/performance graph."""

from tle.cogs._minigame_helpers import MinigameCogError


_MAX_PLOT_PLAYERS = 5


def check_plot_player_count(count):
    if count > _MAX_PLOT_PLAYERS:
        raise MinigameCogError(
            f'Please specify at most {_MAX_PLOT_PLAYERS} players to plot.')


async def resolve_plot_members(cog, ctx, tokens, *, member_required=False):
    """Resolve distinct players in order, before any rating history replay.

    Cache repeated spellings as well as deduplicating resolved Discord IDs:
    one user named many times must not repeat resolution, replay, or drawing.
    """
    members = []
    seen = set()
    resolved = {}
    for token in tokens:
        if token not in resolved:
            resolved[token] = await cog._resolve_member(ctx, token)
        member = resolved[token]
        user_id = str(member.id)
        if user_id in seen:
            continue
        check_plot_player_count(len(members) + 1)
        seen.add(user_id)
        members.append(member)
    if not members:
        if member_required:
            raise MinigameCogError('A user is required for this command.')
        members = [ctx.author]
    return members
