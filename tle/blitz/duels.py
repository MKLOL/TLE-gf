"""Standalone Blitz uses live CF ratings for difficulty and one server Elo ladder."""
import json
import time
from collections import defaultdict

import discord

from tle.blitz.accounts import server_database
from tle.blitz.model import BlitzError
from tle.util._cf_api_types import DEFAULT_RATING

from . import rules, tables
from .season import suggested


def check_channel(gid, channel_id):
    """Use the same per-server setting as ;duel challenge and ;duel accept."""
    db = server_database()
    if db is None:
        raise BlitzError('Server settings are still loading. Try again in a moment.')
    channel = db.get_duel_channel(gid)
    if not channel:
        raise BlitzError('No duel channel is set. Ask a moderator to run `;duel set_channel`.')
    if channel != channel_id:
        raise BlitzError(f'Use the duel channel <#{channel}> for Blitz.')


def check_players(service, gid, ids, *, excluding=None):
    players = service.players(gid, ids)
    db = server_database()
    if db and any(db.check_duel_challenge(uid, gid) for uid in ids):
        raise BlitzError('A player already has a regular duel or challenge.')
    channel = db.get_duel_channel(gid) if db else None
    busy = [doc for doc in service.store.competitions(guild_id=gid, kind='challenge',
            states=('invited',), limit=-1) if doc['ladder'] == 'blitz' and doc['id'] != excluding
            and doc['channel_id'] == channel and doc['expires_at'] > time.time()]
    if any(uid in entry['users'] for doc in busy for entry in doc['entries'] for uid in ids):
        raise BlitzError('A player already has a Blitz invitation. Accept, decline or withdraw it first.')
    service.require_available(gid, ids, excluding=excluding)
    return [p.handle for p in players]


async def cf_ratings(api, handles):
    users = await api.query('user.info', handles=';'.join(handles))
    by_handle = {u['handle'].casefold(): u.get('rating') for u in users}
    if any(h.casefold() not in by_handle for h in handles):
        raise BlitzError('Codeforces did not return every linked main. Check the handles and retry.')
    return [by_handle[h.casefold()] for h in handles]


def average(ratings):
    return sum(DEFAULT_RATING if r is None else r for r in ratings) / len(ratings)


def division_for(ratings):
    return suggested(average(ratings))


async def difficulty(api, handles):
    return division_for(await cf_ratings(api, handles))


async def start_practice(cog, gid, channel_id, ids, division):
    check_channel(gid, channel_id)
    c = cog.competitions
    handles = check_players(c, gid, ids)
    key = division or await difficulty(cog.api, handles)
    options = rules.options(rules.DIVISION_RATINGS[key], pause=0)
    async with c.lock(gid):
        if check_players(c, gid, ids) != handles:
            raise BlitzError('A linked main changed while looking up ratings. Try again.')
        doc = c.practice(gid, channel_id, ids[0], key, options)
        return await cog.competition_runtime.announce(doc)


def records(store, gid, uid):
    """Read played positions only. Avoid decoding unrelated games and hidden problem pools."""
    rows = store.connection.execute("""
        SELECT json_extract(payload,'$.teams.blue.players[0].user_id'),
               json_extract(payload,'$.tiles'),json_extract(payload,'$.events')
        FROM blitz_matches
        WHERE guild_id=? AND state='finished' AND json_extract(payload,'$.mode')='blitz'
          AND json_extract(payload,'$.context.kind')='challenge'
          AND json_extract(payload,'$.context.result.rated')=1
          AND ? IN (json_extract(payload,'$.teams.blue.players[0].user_id'),
                    json_extract(payload,'$.teams.red.players[0].user_id'))
    """, (gid, uid))
    stats = defaultdict(lambda: [0, 0, 0])
    for blue, tiles, events in rows:
        side = 'blue' if blue == uid else 'red'
        solves = json.loads(events)
        for i, tile in enumerate(json.loads(tiles)):
            row = stats[rules.LETTERS[i]]
            row[0] += 1
            if i < len(solves) and solves[i]['team'] == side:
                row[1] += 1
                row[2] += solves[i].get('solve_seconds', max(0, solves[i]['time'] - tile['available_at']))
    return stats


def stats_card(store, gid, member):
    stats = records(store, gid, member.id)
    rating = store.rating(gid, member.id, 'blitz')
    card = tables.TableEmbed(title=f'{member.display_name} (Blitz Elo {rating["rating"]})', color=rules.ACCENT)
    record = f'{rating["wins"]}W   {rating["draws"]}D   {rating["losses"]}L'
    if not stats:
        card.description = record + '\nNo rated Blitz duels yet.'
        return card
    card.description = record
    card.attach(tables.stats(stats))
    card.set_footer(text='Avg. AC measures time from problem opening to a win (mm:ss).')
    return card


def help_card():
    card = discord.Embed(title='Blitz', color=rules.ACCENT, description=(
        '**Play**\n'
        '`;blitz duel @player` Rated or `+unrated`\n'
        '`;blitz duel @player +div[1–4]` Unrated\n'
        '`;blitz duel @player +custom` Edit (unrated)\n'
        '`;blitz practice [div1–div4] [+custom]` Solo\n\n'
        '**Ratings & stats**\n'
        '`;blitz rating [@player]` Elo\n'
        '`;blitz stats [@player]` By problem\n'
        '`;blitz leaderboard [page]` Rankings\n\n'
        '**Invitations**\n'
        '`;blitz accept` `;blitz decline` `;blitz withdraw`\n\n'
        '**In a match**\n'
        '`;blitz board` `;blitz skip` `;blitz resign` `;blitz rules`'))
    card.set_footer(text='The default division uses both players’ average CF rating.')
    return card


async def rich_help(ctx, command):
    if command.name == 'practice':
        card = discord.Embed(title='Solo practice', color=rules.ACCENT, description=(
            '`;blitz practice`  Use your current Codeforces rating\n'
            '`;blitz practice div1`  Choose Div. 1 through Div. 4 (`+div1` also works)\n'
            '`;blitz practice div2 +custom`  Edit duration, breaks, ratings and points'))
        card.set_footer(text='Defaults to 40 minutes with no breaks. Skips are final. Practice is unrated.')
    else:
        card = help_card()
    await command.cog.private_reply(ctx, embed=card)
