"""Blitz cards show only the current and previously revealed problems."""
import time
from datetime import datetime, timezone

import discord

from tle.blitz.feed import clock, verdict_text

from . import tables, timing
from .feed import clean, duel_users, player_tags
from .judge import current, scores, waiting
from .progress import Attempt
from .rank_colors import board_ranks
from .rules import ACCENT, LETTERS, point_label, summary
from .season import division_label
from .standings import Board, add_table

DOT = {'blue': '🔵', 'red': '🔴'}
VERDICT_CODES = {
    'WRONG_ANSWER': 'WA', 'TIME_LIMIT_EXCEEDED': 'TLE', 'RUNTIME_ERROR': 'RE',
    'MEMORY_LIMIT_EXCEEDED': 'MLE', 'COMPILATION_ERROR': 'CE', 'IDLENESS_LIMIT_EXCEEDED': 'ILE',
    'OUTPUT_LIMIT_EXCEEDED': 'OLE', 'PRESENTATION_ERROR': 'PE',
}


def start_text(when, *, solo=False):
    if when > time.time():
        return f'Starting <t:{int(when)}:R>'
    return 'Finding your first problem…' if solo else 'Finding the first problem…'


def duel_title(rated, lineup):
    mode = 'Rated Blitz' if rated else 'Unrated Blitz'
    return f'{mode} ({clean(division_label(lineup))})' if lineup else mode


def challenge_text(doc):
    # The trailing code lets the restart recovery find the original message.
    host, code = f'<@{doc["host_id"]}>', f'`{doc["id"]}`'
    state, fixture = doc['state'], doc.get('fixture', {})
    error = fixture.get('error')
    division = clean(division_label(doc.get('lineup', '')))
    if doc.get('practice'):
        status = {'finished': 'Practice complete', 'cancelled': 'Practice cancelled'}.get(state)
        status = status or error or start_text(fixture['scheduled_at'], solo=True)
        return f'**Solo practice ({division})** for {host}\n-# {status}  {code}'
    away = doc['entries'][1]['users']
    opponent = f'<@{away[0]}>' if away else None
    title = duel_title(doc['rated'], doc.get('lineup'))
    pair = f'{host} vs {opponent}' if opponent else f'Open challenge from {host}'
    if state == 'invited':
        line = (f'{host} challenges {opponent} to **{title}**!' if opponent else
                f'{host} opened a challenge for **{title}**. Anyone can accept.')
        options = doc['options']
        n = len(options['blitz']['ratings'])
        duration = f'{n} problem{"s" if n != 1 else ""} in {options["duration_minutes"]} min'
        return f'{line}\n-# {duration}. Expires <t:{int(doc["expires_at"])}:R>.  {code}'
    if state == 'queued' and not error:
        return f'**{title}**   {pair}\nAccepted! {start_text(fixture["scheduled_at"])}  {code}'
    status = error or {'expired': 'Challenge expired', 'cancelled': 'Challenge closed'}.get(state, state.title())
    return f'**{status}**\n-# {pair}  {code}'


def invitation(doc, marker):
    if doc.get('practice'):
        embed = discord.Embed(title='Solo practice', description=challenge_text(doc), color=ACCENT)
        embed.set_footer(text=marker)
        return embed
    home, away = doc['entries']
    player = f'<@{away["users"][0]}>' if away['users'] else 'Open seat'
    state = doc['state']
    mode = 'Rated' if doc['rated'] else 'Unrated'
    o = doc['options']
    title = f'{mode} Blitz challenge'
    if doc.get('standard_blitz'):
        title += f' ({division_label(doc["lineup"])})'
    embed = tables.TableEmbed(title=title, color=ACCENT,
        description=f'<@{home["users"][0]}> vs {player}\n{summary(o)}')
    embed.attach(tables.lineup(o['blitz']))
    if state == 'invited':
        note = f'Expires <t:{int(doc["expires_at"])}:R>.'
    else:
        note = doc.get('fixture', {}).get('error') or {
            'queued': 'Both players are ready.',
            'expired': 'Invitation expired.', 'cancelled': 'Invitation closed.',
        }.get(state, state.title())
    embed.description += f'\n{note}'
    embed.set_footer(text=marker)
    return embed


def rules(match=None):
    if match and match.context.get('kind') == 'practice':
        embed = tables.TableEmbed(title='Solo practice', color=ACCENT,
            description=f'{summary(vars(match))}. Your rating stays the same.')
        embed.attach(tables.lineup(match.blitz))
        pause = match.blitz['pause']
        timing = ''
        if len(match.blitz['ratings']) > 1:
            timing = (f'The next problem opens {pause}s after the bot confirms a solve. Breaks count toward the time limit. '
                      if pause else 'The next problem opens immediately after a solve. ')
        embed.add_field(name='Reroll or skip', inline=False, value=(
            timing + 'Reroll replaces the problem at the same rating and points. '
            'Skip moves on for zero points and discards pending submissions. Both refund time spent on the problem.'))
        return embed
    embed = tables.TableEmbed(title='Blitz rules', color=ACCENT,
        description='Race on the same problem. Submit on Codeforces with your linked handle.')
    embed.add_field(name='Scoring', inline=False,
        value='First correct submission takes the points. Wrong answers cost nothing. '
              'If two submissions land in the same second, the smaller submission ID wins.')
    embed.add_field(name='Time limit', inline=False,
        value='When the bot confirms an AC, the clock resets to the time left at submission. '
              'The break starts then and counts toward the time limit. '
              'The match ends when time runs out or the last problem is solved. '
              'Highest score wins. Equal scores draw.')
    if match:
        if match.demo:
            embed.description = 'Use the buttons to simulate submissions. No ratings or match results are saved.'
        embed.add_field(name='Reading the board', inline=False, value=(
            'Gray marks the open problem. **=** is the score. '
            '**+** means first try, **+2** means solved after two failed attempts, '
            'and **-2** means two failed attempts so far. '
            'Times are hours and minutes. Choose **Solves** for minutes and seconds.' +
            (' Players can also resign there.' if playing(match) and not match.demo and not duel_users(match) else '')))
        if duel_users(match):
            embed.add_field(name='Pause and resume', inline=False, value=(
                'Both players must agree. Moderators can act immediately and only staff can lift a moderator pause.'))
            embed.add_field(name='Reroll', inline=False, value=(
                'Both players must agree in the thread. The clock pauses while the bot finds a new problem '
                'of the same rating. A replacement restores the time left when that problem opened.'))
        if not match.demo and match.context.get('board_channel') and match.feed_on:
            embed.add_field(name='Match thread', value=(
                f'Follow verdicts, test numbers and solves in <#{match.channel_id}>.'), inline=False)
        embed.description += '\n' + summary(vars(match))
        embed.attach(tables.lineup(match.blitz))
    if not match or not match.demo:
        embed.set_footer(text='No outside help or AI. Only rated matches affect Blitz Elo.')
    return embed


def scoreline(match):
    totals = scores(match)
    if match.context.get('kind') == 'practice':
        return f'**{clean(match.teams["blue"].shown)}**  {totals["blue"]}/{point_label(sum(match.blitz["points"]))}'
    return '　'.join(f'{DOT[side]} **{clean(team.shown)}**  `{totals[side]}`'
                     for side, team in match.teams.items())


def board_header(match, board, active, frame):
    solo = match.context.get('kind') == 'practice'
    scheduled = match.state == 'scheduled'
    if solo:
        player = board.players[0]
        title = 'Solo practice'
        if not scheduled:
            title += f'   {player.points}/{point_label(sum(board.points))}'
        else:
            title += f' for {clean(player.name)}'
    else:
        left, right = board.players
        middle = 'vs' if scheduled else f'{left.points} – {right.points}'
        title = f'{clean(left.name)}  {middle}  {clean(right.name)}'
    if frame:
        meta = f'Playtest (Unrated)   {clock(match, frame.now)} / {clock(match, match.ends_at)}'
    elif match.demo:
        meta = 'Demo with simulated solves'
    else:
        key = match.context.get('lineup')
        meta = clean(division_label(key or '')) if solo else duel_title(match.context.get('rated'), key)
        if timing.paused(match):
            remaining = int(match.ends_at - match.context['paused_at'])
            meta += f'   {remaining // 60}:{remaining % 60:02d} left'
        elif waiting(match) and match.next_at <= time.time():
            remaining = int(match.ends_at - match.next_at)
            meta += f'   {remaining // 60}:{remaining % 60:02d} left'
        elif active:
            meta += f'   Ends <t:{int(match.ends_at)}:R>'
        elif scheduled:
            meta += f'   {summary(vars(match))}'
    return f'**{title}**' + (f'\n-# {meta.strip()}' if meta.strip() else '')


def scoreboard(view, box, match, *, frame=None, inline_link=False):
    """Use the same score snapshot for the heading and standings image."""
    active = playing(match)
    board = Board.snapshot(match, active, ranks=board_ranks(getattr(view, 'cog', None), match))
    box.add_item(discord.ui.TextDisplay(board_header(match, board, active, frame)))
    tile = current(match) if active else None
    status = discord.ui.TextDisplay(stage(match, frame=frame, active=active))
    if inline_link and tile:
        p = tile.problem
        link = discord.ui.Button(label=f'Open {p.contest_id}{p.index}', url=p.url)
        box.add_item(discord.ui.Section(status, accessory=link))
    else:
        box.add_item(status)
    if match.tiles:
        view.standings = board
        add_table(box, board)
    return tile


def result(match):
    if match.state == 'cancelled':
        return 'Match cancelled'
    if match.context.get('kind') == 'practice':
        return 'Practice complete'
    return f'{clean(match.teams[match.winner].shown)} wins' if match.winner else 'Draw'


def playing(match):
    return (match.state == 'active' and not timing.paused(match) and not timing.delivering(match)
            and (match.demo or time.time() < match.ends_at))


def details(match, *, simulated=False):
    solo = match.context.get('kind') == 'practice'
    embed = tables.TableEmbed(title='Solve times', description=scoreline(match), color=ACCENT)
    rows = []
    board = Board.snapshot(match, playing(match))
    for i, tile in enumerate(match.tiles):
        if timing.delivering(match) and i == len(match.events):
            break
        p = tile.problem
        link = clean(p.name) if simulated else f'[{p.contest_id}{p.index}](<{p.url}>)'
        if tile.owner:
            event = match.events[i]
            winner = '' if solo else f'{DOT[tile.owner]} {clean(match.teams[tile.owner].shown[:32])}  '
            when = 'Moderator award' if event.get('action') == 'award' else clock(match, event['time'])
            who = f'{winner}{point_label(event["points"])}  {when}'
        elif i < len(match.events) and match.events[i].get('action') == 'void':
            who = 'Voided by a moderator'
        elif i < len(match.events) and match.events[i].get('action') == 'skip':
            who = 'Skipped'
        elif timing.paused(match):
            who = 'Finding a replacement' if match.context.get('reroll') else 'Paused'
        elif playing(match):
            who = 'In play'
        elif match.state in ('active', 'settling'):
            who = 'Checking verdicts'
        else:
            who = 'Unsolved'
        marks = ' '.join((f'`{mark}`' if solo else f'{DOT[player.side]} `{mark}`') for player in board.players
                         if (mark := board.mark(player, i)) and mark not in ('skip', 'void', 'mod'))
        suffix = f'  {marks}' if marks and (tile.blitz_wrong or not tile.owner) else ''
        rows.append(f'**{LETTERS[i]}**  {link} ({p.rating})   {who}{suffix}')
    heading = 'Problems and solve times (mm:ss)' if solo else 'First solves and elapsed time (mm:ss)'
    for i in range(0, len(rows), 4):
        embed.add_field(name=heading if i == 0 else 'Continued',
                        value='\n'.join(rows[i:i+4]), inline=False)
    if not rows:
        embed.attach(tables.lineup(match.blitz))
    if match.last_poll and not match.demo:
        embed.set_footer(text='Last Codeforces check')
        embed.timestamp = datetime.fromtimestamp(match.last_poll, tz=timezone.utc)
    return embed


def attempt_line(match, index, side, stamp, verdict):
    who = clean(match.teams[side].shown)
    problem = match.tiles[index].problem
    # Only link the task. A submission link can expose a player's source.
    task = f'[{LETTERS[index]}](<{problem.url}>)'
    if match.context.get('kind') == 'practice':
        return f'{clock(match, stamp)}  {task} ({problem.rating})  {verdict}'
    return f'{clock(match, stamp)} {DOT[side]} **{who}**  {task} ({problem.rating})  {verdict}'


def final_line(match):
    note = ' by resignation' if match.finish_reason == 'resignation' and match.winner else ''
    return f'**{result(match)}{note}**\n{scoreline(match)}'


def score_feed(match, verdicts=()):
    """Queue judged attempts before the solve that closed the problem."""
    if not match.feed_on or match.demo:
        return []
    lines = []
    seen = set(match.feed_seen)
    for index, side, submission in verdicts:
        sid = submission['id']
        if sid in seen:
            continue
        seen.add(sid)
        match.feed_seen.append(sid)
        code = VERDICT_CODES.get(submission['verdict'])
        detail = verdict_text(submission)
        verdict = f'**{code}** · {detail}' if code else detail
        text = attempt_line(match, index, side, submission['creationTimeSeconds'], verdict)
        lines.append(Attempt(sid, '-# ' + text))
    users = duel_users(match)
    for index in range(match.feed_events, len(match.events)):
        event = match.events[index]
        if event.get('action') in ('award', 'void'):
            continue  # A moderator ruling has its own thread notice, never an AC.
        if event.get('action') == 'skip':
            lines.append(attempt_line(match, index, 'blue', event['time'], 'Skipped'))
        else:
            line = attempt_line(match, index, event['team'], event['time'], f'**AC** · {point_label(event["points"])}')
            notification = ''
            # If this AC ends the duel, the final board carries the one ping.
            closing = match.state in ('finished', 'cancelled') and index == len(match.events) - 1
            if users and not closing:
                tags = '   ' + player_tags(users)
                line += tags
                notification = f'**{event["square"]} solved** · {scoreline(match)}' + tags
            lines.append(Attempt(event['submission_id'], line, notification))
    match.feed_events = len(match.events)
    if match.state == 'finished' and not match.feed_result:
        lines.append(final_line(match))
        match.feed_result = True
    return lines


def stage(match, *, frame=None, active=None):
    index = len(match.events)
    if match.state == 'scheduled':
        solo = match.context.get('kind') == 'practice'
        if match.context.get('duel_countdown'):
            if not match.reserve:
                return '**Finding problems…**'
            if match.scheduled_at <= time.time():
                return '**Opening problem A…**'
        return f'**{start_text(match.scheduled_at, solo=solo)}**'
    if match.state == 'cancelled':
        if match.finish_reason == 'technical-rematch':
            return '**Rematch approved**\n-# Ratings unchanged. Waiting for staff to schedule the replay.'
        return '**Match cancelled**\n-# Ratings unchanged'
    if match.state == 'finished':
        reason = {'time': 'Time expired', 'resignation': 'Resignation' if match.winner else 'Ended early',
                  'lineup-complete': 'All problems closed',
                  'all-solved': 'All problems solved'}.get(match.finish_reason, 'Final score')
        changes = match.context.get('result', {}).get('changes', {})
        rating = '   '.join(f'<@{uid}> {row["after"]} ({row["delta"]:+d})' for uid, row in changes.items())
        if match.finished_at and match.starts_at:
            solved = sum(t.owner is not None for t in match.tiles)
            prefix = '' if match.finish_reason in ('all-solved', 'lineup-complete') else reason + '. '
            verb = 'scored' if any(e.get('action') == 'award' for e in match.events) else 'solved'
            reason = f'{prefix}{solved} of {len(match.blitz["points"])} {verb} in {clock(match, match.finished_at)}.'
        return f'**{result(match)}**\n-# {reason}' + (f'\n-# Blitz Elo  {rating}' if rating else '')
    if timing.delivering(match):
        return '**Updating the board…**\n-# Clock paused'
    if timing.paused(match):
        if match.context.get('reroll'):
            return f'**Finding a new problem {LETTERS[index]}…**\n-# Clock paused'
        label = 'Paused' if match.context.get('player_pause') else 'Paused by a moderator'
        return f'**{label}**\n-# Submissions during the pause won’t count.'
    if waiting(match) and match.next_at <= time.time():
        return f'**Opening problem {LETTERS[index]}…**\n-# Clock paused'
    if match.state == 'settling' or not (playing(match) if active is None else active):
        return '**Checking final submissions…**'
    if match.next_at is not None:
        if match.next_at >= match.ends_at:
            return '**No time for another problem**\n-# The score becomes final at the deadline.'
        eta = f'after {match.blitz["pause"]}s' if match.demo else f'<t:{int(match.next_at)}:R>'
        if frame:
            eta = f'in {int(match.next_at - frame.now)}s'
        if not match.demo and match.next_at <= time.time():
            return '**Opening the next problem…**'
        e = match.events[-1]
        if e.get('action') == 'void':
            return f'**Problem {e["square"]} voided**\nProblem {LETTERS[index]} opens {eta}'
        action = 'Solved' if match.context.get('kind') == 'practice' else f'{clean(match.teams[e["team"]].shown)} won'
        return (f'**{action} {e["square"]} for {point_label(e["points"])}**\n'
                f'Problem {LETTERS[index]} opens {eta}')
    p = current(match).problem
    name = discord.utils.escape_markdown(p.name[:110], ignore_links=False).replace('[', r'\[').replace(']', r'\]')
    title = f'{LETTERS[index]}. {name}'
    if not frame and not match.demo:
        title = f'[{title}](<{p.url}>)'
    points = match.blitz["points"][index]
    progress = f'Problem {index + 1} of {len(match.blitz["points"])}'
    return f'**{title}**\n-# {progress}  ·  Rating {p.rating} ({point_label(points)})'
