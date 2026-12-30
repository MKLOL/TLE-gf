"""Blitz standings image and text fallback for Discord."""
from __future__ import annotations

import asyncio
import logging
from contextlib import closing
from dataclasses import dataclass, replace
from functools import lru_cache
from io import BytesIO
from pathlib import Path

import discord
from PIL import Image, ImageDraw, ImageFont

from tle.blitz.feed import clock

from . import judge
from .rank_colors import draw_label
from .rules import LETTERS

MAC_FONTS = Path('/System/Library/Fonts')
SOLVED = '#A0FFAE'
SOLVED_BG = '#14573E'
UNSOLVED_ATTEMPTS = '#FFABAB'
ATTEMPT_BG = '#752D37'
TEXT = '#F1F2F5'
ACTIVE_BG = '#383C45'
GRID = '#42464F'
SCALE = 2
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Standing:
    side: str
    name: str
    points: int
    wrong: tuple
    rank: str | None = None


@dataclass(frozen=True)
class Board:
    """Snapshot only public data. Never send the problem pool to a renderer."""
    players: tuple
    points: tuple
    solves: tuple
    active: int | None
    filename = 'standings.png'

    @classmethod
    def for_solve(cls, match, submission_id, *, ranks=None):
        """Rebuild the standings at this solve, even if delivery was delayed."""
        for count, event in enumerate(match.events, 1):
            if event.get('submission_id') == submission_id:
                if count == len(match.blitz['points']):
                    return None  # The final result already carries this board.
                then = replace(match, events=match.events[:count], tiles=match.tiles[:count], winner=None)
                return cls.snapshot(then, False, ranks=ranks)
        return None

    @classmethod
    def snapshot(cls, match, playing, *, ranks=None):
        totals = judge.scores(match)
        order = sorted(totals, key=lambda k: -totals[k])
        # A player may resign while ahead. Rank by the actual result in that case.
        if match.winner:
            order.sort(key=lambda k: k != match.winner)

        def attempts(side):
            return tuple(None if t.blitz_wrong is None else t.blitz_wrong.get(side, 0)
                         for t in match.tiles)

        ranks = ranks or {}
        players = tuple(Standing(k, ' '.join(match.teams[k].shown.split())[:80], totals[k], attempts(k), ranks.get(k))
                        for k in order)
        solves = tuple((e['team'], e['action'] if e.get('action') in ('award', 'void')
                        else clock(match, e['time']).strip('`')) for e in match.events)
        active = len(solves) if playing and judge.current(match) else None
        return cls(players, tuple(match.blitz['points']), solves, active)

    def render(self):
        return render(self)

    def mark(self, player, i):
        if i >= len(player.wrong):
            return ''
        if i < len(self.solves) and self.solves[i][0] is None:
            return 'void' if self.solves[i][1] == 'void' else 'skip'
        solved = i < len(self.solves) and self.solves[i][0] == player.side
        if solved and self.solves[i][1] == 'award':
            return 'mod'
        wrong = player.wrong[i]
        if wrong is None:
            return 'AC' if solved else ''  # Old games didn't record unsuccessful attempts.
        if solved:
            return f'+{wrong}' if wrong else '+'
        return f'-{wrong}' if wrong else ''

    def bands(self):
        # Keep columns readable on a phone even for a 12-problem custom lineup.
        count = len(self.points)
        size = count if count <= 7 else (count + 1) // 2
        return [range(i, min(count, i + size)) for i in range(0, count, size)]

    def text(self):
        lines = []
        for band in self.bands():
            width = max(2, *(len(self.mark(p, i)) for p in self.players for i in band))
            lines.append('Name      = ' + ' '.join(LETTERS[i].rjust(width) for i in band))
            lines.append(' ' * 12 + ' '.join(str(self.points[i]).rjust(width) for i in band))
            for p in self.players:
                name = p.name.replace('`', "'")[:6]
                cells = ' '.join(self.mark(p, i).rjust(width) for i in band)
                lines.append(f'{name:<6} {p.points:>4} ' + cells)
        return '```\n' + '\n'.join(lines) + '\n```\n-# `+` solved, `+2` solved after two misses, `-2` two misses'


def table_time(elapsed):
    """The spectator ranklist shows HH:MM. Solves retains seconds."""
    minutes = int(elapsed.partition(':')[0])
    return f'{minutes // 60:02d}:{minutes % 60:02d}'


def typeface(size, bold, handle):
    """Use the Codeforces font stack from the host without shipping system fonts."""
    if handle:
        # Codeforces community.css, .rated-user
        for family in ('Helvetica Neue', 'Helvetica'):
            try:
                face = ImageFont.truetype(str(MAC_FONTS / (family.replace(' ', '') + '.ttc')), size, index=1)
                if face.getname() == (family, 'Bold'):
                    return face
            except OSError:
                pass
    # Codeforces clear.css uses Verdana, Arial for table text, scores and times.
    # The same faces use short filenames on Windows and Linux.
    verdana = ('Verdana', 'verdanab.ttf' if bold else 'verdana.ttf')
    arial = ('Arial', 'arialbd.ttf' if bold else 'arial.ttf')
    for family, short in ((arial, verdana) if handle else (verdana, arial)):
        name = family + (' Bold.ttf' if bold else '.ttf')
        for source in (str(MAC_FONTS / 'Supplemental' / name), name, short):
            try:
                return ImageFont.truetype(source, size)
            except OSError:
                pass
    try:
        return ImageFont.truetype('DejaVuSans-Bold.ttf' if bold else 'DejaVuSans.ttf', size)
    except OSError:
        # TLE already ships Matplotlib with DejaVu Sans on minimal Linux hosts.
        from matplotlib import get_data_path
        name = 'DejaVuSans-Bold.ttf' if bold else 'DejaVuSans.ttf'
        return ImageFont.truetype(str(Path(get_data_path()) / 'fonts' / 'ttf' / name), size)


@lru_cache(maxsize=64)
def render(board):
    """Dark version of the Codeforces Blitz spectator ranklist, at 2x."""
    bands = board.bands()
    name_end = 108 if max(len(p.name) for p in board.players) <= 10 else 148
    first = name_end + (52 if max(p.points for p in board.players) >= 100 else 39)
    # Keep short custom games readable without stretching a single problem
    # across the whole board. Seven-problem standings retain their width.
    width = min(560, max(260, first + 80 * len(bands[0])))
    band_height = 42 + 39 * len(board.players)
    height = band_height * len(bands) + 5 * (len(bands) - 1)
    image = Image.new('RGB', (width*SCALE, height*SCALE), '#17191E')
    draw = ImageDraw.Draw(image)
    fonts = {}

    def font(size, bold, handle):
        key = (size, bold, handle)
        if key not in fonts:
            fonts[key] = typeface(round(SCALE*size), bold, handle)
        return fonts[key]

    def label(x, y, text, color, size, bold=False, *, left=False, limit=None, handle=False, rank=None):
        text = str(text)
        face = font(size, bold, handle)
        if limit:
            while size > 11 and face.getlength(text) > limit*SCALE:
                size -= 1
                face = font(size, bold, handle)
            if face.getlength(text) > limit*SCALE:
                while text and face.getlength(text + '…') > limit*SCALE:
                    text = text[:-1]
                text += '…'
        px, py = round(SCALE*x), round(SCALE*y)
        draw_label(draw, (px, py), text, font=face, fill=color, anchor='lm' if left else 'mm', rank=rank)

    def fill(x, y, w, h, color):
        draw.rectangle([x*SCALE, y*SCALE, (x+w)*SCALE-1, (y+h)*SCALE-1], fill=color)

    for n, band in enumerate(bands):
        top = (band_height + 5)*n
        edges = [first + round((width-first)*i/len(band)) for i in range(len(band)+1)]
        fill(0, top, width, band_height, '#202227')
        fill(0, top+42, width, 39, '#282B31')
        label(9, top+21, 'Name', TEXT, 13, True, left=True)
        middle = (name_end + first) / 2
        label(middle, top+21, '=', TEXT, 13, True)
        for row, player in enumerate(board.players):
            y = top + 61 + 39*row
            label(13, y, player.name, TEXT, 13, True, left=True,
                  limit=name_end-20, handle=True, rank=player.rank)
            label(middle, y, player.points, TEXT, 13, limit=first-name_end-6)
        for i, x, right in zip(band, edges, edges[1:]):
            w = right-x
            center = x+w/2
            if i == board.active:
                fill(x, top, w, 42, ACTIVE_BG)
            label(center, top+13, LETTERS[i], TEXT, 13, True)
            label(center, top+29, board.points[i], TEXT, 10, True)
            for row, player in enumerate(board.players):
                y = top + 61 + 39*row
                mark = board.mark(player, i)
                if mark in ('skip', 'void'):
                    label(center, y, mark, '#A9AFBB', 11, limit=w-3)
                elif mark == 'mod':
                    fill(x, y-19, w, 39, SOLVED_BG)
                    label(center, y, mark, SOLVED, 11, True, limit=w-3)
                elif mark.startswith('-'):
                    fill(x, y-19, w, 39, ATTEMPT_BG)
                    label(center, y, mark, UNSOLVED_ATTEMPTS, 13, True, limit=w-3)
                elif mark:
                    fill(x, y-19, w, 39, SOLVED_BG)
                    label(center, y-7, mark, SOLVED, 13, True, limit=w-3)
                    label(center, y+8, table_time(board.solves[i][1]), TEXT, 10, limit=w-3)
        # Discord clips gallery corners at different radii on different clients.
        # Only draw inner dividers so there is no frame or accent line to clip.
        for x in [name_end, *edges[:-1]]:
            fill(x, top, 1, band_height, GRID)
        for y in range(42, band_height, 39):
            fill(0, top+y, width, 1, GRID)
    stream = BytesIO()
    image.save(stream, format='PNG', compress_level=5)
    return stream.getvalue()


def add_table(box, table):
    box.add_item(discord.ui.MediaGallery().add_item(media='attachment://' + table.filename))


def as_text(view, table):
    box = view.children[0]
    items = box.children
    box.clear_items()
    for item in items:
        box.add_item(discord.ui.TextDisplay(table.text())
                     if isinstance(item, discord.ui.MediaGallery) else item)
    if hasattr(view, 'standings'):
        view.standings = None
    else:
        view.table = None


async def deliver(send, view=None, *, edit=False, table=None, **kwargs):
    """Send a board, setup gallery or embed with a fresh upload for this request."""
    kwargs.setdefault('allowed_mentions', discord.AllowedMentions.none())
    if view is not None:
        kwargs['view'] = view
    embed = kwargs.get('embed')
    if table is None:
        table = getattr(embed, 'table', None) or getattr(view, 'table', None) or getattr(view, 'standings', None)
    if table:
        try:
            data = await asyncio.get_running_loop().run_in_executor(None, table.render)
        except Exception:
            log.warning('Could not render %s, using text', table.filename, exc_info=True)
        else:
            with closing(discord.File(BytesIO(data), filename=table.filename)) as image:
                try:
                    payload = {'attachments': [image]} if edit else {'file': image}
                    return await send(**kwargs, **payload)
                except discord.HTTPException as exc:
                    # A rejected upload is safe to retry. Never double-post on
                    # ambiguous failures such as transport errors or a timeout.
                    if exc.code not in (50013, 40005) and exc.status != 413:
                        raise
                    log.warning('Blitz image upload rejected (%s), using text', exc.code)
        if embed is not None:
            fallback = discord.Embed.from_dict(embed.to_dict()).set_image(url=None)
            fallback.description = ((fallback.description or '') + '\n' + table.text()).strip()
            kwargs['embed'] = fallback
        elif view is not None:
            as_text(view, table)
        else:
            kwargs['content'] = (kwargs.get('content', '') + '\n' + table.text()).strip()
    if edit:
        kwargs['attachments'] = []
    return await send(**kwargs)
