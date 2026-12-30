"""Compact, public Blitz tables for Discord embeds and setup panels."""
from dataclasses import dataclass
from functools import lru_cache
from io import BytesIO

import discord
from PIL import Image, ImageDraw

from tle.util._cf_api_types import rating2rank

from . import rules, season
from .rank_colors import draw_label
from .standings import GRID, SCALE, TEXT, typeface

MUTED = '#A9AFBB'
MINT = '#74E1AE'


@dataclass(frozen=True)
class Table:
    filename: str
    headers: tuple
    widths: tuple
    rows: tuple
    bands: tuple = ()
    column_types: tuple = ()
    row_types: tuple = ()

    def text(self):
        """Keep the numbers available if Discord refuses the upload."""
        if self.bands:
            lines = [f'**{key} ({band})**  ' + '  '.join(row[i] for row in self.rows)
                     for i, (key, band) in enumerate(zip(self.headers, self.bands)) if band]
            lines.append('**Points**  ' + '  '.join(row[-1] for row in self.rows))
            return '\n'.join(lines)
        widths = [max(map(len, col)) for col in zip(self.headers, *self.rows)]
        lines = ['  '.join(value.center(w) for value, w in zip(row, widths))
                 for row in (self.headers, *self.rows)]
        return '```\n' + '\n'.join(lines) + '\n```'

    @lru_cache(maxsize=64)
    def render(self):
        """Scale once at the point of drawing. Only immutable, visible values enter the cache."""
        stream = BytesIO()
        self._image().save(stream, format='PNG', compress_level=5)
        return stream.getvalue()

    def _image(self):
        width = sum(self.widths)
        compact = bool(self.row_types) or 'rating' in self.column_types
        head, step = (30, 28) if compact else (49 if self.bands else 36, 32)
        height = head + len(self.rows) * step
        image = Image.new('RGB', (width * SCALE, height * SCALE), '#202227')
        draw = ImageDraw.Draw(image)
        fonts = {}

        def label(x, y, value, size=15, bold=False, color=TEXT, anchor='mm', limit=None, rank=None):
            while True:
                if (size, bold) not in fonts:
                    fonts[size, bold] = typeface(size * SCALE, bold, False)
                face = fonts[size, bold]
                if not limit or size == 8 or face.getlength(value) <= limit * SCALE:
                    break
                size -= 1
            draw_label(draw, (round(x * SCALE), round(y * SCALE)), value,
                       fill=color, font=face, anchor=anchor, rank=rank, legendary_initial=TEXT)

        for i in range(0, len(self.rows), 2):
            top = head + i * step
            draw.rectangle((0, top * SCALE, image.width - 1, (top + step) * SCALE - 1), fill='#282B31')
        for i in range(len(self.rows)):
            top = (head + i * step) * SCALE
            draw.line((0, top, image.width, top), fill=GRID, width=SCALE)

        x = 0
        for j, (header, w) in enumerate(zip(self.headers, self.widths)):
            if x:
                draw.line((x * SCALE, 0, x * SCALE, image.height), fill=GRID, width=SCALE)
            mid = x + w / 2
            band = self.bands[j] if self.bands else None
            kind = self.column_types[j] if self.column_types else None
            label(mid, 16 if band else head / 2, header, 14, True, limit=w-8)
            if band:
                label(mid, 34, band, 11, color=MUTED, limit=w-6)
            for i, row in enumerate(self.rows):
                value = row[j]
                y = head + (i + 0.5) * step
                row_type = self.row_types[i] if self.row_types and j else None
                if kind == 'rate':
                    # Keep the numerical value aligned even at 0% and 100%.
                    start, end = (x + 12) * SCALE, (x + w - 78) * SCALE
                    length = round((end - start) * float(value[:-1]) / 100)
                    for span, color in ((end - start, '#434853'), (length, MINT)):
                        if span:
                            draw.rounded_rectangle((start, (y-3)*SCALE, start + span - 1, (y+3)*SCALE-1),
                                                   radius=min(3*SCALE, span // 2), fill=color)
                    label(x+w-11, y, value, 14, anchor='rm')
                elif kind == 'ratio':
                    won, played = value.split('/')
                    label(mid-7, y, won, anchor='rm', limit=w/2-11)
                    label(mid, y, '/', color=MUTED)
                    label(mid+7, y, played, anchor='lm', limit=w/2-11)
                else:
                    color = MUTED if value == '—' else TEXT
                    is_rating = row_type == 'rating' or kind == 'rating' or band
                    rank = rating2rank(int(value)).title if is_rating else None
                    size = 14 if self.bands or compact else 15
                    bold = j == 0 or compact or bool(self.bands)
                    label(mid, y, value, size, bold, color, limit=w-6, rank=rank)
            x += w
        return image


def stats(records):
    rows = []
    for letter, (played, won, seconds, timed) in sorted(records.items()):
        average = '—'
        if timed:
            minutes, remainder = divmod(round(seconds / timed), 60)
            average = f'{minutes:02}:{remainder:02}'
        rows.append((letter, f'{won}/{played}', f'{won/played:.1%}', average))
    return Table('stats.png', ('Problem', 'Won / Played', 'Win rate', 'Avg. AC'),
                 (88, 128, 160, 96), tuple(rows), column_types=(None, 'ratio', 'rate', None))


class Lineup(Table):
    def _image(self):
        # Use the same left-to-right order as the live standings. Split long
        # custom lineups into two balanced strips so four-digit ratings fit.
        n = len(self.rows)
        count = len(self.widths) - 1
        strips = []
        for start in range(0, n, count):
            letters, ratings, points = zip(*self.rows[start:start + count])
            header = (self.headers[0], *letters)
            rows = ((self.headers[1], *ratings), (self.headers[2], *points))
            cell, extra = divmod(sum(self.widths[1:]), len(letters))
            widths = (self.widths[0],) + tuple(cell + (j < extra) for j in range(len(letters)))
            strips.append(Table(self.filename, header, widths, rows, row_types=('rating', None))._image())
        if len(strips) == 1:
            return strips[0]
        top, bottom = strips
        image = Image.new('RGB', (top.width, top.height + bottom.height + 5*SCALE), '#17191E')
        image.paste(top)
        image.paste(bottom, (0, top.height + 5*SCALE))
        return image


def lineup(config):
    rows = tuple((letter, str(rating), str(points))
                 for letter, rating, points in zip(rules.LETTERS, config['ratings'], config['points']))
    # A one- or two-column strip is nearly square. Discord enlarges it
    # until the rating dwarfs the rest of the editor. Use a compact list.
    if len(rows) <= 3:
        return Table('lineup.png', ('Problem', 'Rating', 'Points'), (86, 82, 72), rows,
                     column_types=(None, 'rating', None))
    count = len(rows) if len(rows) <= 7 else (len(rows) + 1) // 2
    return Lineup('lineup.png', ('Problem', 'Rating', 'Points'), (80,) + (52,) * count, rows)


def divisions():
    keys = season.DIVISIONS
    bands = tuple(map(season.band, keys))
    levels = tuple(zip(*(rules.DIVISION_RATINGS[key] for key in keys)))
    rows = tuple((letter, *map(str, ratings), str(points))
                 for letter, ratings, points in zip(rules.LETTERS, levels, rules.cup_points(len(levels))))
    headers = ('Problem', *map(season.division_label, keys), 'Points')
    return Table('divisions.png', headers, (86, 81, 81, 81, 81, 76), rows, ('', *bands, ''))


class TableEmbed(discord.Embed):
    """Store the data alongside the embed until the request creates its file."""
    table = None

    def attach(self, table):
        self.table = table
        self.set_image(url='attachment://' + table.filename)
        return self
