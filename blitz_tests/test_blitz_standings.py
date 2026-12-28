"""Exercise image and text delivery using real Discord payload serialization."""
import json
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest
from discord.webhook.async_ import interaction_message_response_params
from PIL import Image

from blitz_tests.helpers import button, click, make_panel, run_modal, tap
from tle.blitz import display, rules, standings
from tle.blitz.simulation.scenarios import scenarios
from tle.blitz.simulation.session import Session, settings

KEY = (1, 2, 3)


def test_lead_changes_and_private_problems():
    game = Session(KEY, settings('blitz'))
    script = next(s for name, _, s in scenarios(game.match) if name == 'Race for F')
    row = game.edited('run', script)
    assert row.frame.elapsed == 21*60 + 18
    short = Session(KEY, settings('blitz', minutes=10))
    assert all(name != 'Race for F' for name, _, _ in scenarios(short.match))
    board = standings.Board.snapshot(row.match, True)
    assert board.players[0].points == 13 and board.players[0].name == 'Red'
    assert board.active == 5 and board.points[5] == 10
    assert board.solves[0] == ('red', '01:32')
    assert board.mark(board.players[0], 0) == '+'
    assert 'Sample' not in board.text()
    png = standings.render(board)
    with Image.open(BytesIO(png)) as im:
        assert im.size == (1120, 240) and im.format == 'PNG'
        assert im.getpixel((300, 118)) == (20, 87, 62)  # Red solved A.
        assert im.getpixel((1000, 118)) == (40, 43, 49)
        assert im.getpixel((1000, 196)) == (32, 34, 39)
        assert im.getpixel((922, 1)) == (56, 60, 69)  # F open
        assert (241, 242, 245) in {rgb for _, rgb in im.crop((900, 0, 990, 77)).getcolors(10000)}
    for step in ['b', 'next', 'r']:
        row = row.edited('run', step)
        board = standings.Board.snapshot(row.match, True)
        assert standings.render(board) != png
        if step == 'b':
            assert board.active is None and board.players[0].name == 'Blue'
        elif step == 'next':
            assert board.active == 6
        else:
            assert board.active is None and board.players[0].points == 25
    assert row.match.winner == 'red'


@pytest.mark.parametrize('n', range(1, 13))
def test_custom_names_long_matches_and_points(n):
    row = Session(KEY, rules.options([800]*n, [99]*n, pause=0, minutes=240))
    row.match.teams['red'].name = 'W'*80
    row.match.teams['blue'].name = 'xx```' + '_'*50
    row = row.edited('time', '239m59s').edited('run', 'r'*n)
    board = standings.Board.snapshot(row.match, False)
    assert board.players[0].points == n*99 and board.players[0].side == 'red'
    assert board.solves[-1] == ('red', '239:59')
    assert board.text().count('```') == 2
    with Image.open(BytesIO(standings.render(board))) as image:
        assert image.height == (240 if n <= 7 else 490)
        if n <= 3:
            assert 520 <= image.width <= 880
        else:
            assert 960 <= image.width <= 1120
    assert all(len(field.value) <= 1024 for field in display.details(row.match, simulated=True).fields)


@pytest.mark.asyncio
async def test_updates_replace_attachments_and_buttons_keep_working():
    records = []

    async def submit(view, **kwargs):
        edit = 'attachments' in kwargs
        with interaction_message_response_params(type=7 if edit else 4, view=view, **kwargs) as body:
            data = json.loads(body.multipart[0]['value'])['data']
            assert data['flags'] & (1 << 15)
            assert len(body.files) == len(data['attachments']) == 1
            filename = data['attachments'][0]['filename']
            gallery, = [part for part in data['components'][0]['components'] if part['type'] == 12]
            item, = gallery['items']
            assert item['media']['url'] == 'attachment://' + filename
            # Descriptions on either part can add an ALT badge over the table.
            assert 'description' not in item
            assert 'description' not in data['attachments'][0]
            assert not data['allowed_mentions']['parse']
            records.append(body.files[0].fp.read())
        return 100

    panel = make_panel()
    for action in (None, 'Blue AC', 'Skip break', 'Red AC', 'Reset'):
        if action:
            panel = await tap(panel, action)
        assert await standings.deliver(submit, panel, edit=bool(action)) == 100
    assert records[0] == records[-1]
    assert len(set(records)) == 4


@pytest.mark.asyncio
@pytest.mark.parametrize('edit', [False, True])
async def test_file_permission_fallback_keeps_controls(edit):
    panel = make_panel()
    error = discord.Forbidden(SimpleNamespace(status=403, reason='Forbidden'),
                              {'code': 50013, 'message': 'Missing Permissions'})
    target = AsyncMock(side_effect=[error, 'ok'])
    assert await standings.deliver(target, panel, edit=edit) == 'ok'
    first, second = (args.kwargs for args in target.await_args_list)
    assert ('attachments' if edit else 'file') in first
    assert second.get('attachments') == ([] if edit else None) and 'file' not in second
    assert panel.total_children_count == len(list(panel.walk_children()))
    assert 'attachment://' not in str(panel.to_components())
    assert 'Name      =' in str(panel.to_components())
    assert 'Blue won A' in str((await tap(panel, 'Blue AC')).to_components())


@pytest.mark.asyncio
async def test_transient_error_does_not_send_a_second_message():
    send = AsyncMock(side_effect=discord.HTTPException(SimpleNamespace(status=502, reason='Gateway'), 'retry'))
    with pytest.raises(discord.HTTPException):
        await standings.deliver(send, make_panel())
    assert send.await_count == 1


@pytest.mark.asyncio
async def test_simulated_solves_no_fake_links_and_no_stale_highlight():
    panel = await run_modal(make_panel(), 'pending b, 10s, r, end')
    assert panel.standings.active is None
    assert 'Open ' not in str(panel.to_components())
    for action in ('Set WA', 'Undo', 'Set AC'):
        panel = await tap(panel, action)
        assert panel.standings.active is None
    interaction = click()
    await button(panel, 'Solves').callback(interaction)
    payload = interaction.response.send_message.call_args.kwargs
    assert payload['ephemeral'] and 'codeforces.com' not in str(payload['embed'].to_dict())
    assert 'Blue' in payload['embed'].fields[0].value
    panel = await tap(panel, 'Reset')
    assert [p.points for p in panel.standings.players] == [0, 0]
    assert panel.standings.active == 0


def test_attempt_marks_are_independent_of_problem_values(monkeypatch):
    row = Session(KEY, settings('blitz')).edited('run', 'wa b, wa r, wa b, 92s, b, next, r, next, wa r')
    board = standings.Board.snapshot(row.match, True)
    assert [(p.name, p.points) for p in board.players] == [('Red', 3), ('Blue', 2)]
    assert [[board.mark(p, i) for i in range(4)] for p in board.players] == [
        ['-1', '+', '-1', ''], ['+2', '', '', '']]
    fallback = board.text()
    assert '+3' not in fallback
    assert fallback.startswith('```\nName ') and '+2' in fallback and '-1' in fallback
    assert not any(text in fallback for text in ('Who', '# Name', 'Accepted', 'Tried', 'Standings'))
    details = display.details(row.match, simulated=True).fields[0].value
    assert '2 pts' in details and '01:32' in details and '`+2`' in details
    calls = []
    mark_colors = {}
    put = standings.ImageDraw.ImageDraw.text

    def trace(self, xy, text, *args, **kwargs):
        calls.append(text)
        if text.startswith(('+', '-')):
            mark_colors[text] = kwargs['fill']
        return put(self, xy, text, *args, **kwargs)

    monkeypatch.setattr(standings.ImageDraw.ImageDraw, 'text', trace)
    standings.render.cache_clear()
    with Image.open(BytesIO(standings.render(board))) as im:
        # Both result colors extend to the dividers, even after wrong attempts.
        for x in (296, 411):
            assert im.getpixel((x, 86)) == im.getpixel((x, 161)) == (117, 45, 55)
            assert im.getpixel((x, 164)) == im.getpixel((x, 239)) == (20, 87, 62)
        assert im.getpixel((295, 100)) == im.getpixel((300, 163)) == (66, 70, 79)
    assert calls[:2] == ['Name', '=']
    assert not set(calls).intersection({'#', 'Accepted', 'Tried', 'Standings', '+3', '–'})
    assert {'+2', '+', '-1', '00:01', '00:02'} <= set(calls)
    assert mark_colors == {'-1': '#FFABAB', '+': '#A0FFAE', '+2': '#A0FFAE'}
    assert standings.table_time('239:59') == '03:59'


def test_legacy_solves_do_not_imply_a_first_try_ac():
    row = Session(KEY, settings('blitz')).edited('run', 'b')
    data = row.match.to_dict()
    del data['tiles'][0]['blitz_wrong']
    board = standings.Board.snapshot(type(row.match).from_dict(data), False)
    assert board.mark(board.players[0], 0) == 'AC'
    assert board.mark(board.players[1], 0) == ''


@pytest.mark.parametrize('count', [1, 7, 12])
def test_discord_corner_mask_cannot_cut_an_outer_border_or_accent(count):
    row = Session(KEY, rules.options([800]*count, pause=0))
    for i in range(count-1):
        row = row.edited('run', 'b')
    board = standings.Board.snapshot(row.match, True)
    assert board.active == count-1
    with Image.open(BytesIO(standings.render(board))) as image:
        # Cell backgrounds run all the way to each corner, even on the last problem.
        for top in ([0] if count <= 7 else [0, 250]):
            last = top + 240 == image.height
            for x in [0, image.width-1]:
                active = last and x != 0
                color = (56, 60, 69) if active else (32, 34, 39)
                for y in (0, 1, 4, 12):
                    assert image.getpixel((x, top+y)) == color
                solved = not last and x != 0
                assert image.getpixel((x, top+120)) == ((20, 87, 62) if solved else (40, 43, 49))
                assert image.getpixel((x, top+239)) == (32, 34, 39)
        # The active fill goes straight to the grid with no underline.
        strip = image.crop((image.width-110, top+77, image.width, top+84))
        assert strip.getcolors() == [(110*7, (56, 60, 69))]
        assert (255, 202, 98) not in {rgb for _, rgb in image.getcolors(1_000_000)}


@pytest.mark.parametrize('bold,filename', [(False, 'verdana.ttf'), (True, 'verdanab.ttf')])
def test_table_fonts_prefer_verdana_with_short_filenames(monkeypatch, bold, filename):
    def load(source, size):
        if source == filename or 'arial' in source.lower():
            return source
        raise OSError('unavailable')

    monkeypatch.setattr(standings.ImageFont, 'truetype', load)
    assert standings.typeface(26, bold, False) == filename


def test_missing_system_fonts_fall_back_to_bundled_font(monkeypatch):
    load = standings.ImageFont.truetype

    def bundled_only(path, *args, **kwargs):
        if '/fonts/ttf/DejaVuSans' not in path:
            raise OSError('unavailable')
        return load(path, *args, **kwargs)

    monkeypatch.setattr(standings.ImageFont, 'truetype', bundled_only)
    assert standings.typeface(26, True, True).getname()[0] == 'DejaVu Sans'
    assert standings.typeface(26, False, False).getname()[0] == 'DejaVu Sans'
