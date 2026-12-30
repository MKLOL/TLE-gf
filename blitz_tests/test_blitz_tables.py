"""Exercise the PNG payloads that Discord receives, including edits and failed uploads."""
import json
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import discord
import pytest
from discord.webhook.async_ import interaction_message_response_params
from PIL import Image, ImageColor, ImageDraw

from blitz_tests import command_harness as harness
from blitz_tests.helpers import click, text
from blitz_tests.test_blitz import game
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import rank_colors, rules, tables
from tle.blitz.board import BlitzBoard
from tle.blitz.standings import deliver, typeface


@pytest.mark.parametrize('count', range(1, 13))
def test_compact_lineup_preserves_letters_ratings_and_points(count):
    config = rules.schedule([3500] * count, [99] * count)
    table = tables.lineup(config)
    assert table.rows[-1] == (rules.LETTERS[count-1], '3500', '99')
    assert table.text().count('3500') == count
    with Image.open(BytesIO(table.render())) as image:
        if count <= 3:
            assert image.size == (480, 60 + 56 * count)
            for i in range(count):
                colors = image.crop((172, 60 + i*56, 336, 116 + i*56)).getcolors(10000)
                assert (255, 0, 0) in {rgb for _, rgb in colors}
            return
        columns = count if count <= 7 else (count + 1) // 2
        assert image.size == (160 + 104 * columns, 172 if count <= 7 else 354)
        for top in ([0] if count <= 7 else [0, 182]):
            # Each band has the rating color in its final cell, even for an odd split.
            colors = image.crop((image.width - 104, top + 60, image.width, top + 116)).getcolors(10000)
            assert (255, 0, 0) in {rgb for _, rgb in colors}


def test_lineup_ratings_use_handle_colors():
    table = tables.lineup(rules.schedule([900, 1200, 1400, 1600, 1900, 2100, 2400]))
    ranks = ('Newbie', 'Pupil', 'Specialist', 'Expert', 'Candidate Master', 'Master', 'Grandmaster')
    with Image.open(BytesIO(table.render())) as image:
        for j, rank in enumerate(ranks):
            x = 160 + j * 104
            colors = image.crop((x, 60, x + 104, 116)).getcolors(10000)
            assert ImageColor.getrgb(rank_colors.PALETTE[rank]) in {rgb for _, rgb in colors}


@pytest.mark.parametrize('ratings', [
    [2400, 2600, 3000],
    [2100, 2300, 2500, 2700, 2900, 3100, 3300],
    [2100, 2300, 2400, 2500, 2600, 2900, 3000, 3100, 3500],
])
def test_high_ratings_keep_rank_colors_and_a_solid_legendary_initial(ratings):
    table = tables.lineup(rules.schedule(ratings))
    with Image.open(BytesIO(table.render())) as image:
        for i, rating in enumerate(ratings):
            if len(ratings) <= 3:
                left, right, top = 172, 336, 60 + i * 56
            else:
                columns = len(table.widths) - 1
                band, col = divmod(i, columns)
                count = min(columns, len(ratings) - band * columns)
                cell = (image.width - 160) / count
                left, right = round(160 + cell * col), round(160 + cell * (col + 1))
                top = 60 + 182 * band
            pixels = image.crop((left, top, right, top + 56))
            colors = {rgb for _, rgb in pixels.getcolors(20000)}
            if rating < 3000:
                expected = ('#FF8C00' if rating < 2300 else '#F57500' if rating < 2400
                            else '#FF3030' if rating < 2600 else '#FF4D6D')
                assert ImageColor.getrgb(expected) in colors and (0, 0, 0) not in colors
            else:
                split = round((pixels.width - typeface(28, True, False).getlength('00')) / 2)
                first = pixels.crop((0, 0, split, pixels.height))
                rest = pixels.crop((split, 0, pixels.width, pixels.height))
                initial = ImageColor.getrgb(tables.TEXT)
                assert (0, 0, 0) not in colors
                assert initial in {rgb for _, rgb in first.getcolors(20000)}
                other = {rgb for _, rgb in rest.getcolors(20000)}
                assert (255, 0, 0) in other and initial not in other


def test_lineup_and_divisions_use_bold_digits(monkeypatch):
    faces = {}
    draw_text = ImageDraw.ImageDraw.text

    def record_font(draw, xy, text, *args, **kwargs):
        font = kwargs['font']
        faces[text] = (font.getname(), font.size)
        return draw_text(draw, xy, text, *args, **kwargs)

    monkeypatch.setattr(ImageDraw.ImageDraw, 'text', record_font)
    bold = typeface(28, True, False)
    for table in (tables.lineup(rules.schedule([900, 1900])),
                  tables.lineup(rules.schedule([900, 1900, 2400, 2600, 3000, 3100, 3500])),
                  tables.divisions()):
        faces.clear()
        table._image()
        values = ['900', '1900', '2']
        if isinstance(table, tables.Lineup):
            values.extend(['3', '000', '12'])
        for value in values:
            assert faces[value] == (bold.getname(), bold.size)


def test_stats_snapshot_and_clock():
    records = {'C': (7, 0, 0, 0), 'B': (1, 1, 7200, 1), 'A': (24, 17, 624, 16)}
    stats = tables.stats(records)
    records.clear()
    assert stats.rows == (('A', '17/24', '70.8%', '00:39'),
                          ('B', '1/1', '100.0%', '120:00'), ('C', '0/7', '0.0%', '—'))
    with Image.open(BytesIO(stats.render())) as image:
        assert image.size == (944, 264)
        # The bars must also distinguish zero from 100% independently of the text.
        mint = (116, 225, 174)
        assert image.getpixel((470, 168)) == mint
        assert image.getpixel((470, 232)) != mint


@pytest.mark.asyncio
@pytest.mark.parametrize('table', [tables.stats({'A': (4, 1, 38, 1)}), tables.divisions(),
    tables.lineup(rules.schedule([800])), tables.lineup(rules.schedule([3500] * 12, [99] * 12))])
async def test_embed_uses_one_inline_png_and_no_alt_badge(table):
    card = tables.TableEmbed(title='Blitz', description='Summary').attach(table)

    async def send(*, ephemeral, **kwargs):
        flags = discord.MessageFlags(ephemeral=ephemeral)
        with interaction_message_response_params(type=4, flags=flags, **kwargs) as body:
            data = json.loads(body.multipart[0]['value'])['data']
            assert not data['allowed_mentions']['parse']
            assert len(body.files) == len(data['attachments']) == 1
            file, = data['attachments']
            assert 'description' not in file and file['filename'] == table.filename
            embed, = data['embeds']
            assert embed['image']['url'] == 'attachment://' + file['filename']
            assert embed['description'] == 'Summary'
            with Image.open(body.files[0].fp) as im:
                assert im.format == 'PNG' and im.width == 2 * sum(table.widths)
                if table.filename == 'lineup.png':
                    count = len(table.rows)
                    assert im.height == (60 + 56 * count if count <= 3 else 172 if count <= 7 else 354)
                else:
                    assert im.height == 2 * (len(table.rows) * 32 + (49 if table.bands else 36))
                im.verify()
        return 1

    assert await deliver(send, embed=card, ephemeral=True) == 1


@pytest.mark.asyncio
async def test_setup_replaces_png_on_change_and_removes_it_on_cancel(monkeypatch, tmp_path):
    bot, _, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        data = await slash(bot, channel, 'practice', custom=True, division='D1')
        assert data['file'].filename == 'lineup.png'
        panel = data['view']
        picker = next(item for item in panel.walk_children() if isinstance(item, discord.ui.Select))
        assert [opt.label for opt in picker.options[:4]] == [
            'Div. 1 (1000–2200)', 'Div. 2 (1000–1900)', 'Div. 3 (900–1700)', 'Div. 4 (900–1500)']
        assert picker.options[0].default and picker.options[2].value == 'D3'
        before = panel.table.render()
        frames = []

        async def edit(**kwargs):
            with interaction_message_response_params(type=7, **kwargs) as body:
                payload = json.loads(body.multipart[0]['value'])['data']
                assert len(body.files) == len(payload['attachments']) == 1
                components = payload['components'][0]['components']
                gallery, = [part for part in components if part['type'] == 12]
                item, = gallery['items']
                assert 'description' not in item and 'description' not in payload['attachments'][0]
                assert item['media']['url'] == 'attachment://lineup.png'
                assert payload['attachments'][0]['filename'] == 'lineup.png'
                frames.append(body.files[0].fp.read())

        request = click()
        request.response.edit_message = edit
        await panel.choose(request, 'preset', 'D2')
        await panel.act(request, 'reset')
        assert frames[0] != before and frames[1] == before
        req = click()
        await panel.act(req, 'cancel')
        assert req.response.edit_message.call_args.kwargs['attachments'] == []


@pytest.mark.asyncio
async def test_rules_and_empty_profile_use_real_command_paths(monkeypatch, tmp_path):
    bot, _, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        await harness.invoke(bot, channel, ';blitz rules')
        payload = channel.sent[-1][1]
        assert payload['file'].filename == 'divisions.png' and 'delete_after' not in payload
        table = payload['embed'].table
        assert table.headers[1:-1] == ('Div. 1', 'Div. 2', 'Div. 3', 'Div. 4')
        assert 'Div. 3 (2000–2299)' in table.text()
        assert table == (await slash(bot, channel, 'rules'))['embed'].table
        for j, key in enumerate(rules.DIVISIONS[:4], 1):
            assert [int(row[j]) for row in table.rows] == rules.DIVISION_RATINGS[key]
        assert [int(row[-1]) for row in table.rows] == rules.cup_points(7)
        empty = await slash(bot, channel, 'stats')
        assert 'No rated' in empty['embed'].description
        assert 'file' not in empty and not empty['embed'].image.url


@pytest.mark.asyncio
async def test_match_rules_and_solve_times_keep_hidden_tasks_out():
    match = game()
    store = SimpleNamespace(get=lambda mid: match if mid == match.id else None,
                            latest=lambda gid, cid: match)
    board = BlitzBoard(SimpleNamespace(store=store), match)
    for action in ('rules', 'details'):
        req = click()
        await board.act(req, action)
        data = req.response.send_message.call_args.kwargs
        assert data['ephemeral']
        if action == 'rules':
            assert data['file'].filename == 'lineup.png'
            assert data['embed'].table == tables.lineup(match.blitz)
        else:
            assert 'file' not in data and not data['embed'].image.url
        assert match.reserve[0].url not in str(data['embed'].to_dict())


@pytest.mark.asyncio
async def test_embed_permission_fallback_preserves_details_and_buttons(monkeypatch, tmp_path):
    bot, _, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        error = discord.Forbidden(SimpleNamespace(status=403, reason='Forbidden'),
                                  {'code': 50013, 'message': 'Missing Permissions'})
        send = AsyncMock(side_effect=[error, 'ok'])
        channel.send = send
        await harness.invoke(bot, channel, ';blitz duel bob')
        first, second = [call.kwargs for call in send.await_args_list]
        assert first['file'].filename == 'lineup.png' and 'file' not in second
        assert first['view'] is second['view'] and 'delete_after' not in second
        assert not second['embed'].image.url
        assert '1700' in second['embed'].description and 'Alice' in second['embed'].description
        assert 'attachment://' not in str(second['embed'].to_dict())


@pytest.mark.asyncio
async def test_setup_render_failure_keeps_settings_and_controls(monkeypatch, tmp_path):
    bot, _, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        def fail(table):
            raise OSError('Missing fonts')
        monkeypatch.setattr(tables.Table, 'render', fail)
        data = await slash(bot, channel, 'custom', division='D3')
        panel = data['view']
        assert 'file' not in data and 'attachment://' not in str(panel.to_components())
        assert '1700' in text(panel) and 'Edit settings' in str(panel.to_components())
        req = click()
        await panel.choose(req, 'preset', 'D1')
        updated = req.response.edit_message.call_args.kwargs
        assert updated['attachments'] == [] and '2200' in text(updated['view'])
