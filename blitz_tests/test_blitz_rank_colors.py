"""The public table uses CF roles and never needs to request player data."""
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from PIL import Image, ImageColor

from blitz_tests.test_blitz import game
from tle.blitz import rank_colors
from tle.blitz.board import BlitzBoard
from tle.blitz.standings import Board, render


def colors(board, left=20, right=210):
    with Image.open(BytesIO(render(board))) as image:
        return {color for _, color in image.crop((left, 90, right, 149)).getcolors(20000)}


@pytest.mark.asyncio
@pytest.mark.parametrize('rank,hex_value', [
    ('Unrated', '#E6E6E6'), ('Newbie', '#A8A8A8'), ('Pupil', '#39B939'),
    ('Specialist', '#03A89E'), ('Expert', '#668BFF'), ('Candidate Master', '#B475FF'),
    ('Master', '#FF8C00'), ('International Master', '#F57500'), ('Grandmaster', '#FF3030'),
    ('International Grandmaster', '#FF4D6D'),
])
async def test_dark_rank_colors_in_solo_practice(rank, hex_value):
    m = game()
    m.teams.pop('red')
    m.context['kind'] = 'practice'
    member = SimpleNamespace(roles=[SimpleNamespace(name=x) for x in (rank, 'Admin')])
    guild = SimpleNamespace(get_member=lambda uid: member)
    cog = SimpleNamespace(bot=SimpleNamespace(get_guild=lambda gid: guild))
    board = BlitzBoard(cog, m).standings
    assert board.players[0].rank == rank
    assert ImageColor.getrgb(hex_value) in colors(board)


def test_legendary_initial_and_cache_key():
    m = game()
    m.teams['blue'].name = 'MMMMM'
    regular = Board.snapshot(m, True, ranks={'blue': 'Master'})
    legendary = Board.snapshot(m, True, ranks={'blue': rank_colors.LEGENDARY})
    assert render(regular) != render(legendary)
    first, rest = colors(legendary, 26, 42), colors(legendary, 55)
    assert (0, 0, 0) in first and (255, 0, 0) not in first
    assert (255, 0, 0) in rest and (0, 0, 0) not in rest


def test_cached_rating_only_uses_main_and_follows_side_after_reordering(monkeypatch):
    m = game()
    lookup = Mock(side_effect=[SimpleNamespace(rating=2000), SimpleNamespace(rating=3000)])
    monkeypatch.setattr(rank_colors, 'server_database', lambda: SimpleNamespace(fetch_cf_user=lookup))
    m.winner = 'red'
    ranks = rank_colors.board_ranks(SimpleNamespace(), m)
    assert [c.args[0] for c in lookup.call_args_list] == ['Alice', 'Bob']
    board = Board.snapshot(m, False, ranks=ranks)
    assert [(p.name, p.rank) for p in board.players] == [
        ('Bob', 'Legendary Grandmaster'), ('Alice', 'Candidate Master')]
    assert 'alt' not in repr(board)
