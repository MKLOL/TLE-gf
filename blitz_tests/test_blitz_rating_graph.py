"""Blitz must plot the same game ticks and image as the ordinary duel command."""
from contextlib import closing
from io import BytesIO
from types import SimpleNamespace

import pytest
from discord.ext import commands
from matplotlib import pyplot as plt
from PIL import Image

from blitz_tests import command_harness as harness
from blitz_tests.helpers import OTHER, THIRD
from blitz_tests.test_blitz import game
from blitz_tests.test_standalone_blitz import prepare, slash
from tle.blitz import engine
from tle.blitz.store import BlitzStore
from tle.cogs import duel
from tle.util import codeforces_common, graph_common
from tle.util.db.user_db_conn import Winner


def finish(store, winner, *, guild=1, blue=3, red=OTHER, ladder='blitz', rated=True):
    match = game()
    match.guild_id = guild
    match.context.update(kind='challenge', rated=rated, ladder=ladder)
    match.teams['blue'].players[0].user_id = blue
    match.teams['red'].players[0].user_id = red
    engine.finish(match, 1450, 'time', winner)
    store.create(match)
    return store.commit_result(match)['changes']


def test_saved_blitz_changes_share_ticks_and_survive_restart(monkeypatch, tmp_path):
    path = tmp_path / 'blitz.db'
    monkeypatch.setattr('time.time', lambda: 1700)
    with closing(BlitzStore(path)) as store:
        finish(store, 'red', guild=2)
        finish(store, 'blue', ladder='solo')
        finish(store, 'blue', rated=False)
        finish(store, 'red', blue=THIRD, red=7)
        assert not store.rating_history(1, [3, OTHER])
        finish(store, 'blue')
        second = finish(store, 'red', red=THIRD)
        third = finish(store, None)
    with closing(BlitzStore(path)) as store:
        history = store.rating_history(1, [3, OTHER])
        assert history[3] == [(0, 1530), (1, second['3']['after']), (2, third['3']['after'])]
        assert history[OTHER] == [(0, 1470), (2, third[str(OTHER)]['after'])]
        assert store.rating_history(1, [OTHER]) == {OTHER: [(0, 1470), (1, history[OTHER][-1][1])]}
        assert store.rating_history(2, [3]) == {3: [(0, 1470)]}
        assert history[3][-1][1] == store.rating(1, 3)['rating']


def capture_images(monkeypatch, channel):
    images = []
    send = channel.send

    async def capture(*args, **kwargs):
        if file := kwargs.get('file'):
            images.append(file.fp.getvalue())
        return await send(*args, **kwargs)

    monkeypatch.setattr(channel, 'send', capture)
    return images


@pytest.mark.asyncio
@pytest.mark.parametrize('outcomes', [('blue',), (None,), ('blue', 'red', None, 'blue')])
async def test_same_png_as_regular_duel(monkeypatch, tmp_path, outcomes):
    bot, cog, channel, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        images = capture_images(monkeypatch, channel)
        winners = {'blue': Winner.CHALLENGER, 'red': Winner.CHALLENGEE, None: Winner.DRAW}
        rows = [(3, OTHER, winners[result], tick) for tick, result in enumerate(outcomes)]
        db = SimpleNamespace(get_complete_official_duels=lambda gid: rows)
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        for outcome in outcomes:
            finish(cog.store, outcome)
        figures = plt.get_fignums()
        ctx = await harness.invoke(bot, channel, ';blitz rating')
        response = channel.sent[-1][1]
        assert response['embed'].title == 'Blitz rating graph'
        assert response['embed'].image.url == 'attachment://plot.png'
        assert not response['ephemeral']
        await duel.Dueling.rating.callback(duel.Dueling(bot), ctx)
        assert images[0] == images[1]
        with Image.open(BytesIO(images[0])) as image:
            assert image.format == 'PNG'
            image.verify()
        assert plt.get_fignums() == figures


@pytest.mark.asyncio
async def test_prefix_and_slash_compare_players_and_handle_missing_font(monkeypatch, tmp_path):
    bot, cog, channel, people = await prepare(monkeypatch, tmp_path)
    async with bot:
        images = capture_images(monkeypatch, channel)
        await harness.invoke(bot, channel, ';blitz rating')
        assert not images and 'No rated Blitz duels' in channel.sent[-1][1]['embed'].description
        finish(cog.store, 'blue')
        finish(cog.store, 'red', red=THIRD)
        monkeypatch.setattr(graph_common.fontprop, 'get_file', lambda: str(tmp_path / 'missing.ttc'))
        await harness.invoke(bot, channel, f';blitz rating <@{OTHER}> <@{THIRD}>')
        data = await slash(bot, channel, 'rating', member=people[OTHER], member2=people[THIRD])
        assert data['ephemeral'] and data['file'].filename == 'plot.png'
        assert len(images) == 2 and images[0] == images[1]
        await harness.invoke(bot, channel, f';blitz rating Player{OTHER}')
        assert images[-1] != images[0]
        with pytest.raises(commands.TooManyArguments):
            await harness.invoke(bot, channel, ';blitz rating' + f' <@{OTHER}>' * 6)
