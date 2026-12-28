"""Cross-check ordinary challenges against the guild's existing Blitz games."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from blitz_tests.helpers import OTHER, THIRD
from blitz_tests.test_standalone_blitz import prepare
from tle.blitz import duels, rules
from tle.cogs import _duel_impl
from tle.cogs._duel_helpers import DuelCogError
from tle.cogs.duel import Dueling


def challenge(monkeypatch, bot, gid, first, second):
    """Stop at problem selection if the ordinary duel is allowed."""
    regular = Dueling(bot)
    ctx = SimpleNamespace(guild=SimpleNamespace(id=gid), author=SimpleNamespace(id=first))
    db = Mock()
    db.check_duel_challenge.return_value = None
    db.fetch_cf_user.side_effect = ReachedSelection
    monkeypatch.setattr(_duel_impl.cf_common, 'user_db', db)
    monkeypatch.setattr(_duel_impl.cf_common, 'resolve_handles', AsyncMock())
    monkeypatch.setattr(_duel_impl.cf.user, 'status', AsyncMock(return_value=[]))
    return regular._challenge_impl(ctx, SimpleNamespace(id=second), ())


class ReachedSelection(Exception):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['invited', 'queued', 'active', 'practice'])
@pytest.mark.parametrize('first,second', [(3, THIRD), (THIRD, OTHER)])
async def test_ordinary_challenge_cannot_overlap_blitz(monkeypatch, tmp_path, state, first, second):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    games = cog.competitions
    async with bot:
        if state == 'practice':
            games.practice(1, 2, first if first != THIRD else second, 'D1', rules.options())
        else:
            doc = games.invite(1, 2, 3, opponent=OTHER, **rules.options())
            if state != 'invited':
                games.accept(1, doc['id'], OTHER)
            if state == 'active':
                await cog.competition_runtime.tick()
                await cog.service.tick()
                await cog.publish_pending()
                monkeypatch.setattr("time.time", lambda: 1015)
                await cog.service.tick(on_blitz_update=cog.publish_pending)
                assert cog.store.live()[0].state == "active"
        with pytest.raises(DuelCogError, match='Blitz'):
            await challenge(monkeypatch, bot, 1, first, second)


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', ['other guild', 'expired', 'moved', 'closed', 'no cog'])
async def test_ordinary_challenge_ignores_irrelevant_blitz(monkeypatch, tmp_path, reason):
    bot, cog, _, _ = await prepare(monkeypatch, tmp_path)
    async with bot:
        doc = cog.competitions.invite(1, 2, 3, opponent=OTHER, **rules.options())
        if reason == 'expired':
            monkeypatch.setattr('time.time', lambda: doc['expires_at'])
        elif reason == 'moved':
            monkeypatch.setattr(duels.server_database(), 'get_duel_channel', lambda gid: 22)
        elif reason == 'closed':
            cog.competitions.decline(1, doc['id'], OTHER)
        elif reason == 'no cog':
            await bot.remove_cog('Blitz')
        with pytest.raises(ReachedSelection):
            await challenge(monkeypatch, bot, 2 if reason == 'other guild' else 1, 3, OTHER)
