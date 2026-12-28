"""Restored ordinary challenges must release both Blitz players at the original deadline."""
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from tle.util import codeforces_common
from tle.util.db.user_db_conn import Duel, DuelType, UserDbConn, Winner
from tle.blitz import duels
from tle.blitz.competitions import Competitions
from tle.blitz.model import BlitzError
from tle.blitz.service import Service
from tle.blitz.store import BlitzStore
from tle.cogs import duel

pytestmark = pytest.mark.asyncio


def challenge(db, issued, guild=1, challenger=3, opponent=4):
    problem = SimpleNamespace(name='Ordinary duel', contestId=1, index='A')
    return db.create_duel(challenger, opponent, issued, problem, DuelType.UNOFFICIAL, guild)


def status(db, duel_id):
    return db.conn.execute('SELECT status FROM duel WHERE id = ?', (duel_id,)).fetchone()[0]


async def test_restart_expires_old_pending_invites_before_checking_blitz(monkeypatch, tmp_path):
    path = tmp_path / 'user.db'
    with closing(UserDbConn(path)) as db:
        db.set_handle(3, 1, 'Alice')
        db.set_handle(4, 1, 'Bob')
        db.set_duel_channel(1, 22)
        old = challenge(db, 10)
        ongoing = challenge(db, 20, guild=2)
        finished = challenge(db, 30, guild=3)
        assert db.start_duel(ongoing, 2, 40) == 1
        assert db.start_duel(finished, 3, 50) == 1
        assert db.complete_duel(finished, 3, Winner.DRAW, 60, dtype=DuelType.UNOFFICIAL) == 1
    with closing(UserDbConn(path)) as db, closing(BlitzStore(tmp_path / 'blitz.db')) as store:
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        games = Competitions(Service(store, None))
        with pytest.raises(BlitzError, match='regular duel'):
            duels.check_players(games, 1, [3, 4])
        cog = duel.Dueling(None)
        await cog._restore_duel_expiries()
        await cog._restore_duel_expiries()
        assert status(db, old) == Duel.EXPIRED
        assert not db.check_duel_accept(4, 1) and not db.start_duel(old, 1, 1000)
        assert duels.check_players(games, 1, [3, 4]) == ['Alice', 'Bob']
        assert status(db, ongoing) == Duel.ONGOING
        assert status(db, finished) == Duel.COMPLETE


async def test_restore_uses_remaining_time_and_respects_intervening_actions(monkeypatch, tmp_path):
    path = tmp_path / 'user.db'
    with closing(UserDbConn(path)) as db:
        fresh = challenge(db, 980.5, guild=3)
        accepted = challenge(db, 810, guild=1)
        declined = challenge(db, 810, guild=2)
        due = challenge(db, 700, guild=4)
    with closing(UserDbConn(path)) as db:
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        now = [1000]
        waits = []
        new = []

        async def advance(remaining):
            waits.append(remaining)
            assert status(db, due) == Duel.EXPIRED
            assert status(db, fresh) == Duel.PENDING
            if len(waits) == 1:
                assert db.start_duel(accepted, 1, now[0]) == 1
                assert db.cancel_duel(declined, 2, Duel.DECLINED) == 1
                new.append(challenge(db, now[0], guild=5))
            now[0] += remaining

        monkeypatch.setattr(duel, 'time', SimpleNamespace(time=lambda: now[0]))
        monkeypatch.setattr(duel, 'asyncio', SimpleNamespace(sleep=advance))
        await duel.Dueling(None)._restore_duel_expiries()
        assert waits == [110, 170.5] and now[0] == 1280.5
        assert status(db, accepted) == Duel.ONGOING
        assert status(db, declined) == Duel.DECLINED
        assert status(db, fresh) == Duel.EXPIRED
        assert status(db, new[0]) == Duel.PENDING


async def test_ready_recovers_even_when_no_duel_channel_is_configured(monkeypatch, tmp_path):
    with closing(UserDbConn(tmp_path / 'user.db')) as db:
        old = challenge(db, 10)
        monkeypatch.setattr(codeforces_common, 'user_db', db)
        cog = duel.Dueling(None)
        with patch.object(cog, '_check_ongoing_duels', AsyncMock()):
            # Bypass the process-wide once decorator without consuming its flag.
            await duel.Dueling.on_ready.__wrapped__(cog)
        assert status(db, old) == Duel.EXPIRED
