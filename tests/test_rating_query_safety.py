"""Expensive rating-cache reads must leave Discord's event loop available."""
import asyncio
import importlib
import threading
import time
from types import SimpleNamespace

import pytest

from tle.util import codeforces_api as cf
from tle.util import events, tasks
from tle.util.db.cache_db_conn import CacheDbConn, CacheQueryError


@pytest.fixture
def rating_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(tasks.Waiter, 'for_event', lambda *_: None, raising=False)
    monkeypatch.setattr(events, 'ContestListRefresh', object, raising=False)
    module = importlib.import_module('tle.util.cache_system2._rating_changes')
    db = CacheDbConn(str(tmp_path / 'cache.db'))
    cache = module.RatingChangesCache(SimpleNamespace(conn=db))
    yield db, cache
    db.close()


def change(handle, cid, timestamp, rating):
    return cf.RatingChange(cid, 'Round', handle, 1, timestamp, rating - 100, rating)


def test_worker_reads_preserve_contest_counts_and_latest_historical_ratings(rating_cache):
    db, cache = rating_cache
    db.save_rating_changes([
        change('alice', 1, 100, 1200), change('alice', 2, 200, 1300),
        change('alice', 3, 300, 1400), change('bob', 1, 100, 1500),
        change('unrelated', 2, 200, 1600)])

    async def run():
        assert await cache.fetch_users_with_more_than_n_contests(150, 2) == ['alice']
        historical = await cache.get_all_ratings_before_timestamp(
            300, handles=['alice', 'bob', 'alice', 'missing'])
        assert {handle: row.newRating for handle, row in historical.items()} == {
            'alice': 1300, 'bob': 1500}
        assert await cache.get_all_ratings_before_timestamp(300, handles=[]) == {}
        assert set(await cache.get_all_ratings_before_timestamp(300)) == {
            'alice', 'bob', 'unrelated'}

    asyncio.run(run())
    # Existing synchronous methods still work with the caller's connection.
    assert db.get_users_with_more_than_n_contests(150, 2) == ['alice']
    assert len(db.get_all_ratings_before_timestamp(300, ['alice'])) == 1


def test_participant_lookup_batches_more_than_sqlite_parameter_limit(rating_cache):
    db, cache = rating_cache
    handles = [f'user{i}' for i in range(1100)]
    db.save_rating_changes([change(handle, 1, 100, 1200) for handle in handles])
    rows = asyncio.run(cache.get_all_ratings_before_timestamp(200, handles=handles))
    assert set(rows) == set(handles)


def test_slow_sqlite_worker_does_not_block_heartbeat(rating_cache, monkeypatch):
    db, cache = rating_cache
    read = db.read_rating_data

    def slow_read(*args, **kwargs):
        time.sleep(.06)
        return read(*args, **kwargs)

    monkeypatch.setattr(db, 'read_rating_data', slow_read)

    async def run():
        query = asyncio.create_task(cache.fetch_users_with_more_than_n_contests(0, 1))
        ticks = 0
        while not query.done():
            await asyncio.sleep(.002)
            ticks += 1
        await query
        assert ticks > 5

    asyncio.run(run())


def test_cancellation_keeps_admission_until_worker_really_exits(rating_cache, monkeypatch):
    db, cache = rating_cache
    started, release = threading.Event(), threading.Event()
    captured = []

    def blocked_read(*args, cancel_event, **kwargs):
        captured.append(cancel_event)
        started.set()
        assert release.wait(2)
        return []

    monkeypatch.setattr(db, 'read_rating_data', blocked_read)

    async def run():
        query = asyncio.create_task(cache.fetch_users_with_more_than_n_contests(0, 1))
        try:
            while not started.is_set():
                await asyncio.sleep(.001)
            with pytest.raises(CacheQueryError, match='already running'):
                await cache.fetch_users_with_more_than_n_contests(0, 1)
            query.cancel()
            with pytest.raises(asyncio.CancelledError):
                await query
            assert captured[0].is_set()
            with pytest.raises(CacheQueryError, match='already running'):
                await cache.fetch_users_with_more_than_n_contests(0, 1)
        finally:
            release.set()
        while cache._query_future is not None:
            await asyncio.sleep(.001)
        assert await cache.fetch_users_with_more_than_n_contests(0, 1) == []

    asyncio.run(run())


def test_sqlite_progress_handler_interrupts_work_at_deadline(rating_cache, monkeypatch):
    db, _ = rating_cache

    def expensive_query(conn, *args):
        return conn.execute(
            'WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 '
            'FROM n WHERE x<1000000000) SELECT SUM(x) FROM n').fetchall()

    monkeypatch.setattr(db, '_rating_handles', expensive_query)
    with pytest.raises(CacheQueryError, match='too long|timed out'):
        db.read_rating_data('handles', 0, 1, cancel_event=threading.Event(), timeout=.002)


def test_pre_cancelled_query_does_not_start_sql(rating_cache, monkeypatch):
    db, _ = rating_cache
    cancelled = threading.Event()
    cancelled.set()
    called = []
    monkeypatch.setattr(db, '_rating_handles', lambda *args: called.append(args))
    with pytest.raises(CacheQueryError, match='cancelled'):
        db.read_rating_data('handles', 0, 1, cancel_event=cancelled)
    assert called == []
