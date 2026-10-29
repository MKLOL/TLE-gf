"""Oversized accounts cannot bypass submission-history guards through aliases."""
import asyncio

import pytest

from tests.test_resolve_handles import (
    ALICE, CONVERTER, FakeUserDb, _make_ctx, cf_common,
)


@pytest.mark.parametrize('handle', [
    'vjudge1', 'Vjudge1', 'VJUDGE1', 'Luogu_Bot1', 'LUOGU_BOT5',
])
@pytest.mark.parametrize('prefix', ['', '-c'])
def test_oversized_raw_handles_are_rejected_in_every_case(monkeypatch, handle, prefix):
    monkeypatch.setattr(cf_common, 'user_db', FakeUserDb())
    with pytest.raises(cf_common.HandleIsVjudgeError):
        asyncio.run(cf_common.resolve_handles(
            _make_ctx(), CONVERTER, (prefix + handle,)))


@pytest.mark.parametrize('token', ['alice', '!alice', '!100', '<@100>', '+server'])
def test_registered_oversized_handle_is_rejected(monkeypatch, token):
    monkeypatch.setattr(cf_common, 'user_db', FakeUserDb({
        (ALICE.id, '999'): 'Vjudge1',
    }))
    with pytest.raises(cf_common.HandleIsVjudgeError):
        asyncio.run(cf_common.resolve_handles(
            _make_ctx(), CONVERTER, (token,)))


def test_canonical_resolution_is_also_checked(monkeypatch):
    db = FakeUserDb()
    monkeypatch.setattr(db, 'canonical_handles', lambda handles: {'alias': 'VJUDGE1'})
    monkeypatch.setattr(cf_common, 'user_db', db)
    with pytest.raises(cf_common.HandleIsVjudgeError):
        asyncio.run(cf_common.resolve_handles(
            _make_ctx(), CONVERTER, ('-calias',)))
