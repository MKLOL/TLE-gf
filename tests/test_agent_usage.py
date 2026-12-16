"""Lifetime token counts, corrections and server isolation."""

import datetime as dt
import sqlite3

import pytest

from tle.util.agent_usage import MAX_TOKENS, ReportError, parse_total
from tle.util.db.user_db_conn import UserDbConn, namedtuple_factory
from tle.util.db.user_db_upgrades import registry, upgrade_1_69_0


TODAY = dt.date(2026, 12, 16)


@pytest.fixture
def db():
    database = UserDbConn(':memory:')
    yield database
    database.close()


@pytest.mark.parametrize('text,expected', [
    ('142.3B', 142_300_000_000), ('706.5m', 706_500_000), ('2.45 K', 2450),
    (' 1,250,000 ', 1_250_000), ('312', 312), ('1,000T', MAX_TOKENS),
    ('Lifetime tokens  5.61b', 5_610_000_000), ('1.7T tokens', 1_700_000_000_000),
    ('142.3B\nLifetime tokens', 142_300_000_000), ('706.5M Total tokens', 706_500_000),
    ('Total tokens: 12.35M', 12_350_000), ('0.000000001B', 1),
    ('900.719925474099T', 900_719_925_474_099),
])
def test_native_counter_formats(text, expected):
    assert parse_total(text) == expected


@pytest.mark.parametrize('value', [
    '', '-1', '+125', '4%', '$1.23', 'NaN', '1e6', '1.0', '0.0001K', '0',
    '12h 12m', '1,00', '10,000,00', '4M 12M', '1.3.4B', '1001T', '1x',
    '3.2 GB', 'Peak tokens 20M', 'Session: 4M', '8' * 10000, '1' * 25,
])
def test_reject_ambiguous_malformed_or_unsafe_counts(value):
    with pytest.raises(ReportError):
        parse_total(value)


def test_repeated_reports_replace_only_the_selected_agent(db):
    start = TODAY - dt.timedelta(days=365)
    db.save_agent_usage(1, 42, {'codex': 1_000_000, 'claude': 800_000}, start)
    assert db.get_agent_usage(1, 42) == {'codex': 1_000_000, 'claude': 800_000}
    for count in (1_000_000, 1_050_000, 1_050_000, 1_020_000):
        db.save_agent_usage(1, 42, {'codex': count}, TODAY)
        row, = db.get_agent_standings(1)
        assert (row.codex, row.claude, row.total) == (count, 800_000, count + 800_000)
        assert row.latest == TODAY.isoformat()
    assert db.conn.execute('SELECT COUNT(*) FROM agent_usage').fetchone()[0] == 2
    assert db.get_agent_standings(1, agent='claude')[0].latest == start.isoformat()


def test_standings_and_forget_are_scoped(db):
    for guild, user in [(1, 42), (1, 41), (2, 42)]:
        db.save_agent_usage(guild, user, {'codex': 500, 'claude': 300}, TODAY)
    db.save_agent_usage(1, 40, {'claude': 650}, TODAY)
    assert [(r.user_id, r.total) for r in db.get_agent_standings(1)] == [
        ('41', 800), ('42', 800), ('40', 650)]
    assert [r.total for r in db.get_agent_standings(1, agent='claude')] == [650, 300, 300]
    assert [r.total for r in db.get_agent_standings(1, agent='codex')] == [500, 500]
    assert db.delete_agent_usage(1, 42, 'codex') == 1
    assert db.get_agent_usage(1, 42) == {'claude': 300}
    assert db.delete_agent_usage(1, 42) == 1
    assert db.delete_agent_usage(1, 42) == 0
    assert db.get_agent_usage(1, 42) == {}
    assert db.get_agent_usage(2, 42) == db.get_agent_usage(1, 41) == {
        'codex': 500, 'claude': 300}


def test_invalid_reports_are_atomic(db):
    db.save_agent_usage(1, 1, {'codex': 100}, TODAY)
    for invalid in ({'unexpected': 1}, {'claude': 0}):
        with pytest.raises(sqlite3.IntegrityError):
            db.save_agent_usage(1, 1, {'codex': 120, **invalid}, TODAY)
        assert db.get_agent_usage(1, 1) == {'codex': 100}


def test_upgrade_from_previous_version_and_restart(tmp_path):
    path = str(tmp_path / 'old.db')
    conn = sqlite3.connect(path)
    conn.row_factory = namedtuple_factory
    registry.ensure_version_table(conn)
    registry.set_version(conn, '1.68.0')
    registry.run(conn)
    assert registry.get_current_version(conn) == registry.latest_version
    assert conn.execute('SELECT * FROM agent_usage').fetchall() == []
    upgrade_1_69_0(conn)
    conn.close()

    db = UserDbConn(path)
    db.save_agent_usage(99, 123, {'codex': 123_456}, TODAY)
    db.close()
    db = UserDbConn(path)
    row, = db.get_agent_standings(99)
    assert (row.user_id, row.total) == ('123', 123_456)
    assert {r.name for r in db.conn.execute('PRAGMA table_info(agent_usage)')} == {
        'guild_id', 'user_id', 'day', 'agent', 'tokens'}
    db.close()


def test_upgrade_preserves_prior_two_agent_reports(tmp_path):
    """Existing installs of the first PR revision have a narrower SQLite CHECK."""
    path = str(tmp_path / 'two-agents.db')
    conn = sqlite3.connect(path)
    conn.row_factory = namedtuple_factory
    registry.ensure_version_table(conn)
    registry.set_version(conn, '1.69.0')
    conn.execute('''CREATE TABLE agent_usage (
        guild_id TEXT NOT NULL, user_id TEXT NOT NULL,
        agent TEXT NOT NULL CHECK (agent IN ('codex', 'claude')),
        day TEXT NOT NULL, tokens INTEGER NOT NULL CHECK (tokens > 0),
        PRIMARY KEY (guild_id, user_id, agent)
    ) WITHOUT ROWID''')
    conn.executemany('INSERT INTO agent_usage VALUES (?, ?, ?, ?, ?)', [
        ('1', '22', 'codex', '2026-09-10', 100),
        ('1', '22', 'claude', '2026-10-25', 300),
        ('2', '22', 'claude', '2026-10-03', 800),
    ])
    conn.commit()
    conn.close()

    db = UserDbConn(path)
    assert db.get_agent_usage(1, 22) == {'codex': 100, 'claude': 300}
    assert db.get_agent_standings(1, agent='codex')[0].latest == '2026-09-10'
    assert db.get_agent_standings(2)[0].latest == '2026-10-03'
    assert registry.get_current_version(db.conn) == registry.latest_version
    db.save_agent_usage(1, 22, {'gemini': 200, 'other': 400}, TODAY)
    db.close()

    db = UserDbConn(path)
    row, = db.get_agent_standings(1)
    assert (row.codex, row.claude, row.gemini, row.other, row.total) == (100, 300, 200, 400, 1000)
    assert db.get_agent_usage(2, 22) == {'claude': 800}
    assert not db.conn.execute('PRAGMA table_info(agent_usage_old_169)').fetchall()
    db.close()
