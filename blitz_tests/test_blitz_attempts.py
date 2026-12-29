"""Attempt counts are public standings data, never penalties or extra scores."""
import json

from blitz_tests.test_blitz import game, submit
from tle.blitz import engine, judge
from tle.blitz.model import Match
from tle.blitz.simulation.session import Session, settings


def test_count_only_eligible_attempts_once_and_stop_at_first_accepted():
    m = game()
    a = m.tiles[0]
    wrong = submit(m, 'ALICE', 1010, 1, 'WRONG_ANSWER')
    team = submit(m, 'Bob', 1010, 2, 'RUNTIME_ERROR')
    team['author']['members'].append({'handle': 'Alice'})
    rows = [wrong, wrong, team, submit(m, 'Alice', 999, 3, 'WRONG_ANSWER'),
            submit(m, 'Other', 1010, 4, 'WRONG_ANSWER'),
            submit(m, 'Bob', 1011, 5, 'COMPILATION_ERROR'),
            submit(m, 'Bob', 1013, 6, 'SKIPPED'),
            submit(m, 'Alice', 1014, 7, 'RUNTIME_ERROR', m.reserve[-1]),
            submit(m, 'Bob', 1014, 8, 'TIME_LIMIT_EXCEEDED')]
    assert engine.apply_submissions(m, rows, 1020, observed_before=1016)
    assert a.blitz_wrong == {'blue': 1}
    assert engine.apply_submissions(m, rows, 1021)
    assert a.blitz_wrong == {'blue': 1, 'red': 1}
    assert not engine.apply_submissions(m, rows[::-1], 1022)
    assert not m.events and judge.scores(m) == {'blue': 0, 'red': 0}
    m = Match.from_dict(json.loads(json.dumps(m.to_dict())))
    assert m.tiles[0].blitz_wrong == a.blitz_wrong
    rows += [submit(m, 'Alice', 1023, 11),
             submit(m, 'Alice', 1023, 10, 'MEMORY_LIMIT_EXCEEDED'),
             submit(m, 'Bob', 1023, 12, 'WRONG_ANSWER')]
    assert engine.apply_submissions(m, rows[::-1], 1029)
    assert m.tiles[0].blitz_wrong == {'blue': 2, 'red': 1}
    assert judge.scores(m) == {'blue': 2, 'red': 0}
    engine.apply_submissions(m, rows, 1089)
    assert m.tiles[0].blitz_wrong == {'blue': 2, 'red': 1}
    assert m.tiles[1].blitz_wrong == {}


def test_rejudging_changes_attempts_and_pending_blocks_later_attempts():
    m = game()
    first = submit(m, 'Alice', 1001, 1, 'WRONG_ANSWER')
    later = submit(m, 'Bob', 1002, 2, 'WRONG_ANSWER')
    rows = [later, first]
    assert engine.apply_submissions(m, rows, 1009)
    first['verdict'] = 'TESTING'
    assert engine.apply_submissions(m, rows, 1015)
    assert m.tiles[0].blitz_wrong == {}
    first['verdict'] = 'OK'
    assert engine.apply_submissions(m, rows, 1021)
    assert m.tiles[0].blitz_wrong == {}
    assert not judge.scores(m)['red']


def test_unresolved_at_deadline_and_late_attempts():
    m = game()
    s = submit(m, 'Bob', m.ends_at - 1, 3, 'TESTING')
    rows = [s, submit(m, 'Alice', m.ends_at, 4, 'WRONG_ANSWER')]
    engine.apply_submissions(m, rows, m.ends_at + 5)
    assert m.state == 'settling' and m.tiles[0].blitz_wrong == {}
    s['verdict'] = 'WRONG_ANSWER'
    engine.apply_submissions(m, rows, m.ends_at + 8)
    assert m.state == 'finished' and m.tiles[0].blitz_wrong == {'red': 1}
    assert not m.winner and not m.events


def test_attempts_survive_playtest_clock_jumps_and_undo():
    start = Session((1, 2, 3), settings('blitz'))
    row = start.edited('run', 'wa b, 10s, wa b, pending r, wa b, b')
    assert row.match.tiles[0].blitz_wrong == {'blue': 2}
    assert start.match.tiles[0].blitz_wrong == {}
    ac = row.edited('run', 'resolve ac')
    assert ac.match.tiles[0].blitz_wrong == {'blue': 2}
    wa = ac.edited('undo').edited('run', 'resolve wa')
    assert wa.match.tiles[0].blitz_wrong == {'blue': 3, 'red': 1}
    assert wa.edited('undo').match.tiles[0].blitz_wrong == {'blue': 2}
    assert wa.edited('time', 'next').match.tiles[1].blitz_wrong == {}
    assert wa.edited('reset').match.tiles[0].blitz_wrong == {}


def test_playtest_credits_lag_without_changing_original_clock_on_undo():
    start = Session((1, 2, 3), settings('blitz'))
    waiting = start.edited('run', '10s, pending b, 80s')
    judged = waiting.edited('run', 'resolve ac')
    assert judged.match.events[0]['time'] == 1010
    assert judged.frame.elapsed == 10 and judged.match.next_at == 1150
    assert judged.edited('time', 'next').frame.elapsed == 70
    assert judged.edited('undo').frame.elapsed == 90 and not waiting.match.context
