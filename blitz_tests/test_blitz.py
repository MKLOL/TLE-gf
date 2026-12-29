"""First-AC races, deadlines, unseen problems, and restarts."""
import random

import pytest

from tle.blitz import display, engine, judge, rules
from tle.blitz.model import BlitzError, Match, Player, Problem, Team, new_match


def pool():
    return [Problem(rating + i, 'A', f'Problem {rating + i}', rating)
            for rating in range(800, 2300, 100) for i in range(20)]


def game(**kwargs):
    match = new_match(1, 2, 3, **rules.options(**kwargs))
    match.teams = {'blue': Team('Alice', 0, [Player('Alice', 3)]),
                   'red': Team('Bob', 1, [Player('Bob', 4)])}
    engine.prepare(match, pool(), [], 1000, random.Random(1))
    return match


def submit(m, who, stamp, sid, verdict='OK', problem=None):
    p = problem or m.tiles[-1].problem
    return dict(id=sid, verdict=verdict, creationTimeSeconds=stamp,
                author=dict(members=[dict(handle=who)]),
                problem=dict(contestId=p.contest_id, index=p.index, name=p.name))


@pytest.mark.parametrize('name', rules.PRESETS)
def test_all_presets_and_repeated_ratings(name):
    m = game(ratings=rules.PRESETS[name], pause=0)
    assert m.blitz['points'] == [2, 3, 4, 6, 8, 10, 12]
    for i, rating in enumerate(rules.PRESETS[name]):
        assert len(m.tiles) == i + 1 and judge.current(m).problem.rating == rating
        at = 1001 + i * 10
        engine.apply_submissions(m, [submit(m, 'Alice', at, i)], at + 5)
    assert len({e['problem'] for e in m.events}) == 7
    assert judge.scores(m) == {'blue': 45, 'red': 0}
    assert m.winner == 'blue' and m.state == 'finished' and not m.reserve


def test_2026_final_with_restart_at_every_intermission():
    m = game()
    assert m.ends_at == 3400
    for i, (who, minute) in enumerate(zip(['Alice', 'Alice', 'Bob', 'Bob', 'Alice', 'Alice', 'Bob'],
                                          [2, 5, 10, 12, 18, 25, 33])):
        stamp = 1000 + minute * 60
        first = submit(m, who, stamp, 2 * i)
        later = submit(m, 'Alice' if who == 'Bob' else 'Bob', stamp + 2, 2 * i + 1)
        engine.apply_submissions(m, [later, first, later], stamp + 10)
        if i != 6:
            assert m.next_at == stamp + 70 and not judge.current(m)
            m = Match.from_dict(m.to_dict())
            engine.apply_submissions(m, [later], stamp + 69)
            assert len(m.tiles) == i + 1 and not judge.current(m)
            engine.apply_submissions(m, [], stamp + 70)
            assert judge.current(m).available_at == stamp + 70
    assert m.finish_reason == 'all-solved' and m.winner == 'blue'
    assert judge.scores(m) == {'blue': 23, 'red': 22}
    assert len(display.score_feed(m)) == 8 and not display.score_feed(m)


@pytest.mark.parametrize('seed', range(30))
def test_pending_same_second_duplicates_and_outsiders(seed):
    m = game()
    earliest = submit(m, 'ALICE', 1012, 50, 'TESTING')
    later = submit(m, 'Bob', 1012, 51)
    multiple = submit(m, 'Bob', 1010, 46)
    multiple['author']['members'].append({'handle': 'Alice'})
    rows = [earliest, later, later, multiple, submit(m, 'Bob', 1011, 47, 'WRONG_ANSWER'),
            submit(m, 'Other', 1010, 48), submit(m, 'Bob', 999, 45)]
    random.Random(seed).shuffle(rows)
    engine.apply_submissions(m, rows, 1020, observed_before=1014)
    assert not m.events
    engine.apply_submissions(m, rows, 1020)
    assert not m.events
    earliest['verdict'] = 'OK' if seed % 2 else 'RUNTIME_ERROR'
    engine.apply_submissions(m, rows, 1021)
    assert m.events[0]['team'] == ('blue' if seed % 2 else 'red')
    assert not engine.apply_submissions(m, rows, 1023)


def test_timeout_pending_pre_deadline_and_late_submissions():
    m = game(minutes=10)
    first = submit(m, 'Alice', m.ends_at - 1, 21, 'TESTING')
    late = submit(m, 'Bob', m.ends_at, 22)
    engine.apply_submissions(m, [first, late], 1610)
    assert m.state == 'settling' and not judge.current(m)
    first['verdict'] = 'OK'
    engine.apply_submissions(m, [late, first], 1615)
    assert m.state == 'active' and m.ends_at == 1616 and m.next_at == 1675
    assert m.events[0]['time'] == 1599
    engine.apply_submissions(m, [], 1620)
    assert m.state == 'finished' and m.finish_reason == 'time' and m.winner == 'blue'
    assert len(m.tiles) == 1 and not m.next_at
    m = game(minutes=10)
    engine.apply_submissions(m, [late], 1610, observed_before=1601)
    assert m.state == 'settling'
    engine.apply_submissions(m, [late], 1620)
    assert m.state == 'finished' and m.winner is None


def test_unrevealed_submission_does_not_score_or_reappear():
    m = game(ratings=[800, 800, 800], pause=15)
    second, third = m.reserve[:2]
    engine.apply_submissions(m, [submit(m, 'Alice', 1001, 1),
                                 submit(m, 'Bob', 1003, 2, problem=second)], 1010)
    assert not judge.current(m) and not judge.due(m, 1024)
    assert judge.due(m, 1025)
    engine.apply_submissions(m, [], 1025)
    assert judge.current(m).problem == third
    engine.apply_submissions(m, [submit(m, 'Bob', 1024, 3)], 1030)
    assert len(m.events) == 1
    engine.apply_submissions(m, [submit(m, 'Bob', 1025, 4)], 1035)
    assert len(m.events) == 2


def test_custom_points_allow_a_draw():
    m = game(ratings=[800, 900], points=[7, 7], pause=0)
    for i, who in enumerate(['Alice', 'Bob']):
        engine.apply_submissions(m, [submit(m, who, 1010 + 10*i, i)], 1016 + 10*i)
    assert m.winner is None and m.state == 'finished'
    assert judge.scores(m) == {'blue': 7, 'red': 7}


@pytest.mark.parametrize('args', [
    ('', '', '40', '60'), ('800 800', '2', '40', '60'), ('800', '0', '40', '60'),
    ('850', '', '40', '60'), ('3600', '', '40', '60'), ('800', '100', '40', '60'),
    ('800', '', '0', '60'), ('800', '', '40', '-1'), ('800', '', '40', '301'),
    ('800 ' * 13, '', '40', '60'), ('800 800', '', '5', '300'), ('abc', '', '40', '2'),
])
def test_invalid_lineups(args):
    with pytest.raises(BlitzError):
        rules.parse(*args)


def test_slow_poll_does_not_add_an_extra_cycle():
    m = game()
    engine.apply_submissions(m, [], 1014, observed_before=1010)
    assert not judge.due(m, 1014)
    assert judge.due(m, 1015)
