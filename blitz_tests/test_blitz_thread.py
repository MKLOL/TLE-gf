"""Submission details stay in the match thread and follow the same cutoff as the table."""


from blitz_tests.test_blitz import game, submit
from tle.blitz import display, engine
from tle.blitz.simulation.session import Session, settings


def collect(m, rows, when):
    verdicts = []
    engine.apply_submissions(m, rows, when, blitz_verdicts=verdicts)
    return [line if isinstance(line, str) else line.text for line in display.score_feed(m, verdicts)]


def test_ignore_unrelated_attempts_and_wait_for_pending_verdict():
    m = game()
    pending = submit(m, 'Alice', 1008, 7, 'TESTING')
    multiple = submit(m, 'Bob', 1005, 5, 'WRONG_ANSWER')
    multiple['author']['members'].append({'handle': 'Alice'})
    rows = [submit(m, 'Alice', 999, 1, 'WRONG_ANSWER'),
            submit(m, 'unregistered', 1002, 2, 'RUNTIME_ERROR'),
            submit(m, 'Alice', 1003, 3, 'WRONG_ANSWER', m.reserve[0]), multiple,
            pending, submit(m, 'Bob', 1009, 8, 'WRONG_ANSWER'), submit(m, 'Alice', 1010, 9)]
    assert collect(m, rows, 1009) == []
    assert collect(m, rows, 1016) == []
    pending['verdict'] = 'TIME_LIMIT_EXCEEDED'
    lines = collect(m, rows, 1021)
    assert len(lines) == 3 and 'Time limit exceeded' in lines[0] and 'Wrong answer' in lines[1]
    assert '**TLE**' in lines[0] and '**WA**' in lines[1]
    assert '[A]' in lines[2] and '**AC** · 2 pts' in lines[2]
    assert collect(m, rows, 1027) == []


def test_verdict_labels_follow_submission_order_through_ac_and_next_problem():
    m = game(pause=0)
    tle = submit(m, 'Bob', 1002, 1, 'TIME_LIMIT_EXCEEDED')
    tle['passedTestCount'] = 5
    re = submit(m, 'Alice', 1003, 2, 'RUNTIME_ERROR')
    re['passedTestCount'] = 0
    wa = submit(m, 'Bob', 1004, 3, 'WRONG_ANSWER')
    ac = submit(m, 'Alice', 1005, 4)
    duplicate = submit(m, 'Bob', 1005, 5)
    rows = [ac, re, tle, wa, duplicate, re, ac]
    lines = collect(m, rows, 1010)
    assert len(lines) == 4
    assert '**TLE** · Time limit exceeded on test 6' in lines[0]
    assert '**RE** · Runtime error on test 1' in lines[1]
    assert '**WA** · Wrong answer' in lines[2]
    assert 'Alice' in lines[3] and '**AC** · 2 pts' in lines[3]
    assert all('[A]' in line and m.tiles[0].problem.url in line for line in lines)
    assert not collect(m, rows, 1015)
    second, = collect(m, rows + [submit(m, 'Bob', 1016, 6)], 1020)
    assert '[B]' in second and '**AC** · 3 pts' in second and m.tiles[1].problem.url in second


def test_pre_reveal_and_post_deadline_verdicts_stay_out_of_thread():
    m = game(pause=0)
    assert len(collect(m, [submit(m, 'Bob', 1005, 1)], 1010)) == 1
    rows = [submit(m, 'Alice', 1009, 2, 'WRONG_ANSWER'),
            submit(m, 'Bob', m.ends_at, 3, 'RUNTIME_ERROR')]
    assert collect(m, rows, 1020) == []
    final, = collect(m, rows, m.ends_at + 10)
    assert 'Bob wins' in final and not m.feed_seen


def test_private_sessions_never_emit_thread_messages():
    simulated = Session((1, 2, 3), settings('blitz')).edited('run', 'wa b, r')
    assert not display.score_feed(simulated.match)
    m = game()
    m.feed_on = False
    assert not collect(m, [submit(m, 'Bob', 1001, 1, 'WRONG_ANSWER'), submit(m, 'Alice', 1002, 2)], 1010)
    assert m.feed_seen == [] and m.feed_events == 0
