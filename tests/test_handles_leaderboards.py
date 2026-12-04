"""Tests for gg/mgg interactive leaderboard rendering."""
import asyncio
import datetime
from collections import namedtuple
from contextlib import closing
from types import SimpleNamespace

from tle.cogs import handles as handles_module
from tle.cogs.handles import Handles
from tle.util import codeforces_api as cf
from tle.util import codeforces_common as cf_common
from tle.util.db.user_db_conn import UserDbConn


class _FakeMember:
    def __init__(self, user_id, display_name):
        self.id = user_id
        self.display_name = display_name
        self.mention = f'<@{user_id}>'


class _FakeGuild:
    def __init__(self, guild_id, members):
        self.id = guild_id
        self._members = {member.id: member for member in members}

    def get_member(self, user_id):
        return self._members.get(user_id)


class _FakeRatingChangesCache:
    def __init__(self, changes_by_handle):
        self._changes_by_handle = changes_by_handle

    def get_rating_changes_for_handle(self, handle):
        return list(self._changes_by_handle.get(handle, []))


class _FakeUserDb:
    def __init__(self, *, gudgitters=None, monthly_entries=None, handles=None, users=None):
        self._gudgitters = gudgitters or []
        self._monthly_entries = monthly_entries or []
        self._handles = handles or {}
        self._users = users or {}

    def get_gudgitters(self):
        return list(self._gudgitters)

    def get_gudgitters_timerange(self, start_time, end_time):
        return list(self._monthly_entries)

    def get_handle(self, user_id, guild_id):
        return self._handles.get(str(user_id))

    def fetch_cf_user(self, handle):
        return self._users.get(handle)


def _make_handles_cog():
    cog = Handles.__new__(Handles)
    cog.bot = object()
    return cog


def test_gudgitters_uses_paginated_embeds_with_personal_rank(monkeypatch):
    User = namedtuple('User', 'rating')
    members = [_FakeMember(i, f'user{i}') for i in range(1, 13)]
    guild = _FakeGuild(1, members)
    ctx = SimpleNamespace(author=members[-1], guild=guild, channel=object())
    user_db = _FakeUserDb(
        gudgitters=[(str(i), 100 - i) for i in range(1, 13)],
        handles={str(i): f'h{i}' for i in range(1, 13)},
        users={f'h{i}': User(1800 + i) for i in range(1, 13)},
    )

    original_user_db = cf_common.user_db
    cf_common.user_db = user_db
    captured = {}

    def fake_paginate(bot, channel, pages, **kwargs):
        captured['pages'] = pages
        captured['kwargs'] = kwargs

    monkeypatch.setattr(handles_module.paginator, 'paginate', fake_paginate)
    try:
        asyncio.run(Handles.gudgitters(_make_handles_cog(), ctx))
    finally:
        cf_common.user_db = original_user_db

    assert len(captured['pages']) == 2
    first_embed = captured['pages'][0][1]
    second_embed = captured['pages'][1][1]
    assert first_embed.title == 'GG Leaderboard'
    assert '**#1** <@1> — **99** pts | `h1` (1801)' in first_embed.description
    assert 'Your rank: **#12** with **88** points' in first_embed.description
    assert '**#12** <@12> — **88** pts | `h12` (1812)' in second_embed.description
    assert captured['kwargs']['author_id'] == ctx.author.id
    assert captured['kwargs']['set_pagenum_footers'] is True


def test_gudgitters_ties_share_rank_standard_competition(monkeypatch):
    """Three users tied on score are all #1; the next distinct score is #4,
    not #2 — standard competition ('1224') ranking."""
    User = namedtuple('User', 'rating')
    members = [_FakeMember(i, f'user{i}') for i in range(1, 6)]
    guild = _FakeGuild(1, members)
    ctx = SimpleNamespace(author=members[0], guild=guild, channel=object())
    # scores: 50, 50, 50, 20, 10  ->  ranks 1, 1, 1, 4, 5
    scores = {1: 50, 2: 50, 3: 50, 4: 20, 5: 10}
    user_db = _FakeUserDb(
        gudgitters=[(str(i), scores[i]) for i in range(1, 6)],
        handles={str(i): f'h{i}' for i in range(1, 6)},
        users={f'h{i}': User(1800 + i) for i in range(1, 6)},
    )

    original_user_db = cf_common.user_db
    cf_common.user_db = user_db
    captured = {}

    monkeypatch.setattr(handles_module.paginator, 'paginate',
                        lambda bot, channel, pages, **kw: captured.update(pages=pages))
    try:
        asyncio.run(Handles.gudgitters(_make_handles_cog(), ctx))
    finally:
        cf_common.user_db = original_user_db

    desc = captured['pages'][0][1].description
    ranks = [line.split(' ', 1)[0] for line in desc.splitlines()
             if line.startswith('**#')]
    assert ranks == ['**#1**', '**#1**', '**#1**', '**#4**', '**#5**']


def test_ggimg_ties_share_rank(monkeypatch):
    """The image leaderboard must apply the same competition ranking. The
    renderer displays pos+1, so a tie for first yields image positions 0,0,0."""
    User = namedtuple('User', 'rating')
    members = [_FakeMember(i, f'user{i}') for i in range(1, 5)]
    guild = _FakeGuild(1, members)
    sent = {}

    async def fake_send(*, file=None):
        sent['file'] = file

    ctx = SimpleNamespace(author=members[0], guild=guild, channel=object(),
                          send=fake_send)
    scores = {1: 50, 2: 50, 3: 50, 4: 20}
    user_db = _FakeUserDb(
        gudgitters=[(str(i), scores[i]) for i in range(1, 5)],
        handles={str(i): f'h{i}' for i in range(1, 5)},
        users={f'h{i}': User(1800 + i) for i in range(1, 5)},
    )

    original_user_db = cf_common.user_db
    cf_common.user_db = user_db
    captured = {}
    monkeypatch.setattr(handles_module, 'get_gudgitters_image',
                        lambda rankings: captured.update(rankings=rankings) or 'img')
    try:
        asyncio.run(Handles.ggimg(_make_handles_cog(), ctx))
    finally:
        cf_common.user_db = original_user_db

    # pos field (first tuple element) is rank-1; renderer shows pos+1.
    assert [r[0] for r in captured['rankings']] == [0, 0, 0, 3]


def test_monthlygudgitters_uses_paginator_and_month_start_rating(monkeypatch):
    User = namedtuple('User', 'rating')
    RatingChange = namedtuple('RatingChange', 'ratingUpdateTimeSeconds newRating')
    members = [_FakeMember(1, 'u1'), _FakeMember(2, 'u2')]
    guild = _FakeGuild(1, members)
    ctx = SimpleNamespace(author=members[0], guild=guild, channel=object())
    user_db = _FakeUserDb(
        monthly_entries=[('1', 0, 1741000000), ('2', 0, 1741000000)],
        handles={'1': 'h1', '2': 'h2'},
        users={'h1': User(2000), 'h2': User(2200)},
    )
    cache = _FakeRatingChangesCache({
        'h1': [RatingChange(1740700000, 1700)],
        'h2': [RatingChange(1740700000, 2200)],
    })

    original_user_db = cf_common.user_db
    original_cache2 = cf_common.cache2
    cf_common.user_db = user_db
    cf_common.cache2 = SimpleNamespace(rating_changes_cache=cache)
    captured = {}

    def fake_paginate(bot, channel, pages, **kwargs):
        captured['pages'] = pages

    monkeypatch.setattr(handles_module.paginator, 'paginate', fake_paginate)
    try:
        asyncio.run(Handles.monthlygudgitters_all(_make_handles_cog(), ctx, 'div2', 'd=032025'))
    finally:
        cf_common.user_db = original_user_db
        cf_common.cache2 = original_cache2

    assert len(captured['pages']) == 1
    embed = captured['pages'][0][1]
    assert embed.title == 'MGG Leaderboard (Mar 2025)'
    assert '**#1** <@1> — **8** pts | `h1` (1700)' in embed.description
    assert '`h2`' not in embed.description


def test_ggimg_sends_top_20_color_image_rankings(monkeypatch):
    User = namedtuple('User', 'rating')
    members = [_FakeMember(i, f'user{i}') for i in range(1, 23)]
    guild = _FakeGuild(1, members)
    sent = {}

    async def fake_send(*, file=None):
        sent['file'] = file

    ctx = SimpleNamespace(
        author=members[0],
        guild=guild,
        channel=object(),
        send=fake_send,
    )
    user_db = _FakeUserDb(
        gudgitters=[(str(i), 200 - i) for i in range(1, 23)],
        handles={str(i): f'h{i}' for i in range(1, 23)},
        users={f'h{i}': User(1500 + i) for i in range(1, 23)},
    )

    original_user_db = cf_common.user_db
    cf_common.user_db = user_db
    captured = {}

    def fake_get_gudgitters_image(rankings):
        captured['rankings'] = rankings
        return 'fake-image'

    monkeypatch.setattr(handles_module, 'get_gudgitters_image', fake_get_gudgitters_image)
    try:
        asyncio.run(Handles.ggimg(_make_handles_cog(), ctx))
    finally:
        cf_common.user_db = original_user_db

    assert sent['file'] == 'fake-image'
    assert len(captured['rankings']) == 20
    assert captured['rankings'][0] == (0, 'user1', 'h1', 1501, 199)
    assert captured['rankings'][-1] == (19, 'user20', 'h20', 1520, 180)


def test_monthlygitgudders_sends_monthly_image_rankings(monkeypatch):
    User = namedtuple('User', 'rating')
    RatingChange = namedtuple('RatingChange', 'ratingUpdateTimeSeconds newRating')
    members = [_FakeMember(1, 'u1'), _FakeMember(2, 'u2')]
    guild = _FakeGuild(1, members)
    sent = {}

    async def fake_send(*, file=None):
        sent['file'] = file

    ctx = SimpleNamespace(
        author=members[0],
        guild=guild,
        channel=object(),
        send=fake_send,
    )
    user_db = _FakeUserDb(
        monthly_entries=[('1', 0, 1741000000), ('2', 0, 1741000000)],
        handles={'1': 'h1', '2': 'h2'},
        users={'h1': User(2000), 'h2': User(2200)},
    )
    cache = _FakeRatingChangesCache({
        'h1': [RatingChange(1740700000, 1700)],
        'h2': [RatingChange(1740700000, 2200)],
    })

    original_user_db = cf_common.user_db
    original_cache2 = cf_common.cache2
    cf_common.user_db = user_db
    cf_common.cache2 = SimpleNamespace(rating_changes_cache=cache)
    captured = {}

    def fake_get_gudgitters_image(rankings):
        captured['rankings'] = rankings
        return 'fake-monthly-image'

    monkeypatch.setattr(handles_module, 'get_gudgitters_image', fake_get_gudgitters_image)
    try:
        asyncio.run(Handles.monthlygitgudders(_make_handles_cog(), ctx, 'div2', 'd=032025'))
    finally:
        cf_common.user_db = original_user_db
        cf_common.cache2 = original_cache2

    assert sent['file'] == 'fake-monthly-image'
    assert captured['rankings'] == [(0, 'u1', 'h1', 1700, 8)]


def test_mgg_wins_ranks_completed_months_and_counts_ties(monkeypatch):
    def timestamp(month, day):
        return datetime.datetime(2025, month, day).timestamp()

    members = [_FakeMember(i, f'u{i}') for i in (1, 2, 3, 4, 6)]
    guild = _FakeGuild(1, members)
    captured = {}

    async def fake_send(*, embed):
        captured['embed'] = embed

    async def convert_member(ctx, arg):
        return {member.mention: member for member in members}[arg]

    ctx = SimpleNamespace(author=members[0], guild=guild, channel=object(), send=fake_send)
    cog = _make_handles_cog()
    cog.converter = SimpleNamespace(convert=convert_member)
    monkeypatch.setattr(handles_module.paginator, 'paginate',
                        lambda bot, channel, pages, **kw: captured.update(pages=pages))
    cache = _FakeRatingChangesCache({
        f'h{i}': [SimpleNamespace(ratingUpdateTimeSeconds=timestamp(1, 10) if i == 4 else 0)]
        for i in range(1, 7)
    })
    monkeypatch.setattr(cf_common, 'cache2', SimpleNamespace(rating_changes_cache=cache))

    current_month, _ = cf_common.get_start_and_end_of_month(datetime.datetime.now())
    entries = [
        ('1', 0, timestamp(1, 2), timestamp(1, 3)),
        ('2', -100, timestamp(1, 4), timestamp(1, 5)),
        ('2', -200, timestamp(1, 4), timestamp(1, 6)),
        ('3', -100, timestamp(1, 7), timestamp(1, 8)),
        ('4', 300, timestamp(1, 12), timestamp(1, 13)),  # No rating at month start.
        ('5', 300, timestamp(1, 12), timestamp(1, 13)),  # Departed guild member.
        ('6', 300, timestamp(1, 12), timestamp(1, 13)),  # Linked in a different guild.
        ('1', -100, timestamp(3, 28), timestamp(3, 29)),  # 5 points doubled to 10.
        ('2', 0, timestamp(3, 5), timestamp(3, 6)),
        ('3', -100, timestamp(4, 2), timestamp(4, 3)),
        ('2', 300, current_month + 1, current_month + 1),  # Ongoing month.
        ('2', 300, timestamp(4, 4), None),  # Unfinished challenge.
    ]
    with closing(UserDbConn(':memory:')) as db:
        for i in range(1, 7):
            handle = f'h{i}'
            db.set_handle(i, 2 if i == 6 else guild.id, handle)
            user = cf.User(*([None] * len(cf.User._fields)))
            db.cache_cf_user(user._replace(handle=handle, rating=1800, titlePhoto=''))
        db.conn.executemany(
            "INSERT INTO challenge (user_id, rating_delta, issue_time, finish_time, "
            "problem_name, contest_id, p_index, status) VALUES (?, ?, ?, ?, 'P', 1, 'A', 0)",
            entries,
        )
        monkeypatch.setattr(cf_common, 'user_db', db)

        asyncio.run(Handles.monthlygitgudders(cog, ctx, 'wins'))
        (page,) = captured['pages']
        embed = page[1]
        assert embed.title == 'MGG All-Time Wins'
        assert embed.description.splitlines()[:3] == [
            '**#1** <@1> — **2** wins',
            '**#2** <@2> — **1** win',
            '**#2** <@3> — **1** win',
        ]
        assert embed.description.count('<@') == 3

        asyncio.run(Handles.monthlygitgudders(cog, ctx, 'wins', '<@2>'))
        assert '<@2> has **1** win.' in captured['embed'].description

        asyncio.run(Handles.monthlygitgudders(cog, ctx, 'wins', '<@4>'))
        assert '<@4> has **0** wins.' in captured['embed'].description
