"""Serializable match state and validation, with no Discord or network imports."""
import re
import secrets
import time
from dataclasses import asdict, dataclass, field
from typing import Dict, List, Optional

HANDLE_PATTERN = re.compile(r'^[A-Za-z0-9_.-]{3,24}$')
LIVE_STATES = ('scheduled', 'active', 'settling')


class BlitzError(ValueError):
    """An actionable, safe-to-display game error."""


@dataclass
class Problem:
    contest_id: int
    index: str
    name: str
    rating: int

    @property
    def key(self):
        return f'{self.contest_id}/{self.index}'

    @property
    def url(self):
        return f'https://codeforces.com/contest/{self.contest_id}/problem/{self.index}'

    @classmethod
    def from_api(cls, data):
        return cls(data['contestId'], data['index'], data['name'], data['rating'])


@dataclass
class Player:
    handle: str
    user_id: Optional[int] = None
    linked: bool = False

    @classmethod
    def from_dict(cls, data):
        # Only the rostered handle is eligible, including in older snapshots.
        return cls(data['handle'], data.get('user_id'), linked=data.get('linked', False))


@dataclass
class Team:
    name: str
    color: int
    players: List[Player] = field(default_factory=list)

    @property
    def shown(self):
        return self.name


@dataclass
class Tile:
    problem: Problem
    owner: Optional[str] = None
    available_at: float = 0
    locked: bool = False
    blitz_wrong: Optional[Dict[str, int]] = None


@dataclass
class Match:
    id: str
    guild_id: int
    channel_id: int
    host_id: int
    duration_minutes: int = 40
    mode: str = 'blitz'
    state: str = 'lobby'
    teams: Dict[str, Team] = field(default_factory=dict)
    tiles: List[Tile] = field(default_factory=list)
    reserve: List[Problem] = field(default_factory=list)
    events: List[dict] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    scheduled_at: Optional[float] = None
    starts_at: Optional[float] = None
    ends_at: Optional[float] = None
    finished_at: Optional[float] = None
    last_poll: Optional[float] = None
    last_error: Optional[str] = None
    winner: Optional[str] = None
    finish_reason: Optional[str] = None
    message_id: Optional[int] = None
    revision: int = 0
    demo: bool = False
    context: dict = field(default_factory=dict)
    feed_on: bool = True
    feed_seen: List[int] = field(default_factory=list)
    feed_events: int = 0
    feed_result: bool = False  # The result line has been posted to the feed.
    blitz: Optional[dict] = None
    next_at: Optional[int] = None  # Earliest reveal following a Blitz solve.

    @property
    def handles(self):
        return [p.handle for t in self.teams.values() for p in t.players]

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, data):
        data = dict(data)
        data['teams'] = {
            key: Team(value['name'], value['color'],
                      [Player.from_dict(p) for p in value['players']])
            for key, value in data['teams'].items()
        }
        data['tiles'] = [Tile(**dict(t, problem=Problem(**t['problem']))) for t in data['tiles']]
        data['reserve'] = [Problem(**p) for p in data['reserve']]
        return cls(**data)


def new_match(guild_id, channel_id, host_id, **options):
    from .rules import schedule, validate
    options.setdefault('blitz', schedule())
    match = Match(secrets.token_hex(12).upper(), guild_id, channel_id, host_id, **options)
    if match.mode != 'blitz':
        raise BlitzError('Expected a Blitz match.')
    validate(match.blitz, match.duration_minutes)
    return match


def set_team(match, name, players):
    if len(players) != 1 or name not in ('blue', 'red'):
        raise BlitzError('Each side needs exactly one player.')
    player, = players
    for key, team in match.teams.items():
        if key == name:
            continue
        other, = team.players
        if other.handle.casefold() == player.handle.casefold() or (
                player.user_id is not None and other.user_id == player.user_id):
            raise BlitzError('Players cannot share an account.')
    match.teams[name] = Team(name, int(name == 'red'), players)
