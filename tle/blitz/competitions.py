"""Rated invitations and shared competition rules, independent of Discord IO."""
import asyncio
import secrets
import time
from dataclasses import asdict

from . import duels
from .model import BlitzError, Player, new_match, set_team


class Competitions:
    def __init__(self, service):
        self.service, self.store, self.accounts = service, service.store, service.accounts
        self._locks = {}

    def lock(self, guild_id):
        return self._locks.setdefault(guild_id, asyncio.Lock())

    def get(self, guild_id, code, kind=None):
        doc = self.store.competition(code, guild_id)
        if not doc or kind and doc['kind'] != kind:
            raise BlitzError('No matching invitation in this server.')
        return doc

    def open_invitation(self, guild_id, code):
        doc = self.get(guild_id, code, 'challenge')
        duels.check_channel(guild_id, doc['channel_id'])
        if doc['state'] != 'invited' or doc['expires_at'] <= time.time():
            raise BlitzError('That invitation is no longer open.')
        return doc

    def document(self, kind, guild_id, channel_id, host_id, options, *, rated=True):
        # Settings can change during a CF lookup or while a setup menu is open.
        duels.check_channel(guild_id, channel_id)
        model = new_match(guild_id, channel_id, host_id, **options)
        fields = ('mode', 'duration_minutes', 'blitz')
        return dict(id='C' + secrets.token_hex(3).upper(),
            kind=kind, guild_id=guild_id, channel_id=channel_id, host_id=host_id,
            revision=0, created_at=time.time(), message_id=None, rated=rated,
            options={key: getattr(model, key) for key in fields})

    def players(self, guild_id, users):
        if len(set(users)) != len(users):
            raise BlitzError('Each player can appear only once.')
        players = [self.accounts.player(guild_id, user) for user in users]
        handles = [p.handle.casefold() for p in players]
        if len(handles) != len(set(handles)):
            raise BlitzError('Players cannot share a Codeforces account.')
        return players

    def require_available(self, guild_id, users, *, excluding=None):
        wanted = set(users)
        db = duels.server_database()
        channel = db.get_duel_channel(guild_id) if db else None
        now = time.time()
        for doc in self.store.competitions(guild_id=guild_id, kind='challenge', states=('invited',), limit=-1):
            if (doc['id'] != excluding and doc['ladder'] == 'blitz' and doc['channel_id'] == channel
                    and doc['expires_at'] > now
                    and any(wanted.intersection(entry['users']) for entry in doc['entries'])):
                raise BlitzError('A player already has a Blitz invitation. Accept, decline or withdraw it first.')
        for match in self.store.live():
            if match.guild_id != guild_id or (excluding and match.context.get('competition_id') == excluding):
                continue
            if wanted.intersection(p.user_id for t in match.teams.values() for p in t.players):
                raise BlitzError('A player already has a scheduled or active game. Finish it first.')
        for doc in self.store.competitions(guild_id=guild_id, states=('queued', 'running'), limit=-1):
            if doc['id'] != excluding and wanted.intersection(uid for e in doc['entries'] for uid in e['users']):
                raise BlitzError('A player already has another match scheduled.')

    def invite(self, guild_id, channel_id, host_id, *, opponent=None, rated=True,
               lineup=None, standard_blitz=False, **options):
        home, away = [host_id], [opponent] if opponent is not None else []
        players = self.players(guild_id, home + away)
        self.require_available(guild_id, home + away)
        doc = self.document('challenge', guild_id, channel_id, host_id, options, rated=rated)
        if lineup:
            doc['lineup'] = lineup
        names = {p.user_id: p.handle for p in players}
        doc.update(state='invited', expires_at=time.time() + 900, accepted=[host_id],
                   team_size=1, ladder='blitz',
                   entries=[dict(id='A', users=home, name=' + '.join(names[u] for u in home)),
                            dict(id='B', users=away, name=' + '.join(names[u] for u in away) or 'Open seat')])
        if standard_blitz:
            doc['standard_blitz'] = True
            doc['expires_at'] = doc['created_at'] + 300
        self.store.create_competition(doc)
        return doc

    def practice(self, guild_id, channel_id, user_id, lineup, options):
        self.require_available(guild_id, [user_id])
        player = self.accounts.player(guild_id, user_id)
        doc = self.document('challenge', guild_id, channel_id, user_id, options, rated=False)
        doc.update(practice=True, lineup=lineup, state='queued', ladder='blitz', team_size=1,
                   entries=[dict(id='A', users=[user_id], name=player.handle)],
                   fixture=dict(id='Practice', players=['A'], state='scheduled',
                       game_id=new_match(guild_id, channel_id, user_id).id, thread_id=None,
                       scheduled_at=time.time(), attempt=1, history=[], error=None, roster=[[asdict(player)]]))
        self.store.create_competition(doc)
        return doc

    def accept(self, guild_id, code, user_id, *, invitation_id=None):
        doc = self.open_invitation(guild_id, code)
        if doc['ladder'] == 'blitz' and user_id == doc['host_id']:
            raise BlitzError('You already joined. Waiting for your opponent to accept.')
        home, away = doc['entries']
        users = home['users'] + away['users']
        if user_id not in users:
            if away['users']:
                raise BlitzError('This invitation is for its tagged players.')
            away.update(users=[user_id], name=self.accounts.player(guild_id, user_id).handle)
        if user_id not in doc['accepted']:
            doc['accepted'].append(user_id)
        all_users = home['users'] + away['users']
        if away['users'] and set(all_users).issubset(doc['accepted']):
            # The live button can be clicked after the invitation was sent
            # but before its message ID was saved. Keep it distinct from the
            # new countdown when recovery searches the channel history.
            if not doc.get('message_id') and invitation_id is not None:
                doc['message_id'] = invitation_id
            self.queue_challenge(doc)
        self.store.save_competition(doc)
        return doc

    def queue_challenge(self, doc):
        users = [uid for entry in doc['entries'] for uid in entry['users']]
        self.require_available(doc['guild_id'], users, excluding=doc['id'])
        players = self.players(doc['guild_id'], users)
        if doc.get('standard_blitz') and any(entry['name'].casefold() != player.handle.casefold()
                for entry, player in zip(doc['entries'], players)):
            raise BlitzError('A linked main changed. Withdraw this challenge and start a new one.')
        duels.check_players(self, doc['guild_id'], users, excluding=doc['id'])
        # A fresh message is needed to notify both players. It becomes the board.
        doc['invitation_id'], doc['message_id'] = doc.get('message_id'), None
        size = doc['team_size']
        for entry, side in zip(doc['entries'], (players[:size], players[size:])):
            entry['name'] = ' + '.join(p.handle for p in side)
        doc['fixture'] = dict(id='DUEL', players=['A', 'B'], state='scheduled',
            game_id=new_match(doc['guild_id'], doc['channel_id'], doc['host_id']).id,
            thread_id=None, scheduled_at=time.time(), attempt=1, history=[], error=None,
            roster=[[asdict(p) for p in players[:size]], [asdict(p) for p in players[size:]]])
        doc['state'] = 'queued'

    def decline(self, guild_id, code, user_id, *, manager=False):
        doc = self.get(guild_id, code, 'challenge')
        if doc['state'] != 'invited':
            raise BlitzError('Only an open invitation can be declined. Use the game’s controls once it starts.')
        if not manager and user_id not in [uid for e in doc['entries'] for uid in e['users']]:
            raise BlitzError('Only an invited player or moderator can close this invitation.')
        doc['state'] = 'cancelled'
        self.store.save_competition(doc)
        return doc

    def make_game(self, doc, fixture, thread_id):
        existing = self.store.get(fixture['game_id'])
        if existing:
            if existing.guild_id != doc['guild_id'] or existing.context.get('competition_id') != doc['id']:
                raise BlitzError('The saved match does not belong to this invitation.')
            return existing
        match = new_match(doc['guild_id'], thread_id, doc['host_id'], **fixture.get('options', doc['options']))
        match.id = fixture['game_id']
        entries = {entry['id']: entry for entry in doc['entries']}
        for key, entry_id, roster in zip(('blue', 'red'), fixture['players'], fixture['roster']):
            set_team(match, key, [Player.from_dict(p) for p in roster])
            match.teams[key].name = entries[entry_id]['name']
        match.context = dict(competition_id=doc['id'], fixture_id=fixture['id'],
            kind=doc['kind'], rated=doc.get('rated', True), ladder=doc['ladder'],
            entries=dict(zip(('blue', 'red'), fixture['players'])),
            # The board takes over the thread's starter message in the parent
            # channel, so the thread itself only carries the feed.
            board_channel=doc['channel_id'])
        if doc.get('practice'):
            match.context.update(kind='practice', lineup=doc['lineup'])
        elif doc.get('standard_blitz'):
            match.context['lineup'] = doc['lineup']
        if 'invitation_id' in doc:
            match.context['duel_countdown'] = 'preparing'
        match.state, match.scheduled_at = 'scheduled', fixture['scheduled_at']
        self.store.create(match)
        return match

    def settle(self, match):
        if self.store.result_receipt(match.id):
            return
        doc = self.get(match.guild_id, match.context['competition_id'])
        doc['state'] = 'finished' if match.state == 'finished' else 'cancelled'
        doc['fixture']['state'] = doc['state']
        doc['result_game_id'] = match.id
        self.store.commit_result(match, doc)

    def expire(self):
        # Close pending invitations after a channel move. Existing games keep their threads.
        db = duels.server_database()
        channels = {}
        for doc in self.store.competitions(kind='challenge', states=('invited',), limit=10000):
            gid = doc['guild_id']
            if db is not None and gid not in channels:
                channels[gid] = db.get_duel_channel(gid)
            if doc['expires_at'] <= time.time():
                doc['state'] = 'expired'
            elif gid in channels and channels[gid] != doc['channel_id']:
                doc['state'] = 'cancelled'
            else:
                continue
            self.store.save_competition(doc)

    def resign(self, match, user_id):
        if match.context.get('unpublished_problem'):
            raise BlitzError('Wait for the board to update before resigning.')
        if 'paused_at' in match.context:
            raise BlitzError('Wait for the duel to resume before resigning.')
        if match.mode == 'blitz' and match.ends_at and time.time() >= match.ends_at:
            raise BlitzError('Time is up. Waiting for the final verdicts.')
        if not match.context or match.state != 'active' or time.time() < match.starts_at:
            raise BlitzError('Resign is available to players after a competitive game starts.')
        side = next((key for key, team in match.teams.items()
                     if any(p.user_id == user_id for p in team.players)), None)
        if side is None:
            raise BlitzError('Only a player in this game can resign.')
        match.state, match.finished_at, match.finish_reason = 'finished', time.time(), 'resignation'
        match.winner = next((key for key in match.teams if key != side), None)
        match.reserve = []
        from tle.blitz.display import score_feed
        lines = score_feed(match)
        self.store.save(match, feed=lines)
        self.settle(match)
