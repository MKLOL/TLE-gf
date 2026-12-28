"""Restart-safe Discord threads, scheduled games, and retryable announcements."""
import logging
import re
import time
from datetime import datetime, timezone

import discord

from . import display, duels
from .model import BlitzError


class CompetitionRuntime:
    def __init__(self, cog):
        self.cog, self.bot, self.competitions, self.store = cog, cog.bot, cog.competitions, cog.store
        self.logger = logging.getLogger(__name__)
        self.retry_at = {}

    async def channel(self, channel_id):
        return self.bot.get_channel(channel_id) or await self.bot.fetch_channel(channel_id)

    async def recover_message(self, channel, doc, marker, history=None):
        # A crash may leave a sent message without a recorded ID. Cache only for
        # this batch, so the next retry always sees uncertain sends from this one.
        if history is None:
            history = {}
        start = doc['created_at']
        since, messages = history.get(channel.id, (None, {}))
        if since is None or start < since:
            bounds = dict(after=datetime.fromtimestamp(start, timezone.utc))
            if since is not None:
                bounds['before'] = datetime.fromtimestamp(since, timezone.utc)
            async for message in channel.history(limit=None, **bounds):
                # The old invitation and its new countdown share a challenge code.
                if doc.get('invitation_id') and message.id == doc['invitation_id']:
                    continue
                if message.author.id == self.bot.user.id:
                    if match := re.search(r'`(C[0-9A-F]{6})`$', getattr(message, 'content', '') or ''):
                        messages['Blitz ' + match[1]] = message
                    # The initial Blitz board has components only. Its container
                    # carries the challenge code without a visible recovery footer.
                    if 'invitation_id' in doc and any(
                            item.id == int(doc['id'], 16) for item in getattr(message, 'components', ())):
                        messages[marker] = message
                    for embed in message.embeds:
                        if embed.footer.text:
                            messages[embed.footer.text] = message
            history[channel.id] = (start, messages)
        return messages.get(marker)

    def prepare_blitz_send(self, doc):
        if doc['state'] == 'invited':
            users = doc['entries'][1]['users']
        elif doc['state'] == 'queued' and 'invitation_id' in doc:
            users = [entry['users'][0] for entry in doc['entries']]
        else:
            return discord.AllowedMentions.none()
        return discord.AllowedMentions(everyone=False, roles=False, replied_user=False,
                                       users=[discord.Object(id=uid) for uid in users])

    async def announce(self, doc):
        from .competition_views import CompetitionControls

        channel = await self.channel(doc['channel_id'])
        message = None
        if doc.get('message_id'):
            try:
                message = await channel.fetch_message(doc['message_id'])
            except discord.NotFound:
                pass
        else:
            message = await self.recover_message(channel, doc, f"Blitz {doc['id']}")
        if message and doc['kind'] == 'challenge' and doc.get('fixture', {}).get('board_on_anchor'):
            # The game board now lives in this message, so leave it alone.
            self.store.mark_competition_published(doc)
            return message
        if doc['state'] == 'invited':
            # The setting may have changed during a failed send or history lookup.
            duels.check_channel(doc['guild_id'], doc['channel_id'])
        if not message and doc['state'] in ('expired', 'cancelled'):
            # Never recreate an undelivered or deleted challenge just to close it.
            self.store.mark_competition_published(doc)
            return None
        kwargs = dict(view=CompetitionControls(self.cog, doc), allowed_mentions=discord.AllowedMentions.none())
        challenge_text = display.challenge_text
        if not message and not doc.get('message_id'):
            kwargs['allowed_mentions'] = self.prepare_blitz_send(doc)
        if 'invitation_id' in doc and doc['state'] == 'queued':
            from tle.blitz.board import preparing_board
            kwargs['view'] = preparing_board(doc)
        else:
            kwargs.update(content=challenge_text(doc), embed=None)
        if message:
            await message.edit(**kwargs)
        else:
            message = await channel.send(**kwargs)
        dirty = doc.get('message_id') != message.id
        doc['message_id'] = message.id
        if dirty:
            self.store.save_competition(doc)
            if doc.get('invitation_id') and doc['state'] == 'queued':
                # Keep the invitation in chat and link to the durable board without another ping.
                title = challenge_text(doc).split('\n', 1)[0]
                try:
                    await channel.get_partial_message(doc['invitation_id']).edit(
                        content=f'{title}\n-# Accepted · [Open board]({message.jump_url})',
                        view=None, allowed_mentions=discord.AllowedMentions.none())
                except discord.HTTPException:
                    self.logger.info('Could not update accepted Blitz invitation %s', doc['id'])
        self.store.mark_competition_published(doc)
        return message

    async def ensure_thread(self, doc, fixture, history=None):
        parent = await self.channel(doc['channel_id'])
        thread = None
        if fixture.get('thread_id'):
            try:
                thread = await self.channel(fixture['thread_id'])
            except discord.NotFound:
                # Someone deleted the kept thread (e.g. before a replay). Its starter
                # message cannot host a second thread, so post a fresh anchor.
                fixture['thread_id'] = None
                fixture.pop('board_on_anchor', None)
        names = {e['id']: e['name'] for e in doc['entries']}
        names_text = ' vs '.join(names[p] for p in fixture['players'])
        name = f'{names_text} ({"Solo practice" if doc.get("practice") else "Blitz"})'
        if thread is None:
            if not doc.get('message_id'):
                await self.announce(doc)
            anchor_id = doc['message_id']
            # A thread created from a message has that message's ID. Fetch first:
            # after an uncertain create/restart, the very same thread is recovered.
            try:
                thread = await self.channel(anchor_id)
            except discord.NotFound:
                anchor = parent.get_partial_message(anchor_id)
                try:
                    thread = await anchor.create_thread(name=name[:100], auto_archive_duration=1440,
                                                        reason='Blitz match')
                except discord.Forbidden:
                    # A definite rejection needs the permission notice. Looking
                    # up a nonexistent thread would mask it with a 404.
                    raise
                except discord.HTTPException:
                    thread = await self.channel(anchor_id)
            fixture['thread_id'] = thread.id
            self.store.save_competition(doc)
        if getattr(thread, 'archived', False):
            await thread.edit(archived=False, reason='Match is scheduled or running')
        return thread

    async def prepare(self, doc, fixture, history=None):
        thread = await self.ensure_thread(doc, fixture, history)
        game = self.competitions.make_game(doc, fixture, thread.id)
        if game.state in ('finished', 'cancelled'):
            return  # A concurrent poll finished it. Settlement owns the final state.
        state = 'active' if game.state in ('active', 'settling') else 'scheduled'
        on_anchor = bool(game.context.get('board_channel')) or fixture.get('board_on_anchor', False)
        dirty = (fixture['state'] != state or fixture.get('error') is not None
                 or fixture.get('board_on_anchor', False) != on_anchor)
        fixture.update(state=state, error=None, board_on_anchor=on_anchor)
        if doc['kind'] == 'challenge' and doc['state'] != 'running':
            doc['state'], dirty = 'running', True
        if dirty:
            self.store.save_competition(doc)

    async def settle_pending(self):
        for saved in self.store.unsettled_games():
            async with self.competitions.lock(saved.guild_id):
                try:
                    self.competitions.settle(self.store.get(saved.id))
                except Exception:
                    self.logger.exception('Could not settle Blitz game %s; will retry', saved.id)

    async def publish_pending(self):
        for saved in self.store.pending_competitions():
            if self.retry_at.get(saved['id'], 0) > time.monotonic():
                continue
            async with self.competitions.lock(saved['guild_id']):
                doc = self.store.competition(saved['id'])
                if doc.get('fixture', {}).get('setup_expired'):
                    # A deleted channel or missing permission may be the cause.
                    # Try closing the existing anchor once, never repost it.
                    try:
                        if doc.get('message_id'):
                            await self.close_failed_setup(doc)
                    except Exception:
                        self.logger.warning('Could not close failed Blitz setup %s', doc['id'], exc_info=True)
                    self.store.mark_competition_published(doc)
                    continue
                try:
                    await self.announce(doc)
                except Exception:
                    self.retry_at[saved['id']] = time.monotonic() + 30
                    self.logger.warning('Could not publish Blitz competition %s; retrying', saved['id'], exc_info=True)

    async def close_failed_setup(self, doc):
        channel = await self.channel(doc['channel_id'])
        anchor = channel.get_partial_message(doc['message_id'])
        if 'invitation_id' in doc:
            # The duel countdown uses Components V2, which cannot accept content.
            from .board import preparing_board
            await anchor.edit(view=preparing_board(doc), allowed_mentions=discord.AllowedMentions.none())
        else:
            await anchor.edit(content=display.challenge_text(doc), view=None, allowed_mentions=discord.AllowedMentions.none())

    def setup_failed(self, key, message):
        # Called under the guild lock, after a failed preparation attempt. A
        # crash can leave a queued fixture whose game was already committed.
        doc = self.store.competition(key[0])
        if doc['state'] not in ('queued', 'running') or doc['fixture']['id'] != key[1]:
            return
        fixture = doc['fixture']
        changed = fixture.get('error') != message
        if doc['state'] == 'queued' and self.store.get(fixture['game_id']) is None:
            now = time.time()
            if 'setup_failed_since' not in fixture:
                fixture['setup_failed_since'] = now
                changed = True
            elif now - fixture['setup_failed_since'] >= 10 * 60:
                doc['state'] = fixture['state'] = 'cancelled'
                fixture.update(setup_expired=True, error='Match cancelled. Setup failed for 10 minutes. Try again.')
                self.store.save_competition(doc)
                self.retry_at.pop(key, None)
                self.retry_at.pop(doc['id'], None)
                self.logger.warning('Cancelled Blitz setup %s after repeated failures', doc['id'])
                return
        self.retry_at[key] = time.monotonic() + 30
        if changed:
            fixture['error'] = message
            self.store.save_competition(doc)
        self.logger.warning('Could not prepare Blitz %s/%s', *key, exc_info=True)

    async def tick(self):
        await self.settle_pending()
        self.competitions.expire()
        history = {}
        documents = self.store.competitions(states=('queued', 'running'), limit=10000)
        for saved in reversed(documents):  # Recover the oldest anchors first for each channel.
            async with self.competitions.lock(saved['guild_id']):
                doc = self.store.competition(saved['id'])
                if doc['state'] not in ('queued', 'running'):
                    continue
                fixture = doc['fixture']
                key = (doc['id'], fixture['id'])
                if fixture['state'] not in ('scheduled', 'starting', 'active') or self.retry_at.get(key, 0) > time.monotonic():
                    continue
                try:
                    await self.prepare(doc, fixture, history)
                except Exception as exc:
                    message = ('I need View Channel, Send Messages, Read Message History, Create Public Threads, '
                               'and Send Messages in Threads here.' if isinstance(exc, discord.Forbidden) else
                               str(exc) if isinstance(exc, BlitzError) else 'Discord preparation failed. Retrying in 30 seconds.')
                    self.setup_failed(key, message)
        await self.publish_pending()
