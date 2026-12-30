"""Blitz duels, solo practice and moderator simulations."""
import asyncio
import copy
import logging
import math
import os
import time

import discord
from discord.ext import commands, tasks

from tle import constants
from tle.blitz import rulings, timing, transitions
from tle.blitz.board import BlitzBoard
from tle.blitz.codeforces import CodeforcesClient
from tle.blitz.competition_runtime import CompetitionRuntime
from tle.blitz.competition_views import CompetitionControls
from tle.blitz.competitions import Competitions
from tle.blitz.display import final_line
from tle.blitz.feed import CANCELLED, OPENING_PREFIX, duel_users, opening_line, player_tags
from tle.blitz.model import LIVE_STATES, BlitzError
from tle.blitz.progress import deliver_progress
from tle.blitz.rank_colors import board_ranks
from tle.blitz.rules import DUEL_COUNTDOWN
from tle.blitz.service import Service
from tle.blitz.setup_view import answer_closed_menu
from tle.blitz.simulation.session import Sessions
from tle.blitz.standings import Board, deliver
from tle.blitz.store import BlitzStore
from tle.util.discord_common import FeatureDisabledSilent

from ._blitz_debug import BlitzDebugMixin
from ._blitz_mode import StandaloneMixin

ARCHIVED_THREAD = 50083  # Discord's error code for editing inside an archived thread.


async def board_channel(bot, match):
    """Competitive boards sit in the parent channel; the thread keeps the feed."""
    channel_id = match.context.get('board_channel') or match.channel_id
    return bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)


class Blitz(BlitzDebugMixin, StandaloneMixin, commands.Cog, command_attrs={'ignore_extra': False}):
    """Rated Codeforces races and solo practice."""

    def __init__(self, bot):
        self.bot = bot
        self.logger = logging.getLogger(__name__)
        self.store = BlitzStore(os.path.join(constants.DB_DIR, 'blitz.db'))
        self.playtests = Sessions()
        self.api = CodeforcesClient()
        self.service = Service(self.store, self.api)
        self.competitions = Competitions(self.service)
        self.competition_runtime = CompetitionRuntime(self)
        self._restore_pending = True
        self._game_tasks = {}
        self._countdowns = {}
        self._transitions = {}
        self.duel_votes = {}
        self._publish_retry_at = {}

    async def cog_load(self):
        self.store.track_reveals = True
        for match in self.store.for_views():
            if match.message_id:
                self.bot.add_view(BlitzBoard(self, match), message_id=match.message_id)
        for doc in self.store.competitions(states=('invited',), limit=-1):
            if doc.get('message_id'):
                self.bot.add_view(CompetitionControls(self, doc), message_id=doc['message_id'])
        self.judge_loop.start()

    async def cog_unload(self):
        self.judge_loop.cancel()
        task = self.judge_loop.get_task()
        if task:
            try:
                await task
            except asyncio.CancelledError:
                pass
        # A reloaded extension must not leave buttons bound to a closed store.
        for view in getattr(self.bot, 'persistent_views', ()):
            if getattr(view, 'cog', None) is self:
                view.stop()
        for vote in list(self.duel_votes.values()):
            vote.stop()
        timers = list(self._game_tasks.values()) + list(self._countdowns.values())
        timers.extend(task for _, task in self._transitions.values())
        for timer in timers:
            timer.cancel()
        await asyncio.gather(*timers, return_exceptions=True)
        await self.api.close()
        self.store.close()

    @commands.Cog.listener()
    async def on_interaction(self, interaction):
        await answer_closed_menu(interaction)

    async def cog_check(self, ctx):
        if ctx.guild is None:
            raise commands.NoPrivateMessage('Use this command in a server channel.')
        return True

    async def open_after_countdown(self, saved):
        # Don't wait for a five-second poll cycle or another duel's API requests.
        try:
            await transitions.wait_until(saved.scheduled_at)
            async with self.service.lock(saved.guild_id, saved.channel_id):
                match = self.store.get(saved.id)
                if not match or not self.service.start_prepared(match, time.time()):
                    return
            await self.publish_pending(match)
        except Exception:
            self.logger.exception('Could not open Blitz %s. The judge will retry.', saved.id)
        finally:
            self._countdowns.pop(saved.id, None)

    async def publish(self, match):
        """Update the shared scoreboard without extra channel messages."""
        latest = self.store.latest(match.guild_id, match.channel_id)
        if latest is None or latest.id != match.id:
            # A delayed poll or an old private panel must not take the shared
            # message back from a newer round, even before that round is sent.
            self.store.mark_published(match)
            return
        try:
            channel = await board_channel(self.bot, match)
        except discord.NotFound:
            if match.state in LIVE_STATES:
                raise
            self.store.mark_published(match)  # A finished game's thread is gone. Nothing to update.
            return
        if hasattr(self, '_transitions'):
            transitions.schedule(self, match)
        countdown = match.context.get('duel_countdown') if match.state == 'scheduled' else None
        if countdown == 'ready':
            # Persist the deadline only once Discord accepts the board. Retries
            # get the entire countdown, restored sent boards keep their deadline.
            match.scheduled_at = math.ceil(time.time()) + DUEL_COUNTDOWN
        preview = match
        if timing.delivering(match):
            opening = await timing.confirmed_opening(channel, match, time.time())
            if opening is not None:
                # Discord confirmed an earlier edit. Start judging even if
                # refreshing the board now fails or the process restarts.
                timing.prepare_delivery(match, opening)
                match.message_id = match.message_id or match.channel_id
                self.store.save(match, publish=False)
            else:
                # Rendering, rate limits and uploads can take several seconds.
                # Wait for Discord's timestamp to commit the real opening.
                preview = copy.deepcopy(match)
                timing.prepare_delivery(preview, time.time())
        view = BlitzBoard(self, preview)
        previous = None
        message_id = match.message_id
        if not message_id:
            previous = self.store.previous_board(match.guild_id, match.channel_id, match.id)
            if match.context.get('board_channel'):
                # A thread created from a message shares its ID: the board
                # replaces that starter message in the parent channel.
                message_id = match.channel_id
            elif previous and previous.state not in LIVE_STATES:
                message_id = previous.message_id
        message = None
        if message_id:
            try:
                message = channel.get_partial_message(message_id)
                edited = await deliver(message.edit, view, edit=True, content=None, embeds=[])
                timestamp = getattr(edited, 'edited_at', None)
            except discord.NotFound:
                message = None
            except discord.HTTPException as exc:
                if exc.code != ARCHIVED_THREAD or match.state in LIVE_STATES:
                    raise
                # Discord refuses edits in an archived thread. A finished board can
                # keep its old look, and retrying every cycle would never succeed.
                self.store.mark_published(match)
                return
        if message is None:
            message = await deliver(channel.send, view)
            timestamp = getattr(message, 'created_at', None)
        delivered_at = timestamp.timestamp() if timestamp else time.time()
        refresh = False
        if countdown == 'ready':
            deadline = math.ceil(delivered_at) + DUEL_COUNTDOWN
            refresh = deadline > match.scheduled_at
            match.scheduled_at = max(match.scheduled_at, deadline)
            match.context['duel_countdown'] = 'sent'
        revealed = timing.delivering(match)
        if revealed:
            timing.prepare_delivery(match, delivered_at)
            refresh = match.ends_at != preview.ends_at
        if match.message_id != message.id or countdown == 'ready' or revealed:
            match.message_id = message.id
            self.store.save(match, publish=False)
            if previous and previous.message_id == message.id:
                previous.message_id = None
                self.store.save(previous, publish=False)
                self.store.mark_published(previous)
        if refresh:
            # Correct the displayed deadline without restarting the clock.
            self.store.queue_board(match)
        else:
            self.store.mark_published(match)
        vote = getattr(self, 'duel_votes', {}).get(match.id)
        if vote and not vote.open_for(match):
            await vote.close()
        if countdown in ('ready', 'sent') and match.id not in self._countdowns:
            self._countdowns[match.id] = asyncio.create_task(self.open_after_countdown(match))

    async def private_reply(self, ctx, *, embed, view=None):
        return await deliver(ctx.send, view, embed=embed, ephemeral=ctx.interaction is not None)

    async def restore_boards(self):
        """Restore live timers and undelivered updates. Leave published results alone."""
        for match in self.store.live():
            self._publish_retry_at.pop(match.id, None)
            self.store.queue_board(match)
        await self.publish_pending()

    async def publish_pending(self, immediate=None):
        """Publish one time-sensitive update or drain the saved board queue."""
        for saved in ([immediate] if immediate else self.store.pending_boards()):
            if self._publish_retry_at.get(saved.id, 0) > time.monotonic():
                continue
            lock = self.service.lock(saved.guild_id, saved.channel_id)
            if lock.locked():
                continue
            async with lock:
                opening = False
                try:
                    game = self.store.get(saved.id)
                    if (game.mode == 'blitz' and game.state in ('finished', 'cancelled')
                            and game.context.get('competition_id') and 'result' not in game.context):
                        continue  # Wait for the rating transaction.
                    opening = self.service.opening_board(game)
                    if opening:
                        # Commit the cleared failure timer with the successful
                        # countdown or first reveal. Failed edits use the DB copy.
                        game.context.pop('setup_failed_since', None)
                    await self.publish(game)
                    self._publish_retry_at.pop(saved.id, None)
                except Exception:
                    # A missing permission or a transient Discord failure in
                    # one channel must not strand results in other channels.
                    delay = 5 if saved.mode == 'blitz' and saved.state in LIVE_STATES else 30
                    self._publish_retry_at[saved.id] = time.monotonic() + delay
                    self.logger.warning('Could not update board %s; retrying', saved.id, exc_info=True)
                    if opening:
                        self.service.opening_board_failed(saved.id)

    async def publish_feed(self):
        """Post queued match updates in order, one per line."""
        blocked = set()
        remaining = 50
        for row_id, match_id, channel_id, text in self.store.feed_window():
            if not remaining:
                break
            if channel_id in blocked or self._publish_retry_at.get(f'feed:{channel_id}', 0) > time.monotonic():
                # A different thread's send can outlast this cooldown. Defer
                # the whole channel so a newer line never overtakes the first.
                blocked.add(channel_id)
                continue
            opening = text.startswith(OPENING_PREFIX)
            if (opening or text.startswith('New **[')) and timing.delivering(self.store.get(match_id)):
                blocked.add(channel_id)  # Never reveal a link ahead of the board.
                continue
            remaining -= 1
            progress = self.store.progress_for(row_id)
            message_id = None
            try:
                channel = self.bot.get_channel(channel_id) or await self.bot.fetch_channel(channel_id)
                solve = '**AC**' in text and '<@' in text
                match = self.store.get(match_id) if solve or text.startswith('**') else None
                if opening and (text != opening_line(match) or timing.paused(match) or time.time() >= match.ends_at):
                    self.store.ack_feed(row_id)  # A delayed retry must not ping for an old problem.
                    continue
                users = duel_users(match)
                final = users and match.state == 'finished' and text == final_line(match)
                cancelled = users and match.state == 'cancelled' and text == CANCELLED
                mentions = discord.AllowedMentions.none()
                if solve or opening or final or cancelled:
                    # Only the actual duel roster can be pinged, even on a retried post.
                    mentions.users = [discord.Object(id=uid) for uid in users]
                # AUTOINCREMENT is unique across matches and stable on retry.
                # Even the largest SQLite row ID fits Discord's 25-char limit.
                nonce = f'feed-{row_id}'
                if progress:
                    table = None
                    if solve and users:
                        table = Board.for_solve(match, progress[0], ranks=board_ranks(self, match))
                    message_id = await deliver_progress(channel, text, nonce, progress, mentions, table=table)
                elif final or cancelled:
                    table = Board.snapshot(match, False, ranks=board_ranks(self, match)) if final else None
                    await deliver(channel.send, table=table, content=f'{text}   {player_tags(users)}',
                                  nonce=nonce, allowed_mentions=mentions)
                elif text.startswith(rulings.PREFIX) and users and match.state == 'active':
                    table = Board.snapshot(match, False, ranks=board_ranks(self, match))
                    await deliver(channel.send, table=table, content=text, nonce=nonce)
                else:
                    await channel.send(text, allowed_mentions=mentions, suppress_embeds=True, nonce=nonce)
            except discord.NotFound:
                pass  # The channel or thread is gone; drop its messages.
            except Exception:
                # Transport timeouts and rendering failures must stay local
                # to the affected thread, just like rejected Discord sends.
                blocked.add(channel_id)
                self._publish_retry_at[f'feed:{channel_id}'] = time.monotonic() + 30
                self.logger.warning('Could not post Blitz feed for %s; retrying', match_id, exc_info=True)
                continue
            self._publish_retry_at.pop(f'feed:{channel_id}', None)
            if progress:
                self.store.acknowledge_progress(match_id, row_id, progress[0], message_id)
            else:
                self.store.ack_feed(row_id)

    async def poll_game(self, saved):
        try:
            await self.service.tick(on_blitz_update=self.publish_pending, games=[saved])
        except Exception:
            self.logger.exception('Blitz poll failed for %s. Will retry.', saved.id)
        finally:
            self._game_tasks.pop(saved.id, None)

    def poll_blitz(self):
        now = time.time()
        for saved in self.store.live():
            if saved.id in self._game_tasks or not self.service.due(saved, now):
                continue
            self._game_tasks[saved.id] = asyncio.create_task(self.poll_game(saved))

    @tasks.loop(seconds=1)
    async def judge_loop(self):
        try:
            if self._restore_pending:
                self._restore_pending = False
                await self.restore_boards()
            try:
                await self.competition_runtime.tick()
            except Exception:
                self.logger.exception('Competition update failed. Continuing active games.')
            self.poll_blitz()
            await self.competition_runtime.settle_pending()
            await self.publish_pending()
            await self.publish_feed()
            await self.competition_runtime.publish_pending()
        except Exception:
            self.logger.exception('Blitz judge cycle failed; it will retry on the next cycle')

    @judge_loop.before_loop
    async def before_judge(self):
        await self.bot.wait_until_ready()

    async def cog_command_error(self, ctx, error):
        error.handled = True
        original = error
        seen = set()
        while hasattr(original, 'original') and id(original) not in seen:
            seen.add(id(original))
            original = original.original
        if isinstance(original, FeatureDisabledSilent):
            return  # The channel gate has already notified the player.
        command = getattr(ctx, 'command', None)
        title = 'Blitz'
        if isinstance(original, (BlitzError, commands.UserInputError, commands.CheckFailure)):
            message = str(original)
        elif isinstance(original, discord.Forbidden):
            message = 'I need View Channel, Send Messages, Embed Links, Attach Files, and Read Message History here.'
        else:
            self.logger.error('Blitz command failed', exc_info=(type(original), original, original.__traceback__))
            message = f'That command failed. Try /{title.lower()} board to check the current match, or retry in a moment.'
        embed = discord.Embed(title=title, description=message, color=0xFFB66C)
        if isinstance(original, commands.UserInputError) and command:
            usage = f';{command.qualified_name} {command.usage or command.signature}'.strip()
            embed.add_field(name='Usage', value=f'`{usage}`\nExamples with `;help {command.qualified_name}`', inline=False)
        await ctx.send(embed=embed,
                       ephemeral=ctx.interaction is not None, allowed_mentions=discord.AllowedMentions.none())


async def setup(bot):
    await bot.add_cog(Blitz(bot))
