import asyncio
import datetime
import io
import logging
import os
import subprocess
import sys
import time
import textwrap

import discord
from discord.ext import commands

from tle import constants
from tle.util import codeforces_common as cf_common
from tle.util.codeforces_common import pretty_time_format
from tle.util import discord_common
from tle.util import tasks
from tle.util.db.user_db_conn import DummyUserDbConn
from tle.cogs._starboard_helpers import _parse_jump_url

logger = logging.getLogger(__name__)

_KNOWN_FEATURES = ['starboard_leaderboard', 'akari', 'guessgame', 'queens',
                   'tango', 'migration_ops', 'bet_archived', 'grok_tools']

RESTART = 42

# --- Off-site backup staleness watchdog -------------------------------------
# The external tle-backup-service stamps kvs[_BACKUP_TS_KEY] (unix epoch) after
# each successful backup. This watchdog pings admins in the logging channel when
# that stamp goes stale, but ONLY once at least one backup has ever been
# recorded -- a never-backed-up bot stays silent. The ping repeats at most every
# _BACKUP_ALERT_INTERVAL while still stale, and resets the moment a fresh backup
# lands so the next outage alerts immediately.
_BACKUP_TS_KEY = 'last_backup_at'             # must match tle-backup-service KVS_KEY
_BACKUP_ALERT_PING_KEY = 'backup_alert_last_ping_at'
_BACKUP_ALERT_DISABLED_KEY = 'backup_alert_disabled'
_BACKUP_STALE_THRESHOLD = 6 * 60 * 60         # alert if no backup within 6h
_BACKUP_ALERT_INTERVAL = 6 * 60 * 60          # re-ping at most this often while stale
_BACKUP_WATCHDOG_POLL = 30 * 60               # how often the watchdog checks


# Adapted from numpy sources.
# https://github.com/numpy/numpy/blob/master/setup.py#L64-85
def git_history():
    def _minimal_ext_cmd(cmd):
        # construct minimal environment
        env = {}
        for k in ['SYSTEMROOT', 'PATH']:
            v = os.environ.get(k)
            if v is not None:
                env[k] = v
        # LANGUAGE is used on win32
        env['LANGUAGE'] = 'C'
        env['LANG'] = 'C'
        env['LC_ALL'] = 'C'
        out = subprocess.Popen(cmd, stdout = subprocess.PIPE, env=env).communicate()[0]
        return out.strip().decode('utf-8', errors='replace')
    try:
        if 'TLE_RELEASE_FILE' in os.environ:
            from tle.util import git_state
            release = git_state.release_metadata()
            if not release:
                return 'Fetching git info failed'
            branch, history = release['branch'], release['history']
        else:
            branch = _minimal_ext_cmd(['git', 'rev-parse', '--abbrev-ref', 'HEAD'])
            history = _minimal_ext_cmd(['git', 'log', '--encoding=UTF-8', '--oneline', '-5'])
        return (
            'Branch:\n' +
            textwrap.indent(branch, '  ') +
            '\nCommits:\n' +
            textwrap.indent(history, '  ')
        )
    except OSError:
        return "Fetching git info failed"


class Meta(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.start_time = time.time()
        self._stopping = False

    @commands.group(brief='Bot control', invoke_without_command=True)
    async def meta(self, ctx):
        """Command the bot or get information about the bot."""
        await ctx.send_help(ctx.command)

    @meta.command(brief='Restarts TLE')
    @commands.has_any_role(constants.TLE_ADMIN, constants.TLE_MODERATOR)
    async def restart(self, ctx):
        """Restarts the bot."""
        await self._stop_bot(ctx, restart=True)

    @meta.command(brief='Kill TLE')
    @commands.has_role(constants.TLE_ADMIN)
    async def kill(self, ctx):
        """Stop the bot."""
        await self._stop_bot(ctx, restart=False)

    async def _stop_bot(self, ctx, *, restart):
        # Gateway commands can arrive while the cache is still initializing.
        if getattr(self.bot, 'starting', False) or self._stopping:
            await ctx.send('A startup or shutdown is already in progress. Please wait.')
            return
        self._stopping = True
        try:
            if not restart:
                await ctx.send('Dying...')
                os._exit(0)
                return
            now = datetime.datetime.now().strftime('%H:%M:%S')
            control = os.getenv('TLE_CONTROL_DIR')
            if control is not None:
                from tle.util.restart_handoff import stage_restart

                msg = await ctx.send(f'`{now}`: Preparing update while TLE stays online...')
                if not await stage_restart(control, ctx.channel, msg):
                    return
            else:
                msg = await ctx.send(f'`{now}`: Restarting now...')
            cf_common.user_db.kvs_set('restart_message', f'{ctx.channel.id}:{msg.id}')
            os._exit(RESTART)
        finally:
            self._stopping = False

    @meta.command(brief='Is TLE up?')
    async def ping(self, ctx):
        """Replies to a ping."""
        start = time.perf_counter()
        message = await ctx.send(':ping_pong: Pong!')
        end = time.perf_counter()
        duration = (end - start) * 1000
        await message.edit(content=f'REST API latency: {int(duration)}ms\n'
                                   f'Gateway API latency: {int(self.bot.latency * 1000)}ms')

    @meta.command(brief='Get git information')
    async def git(self, ctx):
        """Replies with git information."""
        await ctx.send('```yaml\n' + git_history() + '```')

    @meta.command(brief='Prints bot uptime')
    async def uptime(self, ctx):
        """Replies with how long TLE has been up."""
        await ctx.send('TLE has been running for ' +
                       pretty_time_format(time.time() - self.start_time))

    @commands.group(brief='Off-site backup status', invoke_without_command=True)
    async def backup(self, ctx):
        """Off-site user.db backup service."""
        await self._show_backup_status(ctx)

    @backup.command(name='status', brief='Show the last successful backup time')
    async def backup_status(self, ctx):
        """Report when the off-site backup service last copied user.db."""
        await self._show_backup_status(ctx)

    @backup.group(name='alert', brief='Admin alerts when backups go stale',
                  invoke_without_command=True)
    async def backup_alert(self, ctx):
        """Show or change backup-staleness admin alerts (changes need Admin)."""
        await self._show_backup_alert_status(ctx)

    @backup_alert.command(name='on', brief='Enable backup-staleness alerts')
    @commands.has_role(constants.TLE_ADMIN)
    async def backup_alert_on(self, ctx):
        """Re-enable admin pings when no backup has run recently."""
        cf_common.user_db.kvs_delete(_BACKUP_ALERT_DISABLED_KEY)
        # Clear any stale ping timestamp so re-enabling gives a clean slate: if
        # we're already stale, the next poll alerts immediately instead of being
        # throttled by a ping recorded before the alerts were turned off.
        cf_common.user_db.kvs_delete(_BACKUP_ALERT_PING_KEY)
        logger.info(f'CMD backup alert on: by user={ctx.author.id}')
        await ctx.send(embed=discord_common.embed_success(
            'Backup-staleness alerts **enabled**.'))

    @backup_alert.command(name='off', brief='Disable backup-staleness alerts')
    @commands.has_role(constants.TLE_ADMIN)
    async def backup_alert_off(self, ctx):
        """Stop admin pings about stale backups."""
        cf_common.user_db.kvs_set(_BACKUP_ALERT_DISABLED_KEY, '1')
        logger.info(f'CMD backup alert off: by user={ctx.author.id}')
        await ctx.send(embed=discord_common.embed_success(
            'Backup-staleness alerts **disabled**.'))

    @backup_alert.command(name='status', brief='Show the current alert setting')
    async def backup_alert_status(self, ctx):
        """Show whether backup-staleness alerts are enabled."""
        await self._show_backup_alert_status(ctx)

    async def _show_backup_alert_status(self, ctx):
        disabled = cf_common.user_db.kvs_get(_BACKUP_ALERT_DISABLED_KEY)
        state = 'disabled' if disabled else 'enabled'
        lines = [
            f'Backup-staleness alerts are **{state}**.',
            f'When enabled, admins are pinged in the logging channel if no '
            f'successful backup has run in '
            f'{pretty_time_format(_BACKUP_STALE_THRESHOLD)}, re-pinging every '
            f'{pretty_time_format(_BACKUP_ALERT_INTERVAL)} while still stale.',
        ]
        if not os.environ.get('LOGGING_COG_CHANNEL_ID'):
            lines.append('\n\N{WARNING SIGN} `LOGGING_COG_CHANNEL_ID` is not set, '
                         'so alerts cannot be delivered.')
        last_ping = cf_common.user_db.kvs_get(_BACKUP_ALERT_PING_KEY)
        if last_ping:
            try:
                ago = pretty_time_format(max(0, int(time.time() - float(last_ping))))
                lines.append(f'Last alert fired **{ago}** ago.')
            except (TypeError, ValueError):
                pass
        await ctx.send(embed=discord_common.embed_neutral('\n'.join(lines)))

    async def _show_backup_status(self, ctx):
        # 'last_backup_at' is written by the external tle-backup-service after each
        # successful backup; the key string must stay in sync with that service.
        val = cf_common.user_db.kvs_get(_BACKUP_TS_KEY)
        if not val:
            await ctx.send(embed=discord_common.embed_alert(
                'No successful backup has been recorded yet.'))
            return
        try:
            ts = float(val)
        except (TypeError, ValueError):
            await ctx.send(embed=discord_common.embed_alert(
                f'Stored backup timestamp is invalid: `{val}`'))
            return
        when = datetime.datetime.fromtimestamp(
            ts, datetime.timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        ago = pretty_time_format(max(0, int(time.time() - ts)))
        await ctx.send(embed=discord_common.embed_success(
            f'Last successful backup: **{when}** ({ago} ago).'))

    @commands.Cog.listener(name='on_ready')
    @discord_common.once
    async def _start_backup_watchdog(self):
        """Launch the backup-staleness watchdog once the DB is available."""
        for _ in range(30):
            if cf_common.user_db is not None:
                break
            await asyncio.sleep(1)
        if cf_common.user_db is None or isinstance(cf_common.user_db, DummyUserDbConn):
            # No DB (or DB disabled): nothing to watch, and probing it would just
            # raise DatabaseDisabledError on every poll. Don't start.
            logger.warning('backup watchdog: user_db unavailable, not starting.')
            return
        self._backup_watchdog_task.start()

    @tasks.task_spec(name='BackupStalenessWatchdog',
                     waiter=tasks.Waiter.fixed_delay(_BACKUP_WATCHDOG_POLL))
    async def _backup_watchdog_task(self, _):
        db = cf_common.user_db
        if db is None or db.kvs_get(_BACKUP_ALERT_DISABLED_KEY):
            return
        raw = db.kvs_get(_BACKUP_TS_KEY)
        if not raw:
            # No backup has ever been recorded -- stay silent until one runs.
            return
        try:
            last_backup = float(raw)
        except (TypeError, ValueError):
            return
        now = time.time()
        if now - last_backup <= _BACKUP_STALE_THRESHOLD:
            # Healthy again: clear ping state so the next outage alerts at once.
            db.kvs_delete(_BACKUP_ALERT_PING_KEY)
            return
        last_ping = db.kvs_get(_BACKUP_ALERT_PING_KEY)
        if last_ping:
            try:
                if now - float(last_ping) < _BACKUP_ALERT_INTERVAL:
                    return  # Already pinged recently; wait out the interval.
            except (TypeError, ValueError):
                pass
        if await self._send_backup_alert(last_backup, now):
            db.kvs_set(_BACKUP_ALERT_PING_KEY, str(now))

    async def _send_backup_alert(self, last_backup, now):
        """Ping admins in the logging channel. Returns True if a message was sent."""
        channel_id = os.environ.get('LOGGING_COG_CHANNEL_ID')
        if not channel_id:
            logger.warning('backup watchdog: LOGGING_COG_CHANNEL_ID not set; cannot alert.')
            return False
        try:
            channel = self.bot.get_channel(int(channel_id))
        except (TypeError, ValueError):
            logger.warning('backup watchdog: invalid LOGGING_COG_CHANNEL_ID=%r.', channel_id)
            return False
        if channel is None:
            logger.warning('backup watchdog: logging channel %s not found.', channel_id)
            return False
        when = datetime.datetime.fromtimestamp(
            last_backup, datetime.timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        ago = pretty_time_format(max(0, int(now - last_backup)))
        embed = discord_common.embed_alert(
            f'\N{WARNING SIGN} No successful **user.db** backup in over '
            f'{pretty_time_format(_BACKUP_STALE_THRESHOLD)}.\n'
            f'Last successful backup: **{when}** ({ago} ago).\n'
            f'The off-site backup service may be down - please investigate.')
        role = discord.utils.get(getattr(channel.guild, 'roles', []),
                                 name=constants.TLE_ADMIN)
        if role is None:
            logger.warning('backup watchdog: admin role %r not found; '
                           'alerting without a ping.', constants.TLE_ADMIN)
        try:
            await channel.send(
                content=role.mention if role else None,
                embed=embed,
                allowed_mentions=discord.AllowedMentions(roles=True))
        except discord.HTTPException as e:
            logger.warning('backup watchdog: failed to send alert: %s', e)
            return False
        logger.info('backup watchdog: alerted admins (last backup %s ago).', ago)
        return True

    @meta.command(brief='Print bot guilds')
    @commands.has_role(constants.TLE_ADMIN)
    async def guilds(self, ctx):
        "Replies with info on the bot's guilds"
        msg = [f'Guild ID: {guild.id} | Name: {guild.name} | Owner: {guild.owner.id} | Icon: {guild.icon}'
                for guild in self.bot.guilds]
        await ctx.send('```' + '\n'.join(msg) + '```')

    # Feature flags are moderator-manageable: they only switch a feature on or
    # off, and any command behind a flag that can do damage carries its own
    # Admin-only check (see ``migrate start``, ``starboard fix``).
    @meta.group(brief='Feature configuration', invoke_without_command=True)
    @commands.has_any_role(constants.TLE_ADMIN, constants.TLE_MODERATOR)
    async def config(self, ctx):
        """List every known feature flag and its current state for this guild."""
        configs = cf_common.user_db.get_all_guild_configs(ctx.guild.id)
        values = {c.key: c.value for c in configs}
        lines = []
        for feature in _KNOWN_FEATURES:
            if feature in values:
                lines.append(f'`{feature}` = `{values[feature]}`')
            else:
                lines.append(f'`{feature}` = _(not set)_')
        extras = [k for k in values if k not in _KNOWN_FEATURES]
        if extras:
            lines.append('')
            lines.append('_Other configured keys (set outside ;meta config):_')
            for k in extras:
                lines.append(f'`{k}` = `{values[k]}`')
        await ctx.send(embed=discord_common.embed_neutral('\n'.join(lines)))

    @config.command(brief='Enable a feature')
    @commands.has_any_role(constants.TLE_ADMIN, constants.TLE_MODERATOR)
    async def enable(self, ctx, feature: str):
        """Enable a feature for this guild."""
        if feature not in _KNOWN_FEATURES:
            await ctx.send(embed=discord_common.embed_alert(
                f'Unknown feature `{feature}`. Known features: {", ".join(_KNOWN_FEATURES)}'
            ))
            return
        cf_common.user_db.set_guild_config(ctx.guild.id, feature, '1')
        logger.info(f'CMD config enable: guild={ctx.guild.id} feature={feature} by user={ctx.author.id}')
        await ctx.send(embed=discord_common.embed_success(f'Feature `{feature}` enabled.'))

    @config.command(brief='Disable a feature')
    @commands.has_any_role(constants.TLE_ADMIN, constants.TLE_MODERATOR)
    async def disable(self, ctx, feature: str):
        """Disable a feature for this guild."""
        if feature not in _KNOWN_FEATURES:
            await ctx.send(embed=discord_common.embed_alert(
                f'Unknown feature `{feature}`. Known features: {", ".join(_KNOWN_FEATURES)}'
            ))
            return
        cf_common.user_db.delete_guild_config(ctx.guild.id, feature)
        logger.info(f'CMD config disable: guild={ctx.guild.id} feature={feature} by user={ctx.author.id}')
        await ctx.send(embed=discord_common.embed_success(f'Feature `{feature}` disabled.'))


    @meta.command(brief='Dump Discord message data')
    @commands.has_role(constants.TLE_ADMIN)
    async def log(self, ctx, message_ref: str):
        """Fetch a message by jump URL and dump all its metadata.

        Usage: ;meta log https://discord.com/channels/guild/channel/msg
        """
        parsed = _parse_jump_url(message_ref)
        if parsed is None:
            await ctx.send(embed=discord_common.embed_alert('Invalid message link.'))
            return
        guild_id, channel_id, message_id = parsed

        channel = self.bot.get_channel(channel_id)
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(channel_id)
            except discord.NotFound:
                await ctx.send(embed=discord_common.embed_alert('Channel not found.'))
                return
        try:
            msg = await channel.fetch_message(message_id)
        except discord.NotFound:
            await ctx.send(embed=discord_common.embed_alert('Message not found.'))
            return

        lines = []
        lines.append(f'id:          {msg.id}')
        lines.append(f'type:        {msg.type}')
        lines.append(f'author:      {msg.author} (id={msg.author.id})')
        lines.append(f'created_at:  {msg.created_at}')
        lines.append(f'content:     {msg.content[:300]!r}')
        lines.append(f'attachments: {len(msg.attachments)}')
        lines.append(f'embeds:      {len(msg.embeds)}')
        lines.append(f'reactions:   {len(msg.reactions)}')
        lines.append('')

        for i, att in enumerate(msg.attachments):
            lines.append(f'--- attachment[{i}] ---')
            lines.append(f'  filename:     {att.filename}')
            lines.append(f'  url:          {att.url}')
            lines.append(f'  content_type: {getattr(att, "content_type", None)}')
            lines.append(f'  size:         {att.size}')
            lines.append('')

        for i, e in enumerate(msg.embeds):
            lines.append(f'--- embed[{i}] ---')
            lines.append(f'  type:        {e.type}')
            lines.append(f'  url:         {e.url}')
            lines.append(f'  title:       {e.title}')
            lines.append(f'  description: {e.description!r}' if e.description else '  description: None')
            if e.thumbnail:
                lines.append(f'  thumbnail:')
                for k, v in (e.thumbnail.__dict__ or {}).items():
                    lines.append(f'    {k}: {v}')
            else:
                lines.append(f'  thumbnail:   None')
            if e.video:
                lines.append(f'  video:')
                for k, v in (e.video.__dict__ or {}).items():
                    lines.append(f'    {k}: {v}')
            else:
                lines.append(f'  video:       None')
            if e.image:
                lines.append(f'  image:')
                for k, v in (e.image.__dict__ or {}).items():
                    lines.append(f'    {k}: {v}')
            else:
                lines.append(f'  image:       None')
            if e.provider:
                lines.append(f'  provider:')
                for k, v in (e.provider.__dict__ or {}).items():
                    lines.append(f'    {k}: {v}')
            else:
                lines.append(f'  provider:    None')
            if e.author:
                lines.append(f'  author:')
                for k, v in (e.author.__dict__ or {}).items():
                    lines.append(f'    {k}: {v}')
            else:
                lines.append(f'  author:      None')
            if e.fields:
                for j, f in enumerate(e.fields):
                    lines.append(f'  field[{j}]:   {f.name} = {f.value!r}')
            lines.append('')

        for i, r in enumerate(msg.reactions):
            lines.append(f'reaction[{i}]: {r.emoji} count={r.count}')

        dump = '\n'.join(lines)

        # Send as file if too long for a codeblock, otherwise codeblock
        if len(dump) > 1900:
            await ctx.send(
                file=discord.File(io.StringIO(dump), filename=f'msg_{message_id}.txt')
            )
        else:
            await ctx.send(f'```\n{dump}\n```')


async def setup(bot):
    await bot.add_cog(Meta(bot))
