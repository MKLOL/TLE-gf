"""Opt-in server standings for self-reported LLM token totals."""

from __future__ import annotations

import datetime as dt
import time
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from tle import constants
from tle.cogs._llmtokens_standings import (
    compact_tokens, member_summary, rank_members, standings_file,
)
from tle.cogs._minigame_helpers import _SlashCtx, CaseInsensitiveMember
from tle.util import codeforces_common as cf_common
from tle.util import discord_common
from tle.util.agent_usage import AGENTS, AGENT_NAMES, ReportError, parse_total
from tle.util.db.user_db_conn import DummyUserDbConn


_SOURCES = {
    'codex': '**Codex** · `/usage` → **Lifetime tokens**',
    'claude': '**Claude Code** · `/stats` → **All time** → **Total tokens**',
    'gemini': '**Gemini** · Lifetime tokens across sessions',
    'other': '**Other** · All remaining agents combined',
}
_HELP = (
    '`;llmtokens 12.3B` → pick one total to update\n'
    + '\n'.join(_SOURCES.values())
    + '\n`;llmtokens ratings` → leaderboard'
)
_AGENT_USAGE = '[' + '|'.join(AGENTS) + ']'
_FILTER_USAGE = '[+' + '|+'.join(AGENTS) + '] [page]'
_BOARD_USAGE = f';llmtokens ratings {_FILTER_USAGE}'
_AGENT_CHOICES = [app_commands.Choice(name=AGENT_NAMES[a], value=a) for a in AGENTS]


def _check_access(guild, *, require_enabled=True):
    db = cf_common.user_db
    if guild is None:
        raise ReportError('Use this command in a server.')
    if db is None or isinstance(db, DummyUserDbConn):
        raise ReportError('The database is unavailable.')
    if require_enabled and db.get_guild_config(guild.id, 'llmtokens') != '1':
        raise ReportError('A moderator can enable this board with '
                          '`;meta config enable llmtokens`.')


def _ranked(guild, agent=None):
    rows = cf_common.user_db.get_agent_standings(guild.id, agent=agent)
    return rank_members(guild, rows)


def _amount(tokens):
    """Expand compact inputs for a unit check. Never claim a rounded equality."""
    if tokens == 1:
        return '**1 token**'
    short = compact_tokens(tokens)
    if tokens >= 1000 and parse_total(short) == tokens:
        return f'**{short}** ({tokens:,} tokens)'
    return f'**{tokens:,} tokens**'


class _ReportView(discord.ui.View):
    """A member picks one counter, confirming the amount in the same click."""

    def __init__(self, pending, ctx, tokens, agent):
        super().__init__(timeout=120)
        self.pending = pending
        self.key = (ctx.guild.id, ctx.author.id)
        self.tokens = tokens
        self.message = None
        self.expires = time.monotonic() + self.timeout
        self.closed = False
        previous = cf_common.user_db.get_agent_usage(*self.key)
        prompt = (f'Update {AGENT_NAMES[agent]} on this server’s leaderboard?' if agent
                  else 'Which total should this update on the server leaderboard?')
        lines = [f'{_amount(tokens)} · {prompt}']
        if tokens < 1000:
            lines.append('Check for a missing K, M, B or T before saving.')
        for name in (agent,) if agent else AGENTS:
            old = previous.get(name)
            lower = old is not None and tokens < old
            hint = f' · was {old:,}' if old is not None else ''
            lines.append(_SOURCES[name] + hint)
            label = f'Lower {AGENT_NAMES[name]} total' if lower else f'Save {AGENT_NAMES[name]}'
            style = discord.ButtonStyle.danger if lower else discord.ButtonStyle.primary
            self.add_item(_ReportButton(self, name, label, style))
        self.add_item(_ReportButton(self, None, 'Cancel', discord.ButtonStyle.secondary))
        self.content = '\n'.join(lines)

    def close(self):
        if self.pending.get(self.key) is self:
            del self.pending[self.key]
        self.closed = True
        self.stop()

    async def decide(self, interaction, agent):
        if (interaction.guild_id, interaction.user.id) != self.key:
            await interaction.response.send_message(
                'Only the person who entered this total can save it.', ephemeral=True)
            return
        if self.closed:
            await interaction.response.send_message('This prompt is closed.', ephemeral=True)
            return
        active = self.pending.get(self.key) is self and time.monotonic() < self.expires
        self.close()
        if not active:
            reply = 'This preview expired. No changes saved.'
        elif agent is None:
            reply = 'Cancelled. No changes saved.'
        else:
            try:
                # The feature can be disabled or a report forgotten while the
                # buttons are visible. Recheck before any write.
                _check_access(interaction.guild)
                cf_common.user_db.save_agent_usage(
                    *self.key, {agent: self.tokens}, dt.datetime.now(dt.timezone.utc).date())
                total = sum(cf_common.user_db.get_agent_usage(*self.key).values())
                reply = (f'Saved {_amount(self.tokens)} for {AGENT_NAMES[agent]}.\n'
                         f'**Your total** · {total:,} · `;llmtokens ratings`')
            except ReportError as exc:
                reply = str(exc)
        await interaction.response.edit_message(content=reply, view=None)

    async def on_timeout(self):
        if self.closed:
            return
        self.close()
        if self.message is not None:
            try:
                await self.message.edit(content='Preview expired. No changes saved.', view=None)
            except discord.HTTPException:
                pass


class _ReportButton(discord.ui.Button):
    def __init__(self, report, agent, label, style):
        super().__init__(label=label, style=style)
        self.report = report
        self.agent = agent

    async def callback(self, interaction):
        await self.report.decide(interaction, self.agent)


class LLMTokens(commands.Cog):
    """Lifetime LLM token totals, shared on the honor system."""

    def __init__(self):
        # Only the newest preview for a member in this server may write.
        self._pending = {}

    def cog_unload(self):
        for view in list(self._pending.values()):
            view.close()

    async def _run(self, ctx, action, *args):
        try:
            _check_access(ctx.guild, require_enabled=action != self._forget)
            await action(ctx, *args)
        except ReportError as exc:
            await ctx.send(embed=discord_common.embed_alert(str(exc)))

    async def _report(self, ctx, total, agent=None):
        if not total:
            if agent:
                await ctx.send(f'{_SOURCES[agent]}\nTry `;llmtokens {agent} 12.3B` with your number.')
            else:
                await ctx.send(_HELP)
            return
        if ctx.author.bot:
            raise ReportError('Only members can submit usage.')
        try:
            tokens = parse_total(total)
        except ReportError as exc:
            sources = _SOURCES[agent] if agent else '\n'.join(_SOURCES.values())
            raise ReportError(f'{exc}\n{sources}') from None

        view = _ReportView(self._pending, ctx, tokens, agent)
        self._pending[view.key] = view
        try:
            view.message = await ctx.send(view.content, view=view)
        except BaseException:
            view.close()
            raise

    async def _board(self, ctx, agent, page):
        if agent is not None and agent not in AGENTS:
            raise ReportError(f'Use `{_BOARD_USAGE}`.')
        ranked = _ranked(ctx.guild, agent)
        await ctx.send(file=standings_file(ctx.guild, ranked, agent, page))

    async def _rating(self, ctx, member):
        await ctx.send(embed=member_summary(_ranked(ctx.guild), member or ctx.author))

    async def _forget(self, ctx, agent=None, member=None):
        target = member or ctx.author
        if agent is not None:
            agent = agent.lower()
            if agent not in AGENTS:
                raise ReportError('Choose codex, claude, gemini or other. Omit the name to clear all.')
        self._pending.pop((ctx.guild.id, target.id), None)
        deleted = cf_common.user_db.delete_agent_usage(ctx.guild.id, target.id, agent)
        if deleted:
            name = AGENT_NAMES.get(agent, 'LLM')
            owner = 'the member’s' if member else 'your'
            await ctx.send(f'Removed {owner} {name} usage from this server.')
        else:
            await ctx.send('No saved usage to remove in this server.')

    @commands.group(name='llmtokens', invoke_without_command=True, usage='[total]',
                    brief='Share your lifetime LLM token count', extras={'compact_help': _HELP})
    async def llmtokens(self, ctx, *, total: str = None):
        await self._run(ctx, self._report, total)

    @llmtokens.command(name='codex', brief='Report Lifetime tokens from /usage', usage='12.3B')
    async def codex(self, ctx, *, total: str = None):
        await self._run(ctx, self._report, total, 'codex')

    @llmtokens.command(name='claude', brief='Report the All time total from /stats', usage='650M')
    async def claude(self, ctx, *, total: str = None):
        await self._run(ctx, self._report, total, 'claude')

    @llmtokens.command(name='gemini', brief='Report Gemini lifetime tokens', usage='1.5B')
    async def gemini(self, ctx, *, total: str = None):
        await self._run(ctx, self._report, total, 'gemini')

    @llmtokens.command(name='other', brief='Report all other agents combined', usage='300M')
    async def other(self, ctx, *, total: str = None):
        await self._run(ctx, self._report, total, 'other')

    @llmtokens.command(name='ratings', aliases=['leaderboard', 'ranklist', 'lb'],
                       brief='Show lifetime token totals', usage=_FILTER_USAGE)
    async def ratings(self, ctx, *args):
        agent = page = None
        for raw in args:
            arg = raw.lower()
            if arg.startswith('+') and arg[1:] in AGENTS and agent is None:
                agent = arg[1:]
            elif arg.isdecimal() and len(arg) <= 6 and page is None:
                page = int(arg)
            else:
                raise commands.BadArgument(f'Use `{_BOARD_USAGE}`.')
        await self._run(ctx, self._board, agent, 1 if page is None else page)

    @llmtokens.command(name='rating', aliases=['stats'], brief='Show lifetime tokens and rank')
    async def rating(self, ctx, member: CaseInsensitiveMember = None):
        await self._run(ctx, self._rating, member)

    @llmtokens.command(name='forget', brief='Delete your saved usage for this server',
                       usage=_AGENT_USAGE, ignore_extra=False)
    async def forget(self, ctx, agent: str = None):
        await self._run(ctx, self._forget, agent)

    @llmtokens.command(name='remove', brief='(Mod) Remove a member’s reported usage',
                       usage=f'@member {_AGENT_USAGE}', ignore_extra=False)
    @commands.has_any_role(constants.TLE_ADMIN, constants.TLE_MODERATOR)
    async def remove(self, ctx, member: CaseInsensitiveMember, agent: str = None):
        await self._run(ctx, self._forget, agent, member)

    async def _slash(self, interaction, action, *args, private=False):
        await interaction.response.defer(ephemeral=private)
        await self._run(_SlashCtx(interaction), action, *args)

    llmtokens_slash = app_commands.Group(
        name='llmtokens', description='Lifetime LLM token totals', guild_only=True)

    @llmtokens_slash.command(name='report', description='Update your lifetime tokens on the leaderboard')
    @app_commands.describe(
        total='Lifetime tokens, e.g. 12.3B. Next, choose Codex, Claude Code, Gemini or Other.')
    async def slash_report(self, interaction: discord.Interaction, total: str):
        await self._slash(interaction, self._report, total, private=True)

    @llmtokens_slash.command(name='ratings', description='Show the lifetime token leaderboard')
    @app_commands.describe(agent='Show only this category (default all)', page='Page number, starting at 1')
    @app_commands.choices(agent=_AGENT_CHOICES)
    async def slash_ratings(self, interaction: discord.Interaction,
                            agent: Optional[str] = None, page: int = 1):
        await self._slash(interaction, self._board, agent, page)

    @llmtokens_slash.command(name='rating', description='Show a member’s lifetime totals and rank')
    @app_commands.describe(member='Server member (defaults to you)')
    async def slash_rating(self, interaction: discord.Interaction,
                           member: Optional[discord.Member] = None):
        await self._slash(interaction, self._rating, member)

    @llmtokens_slash.command(name='forget', description='Delete your saved totals for this server')
    @app_commands.describe(agent='Clear only this category. Leave blank to clear all.')
    @app_commands.choices(agent=_AGENT_CHOICES)
    async def slash_forget(self, interaction: discord.Interaction,
                           agent: Optional[str] = None):
        await self._slash(interaction, self._forget, agent, private=True)


async def setup(bot):
    await bot.add_cog(LLMTokens())
