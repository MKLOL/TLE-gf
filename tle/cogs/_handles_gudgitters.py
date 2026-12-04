import datetime
from bisect import bisect_left, bisect_right
from collections import Counter
from functools import lru_cache

import discord
from discord.ext import commands

from tle.util import codeforces_common as cf_common
from tle.util import discord_common
from tle.util import paginator
from tle.util import ranking
from tle.cogs import codeforces as cfc

from tle.cogs._handles_helpers import (
    HandleCogError,
    _GudgitterRow,
    _DIVISION_RATING_HIGH,
    _DIVISION_RATING_LOW,
    _LEADERBOARD_PER_PAGE,
    _PAGINATE_WAIT_TIME,
    _parse_gudgitter_args,
    parse_date,
)


def _get_gudgitters_image(rankings):
    # Resolve through the public ``handles`` module so tests that monkeypatch
    # ``tle.cogs.handles.get_gudgitters_image`` continue to take effect.
    from tle.cogs import handles as _handles_module
    return _handles_module.get_gudgitters_image(rankings)


def _monthly_gudgitter_scores(entries, start_time, end_time):
    scores = Counter()
    bonus_start = end_time - cfc._ONE_WEEK_DURATION
    bonus_active = start_time >= cfc._GITGUD_MORE_POINTS_START_TIME
    for entry in entries:
        if len(entry) < 3:
            raise HandleCogError(f'Tuple size {len(entry)} for entry {entry[0]}')
        user_id, delta, issue_time = entry[:3]
        score = cfc._calculateGitgudScoreForDelta(int(delta))
        if bonus_active and int(issue_time) >= bonus_start:
            score *= 2
        scores[user_id] += score
    return scores.most_common()


def _gudgitter_profile(ctx, user_id, *, showall=False):
    if not showall and ctx.guild.get_member(int(user_id)) is None:
        return None
    handle = cf_common.user_db.get_handle(user_id, ctx.guild.id)
    user = cf_common.user_db.fetch_cf_user(handle)
    if user is None:
        return None
    return handle, user.rating


class GudgittersMixin:
    """Mixin holding the gitgud leaderboard commands and their row/page
    building helpers."""

    @commands.command(brief="Show gudgitters", aliases=["gitgudders", "gitbadders", "ggtext"], usage="[div1|div2|div3] [+all]")
    async def gudgitters(self, ctx, *args):
        """Show the list of users of gitgud with their scores."""
        res = cf_common.user_db.get_gudgitters()
        res.sort(key=lambda r: r[1], reverse=True)

        division, showall = _parse_gudgitter_args(args)
        rows = self._build_gudgitter_rows(ctx, res, division=division, showall=showall)

        if not rows:
            raise HandleCogError('No one has completed a gitgud challenge, send ;gitgud to request and ;gotgud to mark it as complete')
        pages = self._make_gudgitter_pages(ctx, rows, 'GG Leaderboard')
        paginator.paginate(self.bot, ctx.channel, pages, wait_time=_PAGINATE_WAIT_TIME,
                           set_pagenum_footers=True, author_id=ctx.author.id)

    def filter_rating_changes(self, rating_changes):
        rating_changes = [change for change in rating_changes
                    if self.dlo <= change.ratingUpdateTimeSeconds < self.dhi]
        return rating_changes

    def _get_gudgitter_personal_rank_line(self, ctx, ranked):
        """`ranked` is the output of `ranking.rank_items` — `(rank, row)` pairs
        in display order, so tied scores share a rank."""
        user_id_str = str(ctx.author.id)
        for rank, row in ranked:
            if row.user_id == user_id_str:
                return f'\nYour rank: **#{rank}** with **{row.score}** points'
        return '\nYou are not on this leaderboard yet.'

    def _make_gudgitter_pages(self, ctx, rows, title):
        # Standard competition ranking so users tied on score share a rank
        # instead of being split by the secondary sort.
        ranked = ranking.rank_items(rows, lambda r: r.score)
        personal = self._get_gudgitter_personal_rank_line(ctx, ranked)
        chunks = paginator.chunkify(ranked, _LEADERBOARD_PER_PAGE)
        pages = []
        for chunk in chunks:
            lines = []
            for rank, row in chunk:
                member = ctx.guild.get_member(int(row.user_id))
                name = member.mention if member is not None else f'`{row.handle}`'
                rating_str = row.rating if row.rating is not None else 'N/A'
                lines.append(
                    f'**#{rank}** {name} — **{row.score}** pts | `{row.handle}` ({rating_str})'
                )
            lines.append(personal)
            embed = discord.Embed(
                title=title,
                description='\n'.join(lines),
                color=discord_common.random_cf_color(),
            )
            pages.append((None, embed))
        return pages

    def _make_gudgitter_image_rankings(self, ctx, rows, *, limit=20):
        # Standard competition ranking keyed on score so tied users share a
        # rank. The image renderer displays `pos + 1`, so pass `rank - 1`.
        ranked = ranking.rank_items(rows[:limit], lambda r: r.score)
        rankings = []
        for rank, row in ranked:
            member = ctx.guild.get_member(int(row.user_id))
            display_name = member.display_name if member is not None else ''
            rankings.append((rank - 1, display_name, row.handle, row.rating, row.score))
        return rankings

    def _build_gudgitter_rows(self, ctx, entries, *, division=None, showall=False, start_time=None):
        rows = []
        cache = cf_common.cache2.rating_changes_cache if start_time is not None else None
        for user_id, score in entries:
            if score <= 0:
                continue
            profile = _gudgitter_profile(ctx, user_id, showall=showall)
            if profile is None:
                continue
            handle, rating = profile

            if start_time is not None:
                rating_changes = cache.get_rating_changes_for_handle(handle)
                rating_changes = [change for change in rating_changes if change.ratingUpdateTimeSeconds < start_time]
                rating_changes.sort(key=lambda change: change.ratingUpdateTimeSeconds)
                if len(rating_changes) < 1:
                    continue
                if rating_changes[-1] is None:
                    continue
                rating = rating_changes[-1].newRating

            if division is not None:
                if rating is None:
                    continue
                if rating < _DIVISION_RATING_LOW[division - 1] or rating > _DIVISION_RATING_HIGH[division - 1]:
                    continue

            rows.append(_GudgitterRow(str(user_id), handle, rating, score))
        return rows

    def _get_monthly_gudgitter_rows(self, ctx, args):
        month = datetime.datetime.now()
        for arg in args:
            if arg.startswith('d='):
                month = parse_date(arg[2:])

        start_time, end_time = cf_common.get_start_and_end_of_month(month)
        division, showall = _parse_gudgitter_args(args)
        entries = cf_common.user_db.get_gudgitters_timerange(start_time, end_time)
        rows = self._build_gudgitter_rows(
            ctx,
            _monthly_gudgitter_scores(entries, start_time, end_time),
            division=division,
            showall=showall,
            start_time=start_time,
        )

        if not rows:
            raise HandleCogError('No one has completed a gitgud challenge, send ;gitgud to request and ;gotgud to mark it as complete')
        return month, rows

    @commands.command(brief="Show all gudgitters of the month", aliases=["monthlygitgudders_all", "monthlygga", "monthlygitbadders_all", "mgga"], usage="[div1|div2|div3] [d=mmyyyy] [+all]")
    async def monthlygudgitters_all(self, ctx, *args):
        """Show the list of users of gitgud with their scores."""
        now, rows = self._get_monthly_gudgitter_rows(ctx, args)
        title = f'MGG Leaderboard ({now.strftime("%b %Y")})'
        pages = self._make_gudgitter_pages(ctx, rows, title)
        paginator.paginate(self.bot, ctx.channel, pages, wait_time=_PAGINATE_WAIT_TIME,
                           set_pagenum_footers=True, author_id=ctx.author.id)

    @commands.command(brief="Show gudgitters as an image", aliases=["gg"], usage="[div1|div2|div3] [+all]")
    async def ggimg(self, ctx, *args):
        """Show the top gitgudders as a color-coded image."""
        res = cf_common.user_db.get_gudgitters()
        res.sort(key=lambda r: r[1], reverse=True)

        division, showall = _parse_gudgitter_args(args)
        rows = self._build_gudgitter_rows(ctx, res, division=division, showall=showall)

        if not rows:
            raise HandleCogError('No one has completed a gitgud challenge, send ;gitgud to request and ;gotgud to mark it as complete')
        rankings = self._make_gudgitter_image_rankings(ctx, rows)
        await ctx.send(file=_get_gudgitters_image(rankings))

    @commands.command(
        brief="Show the monthly gitgud leaderboard or all-time win counts",
        aliases=["monthlygg", "monthlygitbadders", "mgg"],
        usage="[div1|div2|div3] [d=mmyyyy] [+all] | wins [@member]",
    )
    async def monthlygitgudders(self, ctx, *args):
        """Show the monthly leaderboard image. Use wins [@member] to see first-place finishes in completed months, including ties."""
        if args and args[0].lower() == 'wins':
            await self._show_monthly_gudgitter_wins(ctx, ' '.join(args[1:]))
            return

        _, rows = self._get_monthly_gudgitter_rows(ctx, args)
        rankings = self._make_gudgitter_image_rankings(ctx, rows)
        await ctx.send(file=_get_gudgitters_image(rankings))

    def _count_monthly_gudgitter_wins(self, ctx):
        current_month, _ = cf_common.get_start_and_end_of_month(datetime.datetime.now())
        history = cf_common.user_db.get_gudgitters_history(ctx.guild.id, current_month)
        wins = Counter()
        if not history:
            return wins

        @lru_cache(maxsize=None)
        def first_rating_time(user_id):
            profile = _gudgitter_profile(ctx, user_id)
            if profile is None:
                return float('inf')
            handle, _ = profile
            return min(
                (change.ratingUpdateTimeSeconds for change in
                 cf_common.cache2.rating_changes_cache.get_rating_changes_for_handle(handle)),
                default=float('inf'),
            )

        # Match the monthly leaderboard's inclusive bounds for completions
        # timestamped exactly at the start of a month.
        finish_times = [entry[3] for entry in history]
        first_month = datetime.datetime.fromtimestamp(finish_times[0] - 1)
        start, end = cf_common.get_start_and_end_of_month(first_month)
        while start < current_month:
            left = bisect_left(finish_times, start)
            right = bisect_right(finish_times, end)
            winning_score = 0
            for user_id, score in _monthly_gudgitter_scores(history[left:right], start, end):
                if score < winning_score:
                    break
                # Even the unfiltered monthly board requires a rating before the month starts.
                if first_rating_time(user_id) < start:
                    wins[int(user_id)] += 1
                    winning_score = score
            start, end = cf_common.get_start_and_end_of_month(datetime.datetime.fromtimestamp(end))
        return wins

    async def _show_monthly_gudgitter_wins(self, ctx, member_arg):
        member = await self.converter.convert(ctx, member_arg) if member_arg else None
        wins = self._count_monthly_gudgitter_wins(ctx)
        title = 'MGG All-Time Wins'
        color = discord_common.random_cf_color()
        summary = 'Completed months only. Everyone tied for first earns a win.'
        if member is not None:
            count = wins[member.id]
            unit = 'win' if count == 1 else 'wins'
            embed = discord.Embed(title=title, color=color,
                                  description=f'{member.mention} has **{count}** {unit}.\n\n{summary}')
            await ctx.send(embed=embed)
            return
        if not wins:
            await ctx.send(embed=discord.Embed(title=title, color=color,
                                               description='No completed monthly leaderboards have winners yet.'))
            return

        ordered = sorted(wins.items(), key=lambda entry: (-entry[1], entry[0]))
        ranked = ranking.rank_items(ordered, lambda entry: entry[1])
        pages = []
        for chunk in paginator.chunkify(ranked, _LEADERBOARD_PER_PAGE):
            lines = []
            for rank, (user_id, count) in chunk:
                unit = 'win' if count == 1 else 'wins'
                lines.append(f'**#{rank}** <@{user_id}> — **{count}** {unit}')
            lines.extend(('', summary))
            embed = discord.Embed(title=title, color=color, description='\n'.join(lines))
            pages.append((None, embed))
        paginator.paginate(self.bot, ctx.channel, pages, wait_time=_PAGINATE_WAIT_TIME,
                           set_pagenum_footers=True, author_id=ctx.author.id)
