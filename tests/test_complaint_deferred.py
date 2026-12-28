"""Deferred complaint notifications.

An API resolve comes from a checkout that has only been pushed. Its
notification is queued and released once a restarted bot verifies, via git in
its own checkout, that the commit is running — and it is delivered exactly
once.
"""
import asyncio
import subprocess
import threading
from types import SimpleNamespace

import discord
import pytest

from tests.complaint_helpers import COMMIT, ComplaintDb, fake_bot
from tle.util import git_state
from tle.util.complaints import ComplaintService

SHA = COMMIT.rsplit('/', 1)[1]
HEAD = 'f' * 40  # the commit the fake process "runs"


@pytest.fixture
def env(monkeypatch):
    class Mentions(SimpleNamespace):
        @classmethod
        def none(cls):
            return cls(everyone=False, roles=False, users=False,
                       replied_user=False)
    monkeypatch.setattr(discord, 'AllowedMentions', Mentions, raising=False)
    monkeypatch.setattr(discord, 'MessageReference', SimpleNamespace)
    db = ComplaintDb()
    bot = fake_bot()
    cid = db.add_complaint(1, 20, 'broken', 'https://discord.com/channels/1/2/3')
    return db, bot, cid


def _service(db, bot, deployed, head=HEAD):
    return ComplaintService(
        bot, lambda: db, head=head,
        is_deployed=lambda sha, running: running == HEAD and sha in deployed)


def _resolve_via_api(service, cid):
    return asyncio.run(service.resolve(
        1, cid, 10, 'fixed', COMMIT, token_id=5, defer_notification=True))


class TestApiResolveIsQueued:
    def test_nothing_is_sent_and_status_says_queued(self, env):
        db, bot, cid = env
        row = _resolve_via_api(_service(db, bot, set()), cid)
        assert row.notification_status == 'queued'
        assert row.resolved_at is not None
        bot.channel.send.assert_not_awaited()
        bot.user.send.assert_not_awaited()

    def test_repeating_the_api_resolve_still_sends_nothing(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        _resolve_via_api(service, cid)
        _resolve_via_api(service, cid)
        bot.channel.send.assert_not_awaited()
        assert len(db.get_complaint_events(cid, 1)) == 1

    def test_a_discord_admin_repeating_it_cannot_leak_it_early(self, env):
        """The Discord path notifies immediately, but a queued row is a
        queued row whoever repeats the resolution."""
        db, bot, cid = env
        service = _service(db, bot, set())
        _resolve_via_api(service, cid)
        row = asyncio.run(service.resolve(1, cid, 10, 'fixed', COMMIT))
        assert row.notification_status == 'queued'
        bot.channel.send.assert_not_awaited()

    def test_a_fix_the_process_already_runs_is_not_made_to_wait(self, env):
        """Deploy first, resolve second: nothing to wait for."""
        db, bot, cid = env
        row = _resolve_via_api(_service(db, bot, {SHA}), cid)
        assert row.notification_status == 'sent'
        bot.channel.send.assert_awaited_once()

    def test_deploy_checks_work_without_python39_to_thread(self, env, monkeypatch):
        db, bot, cid = env
        monkeypatch.delattr(asyncio, 'to_thread', raising=False)
        caller = threading.get_ident()
        workers = []

        def deployed(sha, running):
            workers.append(threading.get_ident())
            return sha == SHA and running == HEAD

        service = ComplaintService(bot, lambda: db, head=HEAD,
                                   is_deployed=deployed)
        row = _resolve_via_api(service, cid)
        assert row.notification_status == 'sent'
        assert workers and all(worker != caller for worker in workers)

    def test_without_a_known_running_commit_everything_stays_queued(self, env, monkeypatch):
        db, bot, cid = env
        monkeypatch.setattr(git_state, 'current_head', lambda cwd=None: None)
        service = _service(db, bot, {SHA}, head=None)
        _resolve_via_api(service, cid)
        assert asyncio.run(service.release_deployed()) == 0
        assert db.get_complaint(cid).notification_status == 'queued'

    def test_the_running_commit_is_captured_at_construction(self, env, monkeypatch):
        """Not on first use: a git pull before the first API resolve must
        not be mistaken for the running code."""
        db, bot, cid = env
        heads = iter(['a' * 40, 'b' * 40])
        monkeypatch.setattr(git_state, 'current_head', lambda cwd=None: next(heads))
        service = ComplaintService(bot, lambda: db, is_deployed=lambda sha, h: True)
        assert service.running_head() == 'a' * 40
        assert service.running_head() == 'a' * 40  # never re-read

    def test_an_identical_repeat_rechecks_the_deploy(self, env):
        """A git hiccup at the first resolve must not park the row until a
        restart: repeating the same resolve asks again."""
        db, bot, cid = env
        deployed = set()
        service = ComplaintService(
            bot, lambda: db, head=HEAD,
            is_deployed=lambda sha, running: sha in deployed)
        _resolve_via_api(service, cid)
        assert db.get_complaint(cid).notification_status == 'queued'
        deployed.add(SHA)
        row = _resolve_via_api(service, cid)
        assert row.notification_status == 'sent'
        bot.channel.send.assert_awaited_once()

    def test_the_retry_worker_ignores_queued_rows(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        _resolve_via_api(service, cid)
        asyncio.run(service.retry_notifications())
        bot.channel.send.assert_not_awaited()
        assert db.get_complaint(cid).notification_status == 'queued'


class TestReleaseOnDeploy:
    def test_unready_candidate_never_releases_notifications(self, env):
        db, bot, cid = env
        bot.deployment_ready = False
        candidate = _service(db, bot, {SHA})
        _resolve_via_api(candidate, cid)
        assert asyncio.run(candidate.release_deployed()) == 0
        bot.deployment_ready = True
        fallback = _service(db, bot, set())
        assert asyncio.run(fallback.release_deployed()) == 0
        assert db.get_complaint(cid).notification_status == 'queued'
        bot.channel.send.assert_not_awaited()
        healthy = _service(db, bot, {SHA})
        assert asyncio.run(healthy.release_deployed()) == 1
        asyncio.run(healthy.retry_notifications())
        bot.channel.send.assert_awaited_once()

    def test_released_once_the_commit_is_running(self, env):
        """Resolve first (fix not running), restart with the fix, release."""
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        service = _service(db, bot, {SHA})

        assert asyncio.run(service.release_deployed()) == 1
        assert db.get_complaint(cid).notification_status == 'pending'
        asyncio.run(service.retry_notifications())
        assert db.get_complaint(cid).notification_status == 'sent'
        bot.channel.send.assert_awaited_once()

    def test_stays_queued_while_the_commit_is_not_running(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        _resolve_via_api(service, cid)
        assert asyncio.run(service.release_deployed()) == 0
        asyncio.run(service.retry_notifications())
        assert db.get_complaint(cid).notification_status == 'queued'
        bot.channel.send.assert_not_awaited()

    def test_delivered_exactly_once_across_repeated_releases(self, env):
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        service = _service(db, bot, {SHA})
        for _ in range(3):
            asyncio.run(service.release_deployed())
            asyncio.run(service.retry_notifications())
        bot.channel.send.assert_awaited_once()
        assert db.get_complaint(cid).notification_attempts == 1

    def test_a_fresh_process_picks_up_what_an_old_one_queued(self, env):
        """The bot that queued it is not the bot that sends it."""
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        restarted = _service(db, bot, {SHA})
        asyncio.run(restarted.release_deployed())
        asyncio.run(restarted.retry_notifications())
        bot.channel.send.assert_awaited_once()

    def test_an_unparseable_commit_url_never_releases(self, env):
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        service = _service(db, bot, {SHA})
        db.conn.execute('UPDATE complaint SET commit_url = ? WHERE id = ?',
                        ('https://github.com/MKLOL/TLE-gf/commits/master', cid))
        db.conn.commit()
        assert asyncio.run(service.release_deployed()) == 0

    def test_reopening_clears_the_queue(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        _resolve_via_api(service, cid)
        asyncio.run(service.reopen(1, cid, 10))
        assert db.get_complaint(cid).notification_status is None
        assert asyncio.run(service.release_deployed()) == 0

    def test_the_worker_releases_once_per_process(self, env, monkeypatch):
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        service = _service(db, bot, {SHA})
        calls = []
        original = service.release_deployed

        async def counting():
            calls.append(1)
            return await original()
        monkeypatch.setattr(service, 'release_deployed', counting)

        async def two_ticks():
            sleeps = []

            async def fake_sleep(seconds):
                sleeps.append(seconds)
                if len(sleeps) == 2:
                    raise asyncio.CancelledError
            monkeypatch.setattr(asyncio, 'sleep', fake_sleep)
            try:
                await service._run_notifications()
            except asyncio.CancelledError:
                pass
        asyncio.run(two_ticks())
        assert calls == [1]
        bot.channel.send.assert_awaited_once()


class TestWorkerResilience:
    def test_a_failing_release_does_not_starve_retries(self, env, monkeypatch):
        """A Discord-resolved row whose delivery failed must still be retried
        even if the deploy check keeps blowing up."""
        db, bot, cid = env
        service = _service(db, bot, set())
        bot.channel.send.side_effect = discord.HTTPException('down')
        bot.user.send.side_effect = discord.HTTPException('down')
        asyncio.run(service.resolve(1, cid, 10, 'fixed', COMMIT))
        assert db.get_complaint(cid).notification_status == 'failed'
        bot.channel.send.side_effect = None
        db.conn.execute('UPDATE complaint SET notification_attempt_at = 0 WHERE id = ?', (cid,))
        db.conn.commit()

        async def boom():
            raise RuntimeError('git exploded')
        monkeypatch.setattr(service, 'release_deployed', boom)

        async def one_tick():
            async def stop(seconds):
                raise asyncio.CancelledError
            monkeypatch.setattr(asyncio, 'sleep', stop)
            try:
                await service._run_notifications()
            except asyncio.CancelledError:
                pass
        asyncio.run(one_tick())
        assert db.get_complaint(cid).notification_status == 'sent'

    def test_a_row_reopened_before_delivery_is_not_sent(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        db.resolve_complaint(cid, 1, 10, 'fixed', COMMIT)  # pending
        db.reopen_complaint(cid, 1, 10)
        asyncio.run(service._notify(cid))
        bot.channel.send.assert_not_awaited()


class TestReleaseRace:
    def test_a_re_resolve_to_another_commit_during_the_check_is_not_released(self, env, monkeypatch):
        """Release verifies commit X; meanwhile the row is reopened and
        resolved with an undeployed Y. Y must stay queued."""
        db, bot, cid = env
        _resolve_via_api(_service(db, bot, set()), cid)
        other = 'https://github.com/MKLOL/TLE-gf/commit/' + 'b' * 40

        # Run the "git" check inline: an in-memory SQLite connection cannot
        # be touched from the executor's worker thread.
        def inline(loop, executor, func, *args):
            result = loop.create_future()
            result.set_result(func(*args))
            return result
        monkeypatch.setattr(asyncio.BaseEventLoop, 'run_in_executor', inline)

        def slow_check(sha, running):
            # The reopen + re-resolve lands while git is "thinking".
            db.reopen_complaint(cid, 1, 10)
            db.resolve_complaint(cid, 1, 10, 'fixed', other, 5, defer_notification=True)
            return sha == SHA
        service = ComplaintService(bot, lambda: db, head=HEAD, is_deployed=slow_check)
        assert asyncio.run(service.release_deployed()) == 0
        assert db.get_complaint(cid).notification_status == 'queued'
        asyncio.run(service.retry_notifications())
        bot.channel.send.assert_not_awaited()


class TestDiscordResolveIsImmediate:
    def test_manual_resolution_still_notifies_now(self, env):
        db, bot, cid = env
        service = _service(db, bot, set())
        row = asyncio.run(service.resolve(1, cid, 10, 'fixed', COMMIT))
        assert row.notification_status == 'sent'
        bot.channel.send.assert_awaited_once()


class TestGitState:
    def test_sha_is_read_from_a_commit_url(self):
        assert git_state.commit_sha(COMMIT) == 'a' * 40
        assert git_state.commit_sha(
            'https://github.com/MKLOL/TLE-gf/commit/abc1234?diff=split') == 'abc1234'

    def test_non_commit_urls_yield_nothing(self):
        assert git_state.commit_sha('https://github.com/MKLOL/TLE-gf/commits/master') is None
        assert git_state.commit_sha(None) is None
        assert git_state.commit_sha('') is None

    def _head(self):
        try:
            return subprocess.run(['git', 'rev-parse', 'HEAD'], capture_output=True,
                                  text=True, timeout=10, check=True).stdout.strip()
        except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pytest.skip('not running inside a git checkout')

    def test_current_head_matches_git(self):
        assert git_state.current_head() == self._head()

    def test_head_of_this_checkout_counts_as_deployed(self):
        head = self._head()
        assert git_state.commit_is_deployed(head, head)
        assert git_state.commit_is_deployed(head[:8], head)

    def test_unknown_and_empty_shas_are_not_deployed(self):
        head = self._head()
        assert not git_state.commit_is_deployed('0' * 40, head)
        assert not git_state.commit_is_deployed(None, head)
        assert not git_state.commit_is_deployed('', head)
        assert not git_state.commit_is_deployed(head, None)

    def test_outside_a_repository_nothing_is_known(self, tmp_path):
        assert git_state.current_head(cwd=tmp_path) is None
        assert not git_state.commit_is_deployed('0' * 40, 'HEAD', cwd=tmp_path)
