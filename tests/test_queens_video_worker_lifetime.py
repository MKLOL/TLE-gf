"""A cancelled video request must retain its real worker's memory slot/files."""

import asyncio
import os
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tle.cogs import _mgimpl_queenstime as commands
from tle.cogs._minigame_queens import QUEENS_GAME
from tle.cogs.minigames import Minigames, MinigameCogError
from tle.util import queens_video_analyze as analysis
from tle.util.queens_video_decode import VideoDecodeTimeout, _remaining


def _context(read=None):
    attachment = SimpleNamespace(
        filename='solve.mp4', size=5, content_type='video/mp4',
        read=read or AsyncMock(return_value=b'video'))
    return SimpleNamespace(
        message=SimpleNamespace(attachments=[attachment], reference=None),
        send=AsyncMock())


async def _until(condition):
    async def poll():
        while not condition():
            await asyncio.sleep(.001)
    await asyncio.wait_for(poll(), 2)


@pytest.mark.parametrize('exit_mode', ('cancel', 'timeout'))
@pytest.mark.parametrize('worker_fails', (False, True))
def test_departed_caller_keeps_gate_and_scratch_until_worker_exits(
        monkeypatch, tmp_path, exit_mode, worker_fails):
    monkeypatch.setattr(commands.tempfile, 'tempdir', str(tmp_path))
    monkeypatch.setattr(commands.discord_common, 'embed_neutral',
                        lambda text: SimpleNamespace(description=text))
    if exit_mode == 'timeout':
        monkeypatch.setattr(commands, '_QUEENS_VIDEO_TIMEOUT_SECONDS', .01)
        monkeypatch.setattr(commands, '_QUEENS_VIDEO_CLEANUP_GRACE_SECONDS', .01)
    started, release = threading.Event(), threading.Event()
    calls, deadlines = [], []

    def analyze(path, *, deadline, max_frames):
        calls.append(path)
        deadlines.append(deadline)
        if len(calls) == 1:
            started.set()
            assert release.wait(2)
            if worker_fails:
                raise VideoDecodeTimeout('cancelled worker observed its deadline')
        return {'time_s': 1.0}

    monkeypatch.setattr(analysis, 'analyze', analyze)

    async def scenario():
        cog = Minigames(bot=None)
        first = asyncio.create_task(cog._cmd_queens_time(_context(), QUEENS_GAME))
        second = None
        try:
            await _until(started.is_set)
            actual_worker = cog._queens_video_worker
            if exit_mode == 'cancel':
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first
            else:
                with pytest.raises(MinigameCogError, match='Gave up'):
                    await first

            assert not actual_worker.done()
            assert not actual_worker.cancelled()
            assert os.path.isfile(calls[0])
            assert cog._queens_video_gate().locked()
            with pytest.raises(VideoDecodeTimeout):
                _remaining(deadlines[0])

            second_ctx = _context()
            second = asyncio.create_task(
                cog._cmd_queens_time(second_ctx, QUEENS_GAME))
            await asyncio.sleep(.01)
            assert len(calls) == 1
            assert not second.done()
            assert 'queued' in second_ctx.send.await_args.kwargs['embed'].description
            assert os.path.isfile(calls[0])

            release.set()
            await asyncio.wait_for(second, 2)
            assert actual_worker.done()
            assert len(calls) == 2
            assert all(not os.path.exists(path) for path in calls)
            assert not list(tmp_path.glob('queens-time-*'))
            assert not cog._queens_video_gate().locked()
        finally:
            release.set()
            for task in (first, second):
                if task is not None and not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass

    asyncio.run(scenario())


def test_cancel_during_download_cleans_up_and_releases_gate(monkeypatch, tmp_path):
    monkeypatch.setattr(commands.tempfile, 'tempdir', str(tmp_path))
    downloading = asyncio.Event()

    async def download():
        downloading.set()
        await asyncio.Event().wait()

    async def scenario():
        cog = Minigames(bot=None)
        task = asyncio.create_task(cog._cmd_queens_time(
            _context(AsyncMock(side_effect=download)), QUEENS_GAME))
        await downloading.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not cog._queens_video_gate().locked()
        assert not list(tmp_path.glob('queens-time-*'))

    asyncio.run(scenario())
