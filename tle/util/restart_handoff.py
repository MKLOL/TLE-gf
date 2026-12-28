"""Ask the host to stage an update before the running bot exits with code 42."""
import asyncio
import json
import logging
import os
from pathlib import Path
import re
import secrets
import stat
import tempfile

from tle.util.restart_notice import report_preparation_failure, report_restarting

logger = logging.getLogger(__name__)
_TIMEOUT = 12 * 60
_POLL_INTERVAL = 0.5
_REVISION = re.compile('[0-9a-f]{40}')


def _request(directory):
    # The host creates a private, fresh directory for each bot instance.
    mode = directory.lstat().st_mode
    if not directory.is_absolute() or not stat.S_ISDIR(mode) or mode & 0o077:
        raise PermissionError('Restart control directory must be private')
    request_id = secrets.token_hex(16)
    with tempfile.NamedTemporaryFile(dir=directory, mode='w', delete=False) as temp:
        json.dump({'id': request_id}, temp)
    os.replace(temp.name, directory / 'request.json')
    return request_id


async def _response(path, request_id):
    while True:
        try:
            with path.open('rb') as f:
                payload = json.loads(f.read(4096))
        except (FileNotFoundError, ValueError):
            payload = None
        # The previous reply can still exist during a retry. Only the exact
        # current request may authorize the KVS write and exit.
        if isinstance(payload, dict) and payload.get('id') == request_id:
            revision = payload.get('revision')
            if not isinstance(revision, str) or not _REVISION.fullmatch(revision):
                revision = ''
            if payload.get('status') == 'ready' and revision:
                logger.info('Host staged restart revision %s', revision)
                return None, revision
            stage = payload.get('stage')
            if payload.get('status') == 'failed' and isinstance(stage, str):
                return stage, revision
            return 'control', ''
        await asyncio.sleep(_POLL_INTERVAL)


async def stage_restart(directory, channel, message):
    """Return true only when the host is ready for this instance to stop."""
    try:
        path = Path(directory)
        request_id = _request(path)
        stage, revision = await asyncio.wait_for(
            _response(path / 'response.json', request_id), timeout=_TIMEOUT)
    except asyncio.TimeoutError:
        stage, revision = 'timeout', ''
    except (OSError, ValueError):
        logger.exception('Could not communicate with the restart supervisor')
        stage, revision = 'control', ''
    if stage is None:
        await report_restarting(message)
        return True
    await report_preparation_failure(channel, message, stage, revision)
    return False
