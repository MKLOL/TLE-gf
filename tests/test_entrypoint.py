"""Exercise real imports in a fresh process, outside conftest's module stubs."""
import os
from importlib import metadata
from pathlib import Path
import subprocess
import sys

import pytest


def test_bot_entrypoint_help_without_credentials(tmp_path):
    for package in ('discord.py', 'Pillow', 'aiocache', 'numpy', 'seaborn', 'lxml'):
        try:
            metadata.version(package)
        except metadata.PackageNotFoundError:
            pytest.skip(f'Real bot startup needs {package}')
    result = subprocess.run(
        [sys.executable, '-m', 'tle', '--help'],
        cwd=Path(__file__).resolve().parents[1],
        env=dict(os.environ, BOT_TOKEN='', MPLCONFIGDIR=str(tmp_path)),
        capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert '--nodb' in result.stdout
