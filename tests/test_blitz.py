"""The main test suite stubs Discord and TLE modules. Use real ones for Blitz."""
import subprocess
import sys
from importlib import metadata
from pathlib import Path

import pytest


def test_blitz_integration():
    for package in ('discord.py', 'Pillow', 'pytest-asyncio', 'aiocache', 'numpy'):
        try:
            metadata.version(package)
        except metadata.PackageNotFoundError:
            pytest.skip(f'Blitz integration needs {package}')
    result = subprocess.run(
        [sys.executable, '-m', 'pytest', '-q', 'blitz_tests'],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
