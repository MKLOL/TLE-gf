import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import discord
import pytest

from tle.cog_loader import load_cogs


@pytest.fixture
def bot(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cogs = tmp_path / 'tle' / 'cogs'
    cogs.mkdir(parents=True)
    for name in ('blitz', 'complain', '_blitz_mode'):
        (cogs / f'{name}.py').touch()
    return SimpleNamespace(load_extension=AsyncMock())


@pytest.mark.parametrize('ui', [SimpleNamespace(), SimpleNamespace(LayoutView=object)])
def test_incompatible_discord_skips_only_blitz(bot, monkeypatch, caplog, ui):
    monkeypatch.setattr(discord, 'ui', ui)
    monkeypatch.setattr(discord, '__version__', '2.5.2', raising=False)
    asyncio.run(load_cogs(bot))
    bot.load_extension.assert_awaited_once_with('tle.cogs.complain')
    assert 'Skipping Blitz' in caplog.text and '2.5.2' in caplog.text


def test_supported_discord_loads_blitz(bot, monkeypatch):
    monkeypatch.setattr(discord, 'ui', SimpleNamespace(LayoutView=object, Label=object))
    asyncio.run(load_cogs(bot))
    bot.load_extension.assert_has_awaits(
        [call('tle.cogs.blitz'), call('tle.cogs.complain')], any_order=True)
    assert bot.load_extension.await_count == 2
