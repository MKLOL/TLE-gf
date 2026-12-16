"""Parse self-reported lifetime token counts."""

import re
from decimal import Decimal


AGENT_NAMES = {
    'codex': 'Codex',
    'claude': 'Claude Code',
    'gemini': 'Gemini',
    'other': 'Other',
}
AGENTS = tuple(AGENT_NAMES)
MAX_TOKENS = 10**15
_MULTIPLIERS = {'': 1, 'k': 10**3, 'm': 10**6, 'b': 10**9, 't': 10**12}
_LABEL = r'(?:lifetime|total)\s+tokens'
_COUNT = re.compile(
    rf'(?:{_LABEL}\s*:?\s*)?'
    r'(?P<number>[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+(?:\.[0-9]+)?)'
    rf'\s*(?P<unit>[kmbt]?)\s*(?:{_LABEL}|tokens)?', re.I | re.ASCII)


class ReportError(ValueError):
    """A message safe to display without echoing user input."""


def parse_total(text):
    """Accept an exact count or a compact counter such as 12.3B."""
    match = _COUNT.fullmatch(text.strip()) if len(text) <= 80 else None
    if not match:
        raise ReportError('Copy the lifetime token total, e.g. `12.3B`. '
                          'Plan percentages and session costs don’t count.')
    value = match['number'].replace(',', '')
    suffix = match['unit'].lower()
    if '.' in value and not suffix:
        raise ReportError('Include the unit shown next to the number, e.g. `12.3B`.')
    if len(value) > 24:
        raise ReportError('Check the number and its unit.')
    tokens = Decimal(value) * _MULTIPLIERS[suffix]
    if not 1 <= tokens <= MAX_TOKENS or tokens != int(tokens):
        raise ReportError('Use a positive whole token count up to 1,000T.')
    return int(tokens)
