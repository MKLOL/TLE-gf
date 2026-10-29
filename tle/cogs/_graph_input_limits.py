"""Bound graph inputs before fetching, filtering, or creating plot artists."""
from tle.util import codeforces_api as cf
from tle.cogs._graph_helpers import GraphCogError


MAX_SUBMISSIONS_PER_HANDLE = 50_000
MAX_SUBMISSIONS_PER_PLOT = 100_000
MAX_COUNTRY_POINTS = 20_000
MAX_SWARM_POINTS = 200
MAX_PHASE_DAYS = 36_500


def plot_integer(value, name, minimum, maximum):
    """Parse a numeric option without leaking int/overflow errors to users."""
    message = f'{name} must be an integer between {minimum:,} and {maximum:,}.'
    try:
        number = int(value)
    except (ValueError, TypeError):
        raise GraphCogError(message) from None
    if not minimum <= number <= maximum:
        raise GraphCogError(message)
    return number


async def fetch_plot_submissions(handles, *, status=None):
    """Fetch bounded histories, rejecting truncation instead of plotting it.

    One extra row detects histories beyond either budget. The optional API
    callable preserves the module-local API injection used by graph tests.
    """
    status = cf.user.status if status is None else status
    histories, total = [], 0
    for handle in handles:
        remaining = MAX_SUBMISSIONS_PER_PLOT - total
        limit = min(MAX_SUBMISSIONS_PER_HANDLE, remaining)
        submissions = await status(handle=handle, count=limit + 1)
        if len(submissions) > MAX_SUBMISSIONS_PER_HANDLE:
            raise GraphCogError(
                f'User `{handle}` has too many submissions to plot safely '
                f'(limit {MAX_SUBMISSIONS_PER_HANDLE:,} per user).')
        if len(submissions) > remaining:
            raise GraphCogError(
                'Too many submissions to plot safely '
                f'(limit {MAX_SUBMISSIONS_PER_PLOT:,} across all users). '
                'Please request fewer users.')
        total += len(submissions)
        histories.append(submissions)
    return histories
