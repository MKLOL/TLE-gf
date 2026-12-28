"""One Codeforces handle per member. Blitz uses the server binding directly."""
from tle.util import codeforces_common

from .model import HANDLE_PATTERN, BlitzError, Player


def server_database():
    return codeforces_common.user_db


def server_main(guild_id, user_id):
    database = server_database()
    return database.get_handle(user_id, guild_id) if database else None


def server_owner(guild_id, handle):
    database = server_database()
    return database.get_user_id(handle, guild_id) if database else None


def is_moderator(actor):
    # Match TLE's staff commands for both command authors and component users.
    from tle import constants

    allowed = {constants.TLE_ADMIN, constants.TLE_MODERATOR}
    return any(role.name in allowed for role in getattr(actor, 'roles', ()))


class Accounts:
    def __init__(self, *, main_lookup=server_main, owner_lookup=server_owner):
        self.main_lookup, self.owner_lookup = main_lookup, owner_lookup

    def public_owner(self, guild_id, handle):
        if not HANDLE_PATTERN.fullmatch(handle):
            return None
        uid = self.owner_lookup(guild_id, handle)
        if uid is not None and (self.main_lookup(guild_id, uid) or '').casefold() == handle.casefold():
            return uid
        return None

    def player(self, guild_id, user_id):
        handle = self.main_lookup(guild_id, user_id)
        if handle:
            if self.owner_lookup(guild_id, handle) not in (None, user_id):
                raise BlitzError('That handle belongs to another member. Ask a moderator to fix the link.')
            return Player(handle, user_id, linked=True)
        raise BlitzError(f'<@{user_id}> needs a server handle. Use `;handle identify your_handle`.')
