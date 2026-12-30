"""Discord message/thread fake with actual, stable message-created thread IDs."""
from types import SimpleNamespace

import discord


def missing():
    return discord.NotFound(SimpleNamespace(status=404, reason='Not Found'), 'missing')


class Message:
    def __init__(self, channel, message_id, kwargs):
        self.channel, self.id = channel, message_id
        self.interaction_metadata = None
        self.author = SimpleNamespace(id=999)
        self.allowed_mentions = kwargs.get('allowed_mentions')
        self.content = kwargs.get('content', '')
        self.view = kwargs.get('view')
        self.embeds = [kwargs['embed']] if kwargs.get('embed') else []
        self.jump_url = f'https://discord.com/channels/1/{channel.id}/{self.id}'
        self.thread = None

    @property
    def components(self):
        return self.view.children if isinstance(self.view, discord.ui.LayoutView) else []

    async def edit(self, **kwargs):
        self.content = kwargs.get('content', self.content)
        self.view = kwargs.get('view', self.view)
        if 'embed' in kwargs:
            self.embeds = [kwargs['embed']] if kwargs['embed'] else []
        return self

    async def delete(self):
        self.channel.messages.remove(self)

    async def create_thread(self, **kwargs):
        assert self.thread is None, 'duplicate thread creation'
        self.thread = Channel(self.channel.bot, self.id)
        self.channel.bot.channels[self.id] = self.thread
        self.channel.bot.thread_creates += 1
        if self.channel.bot.crash_after_thread:
            self.channel.bot.crash_after_thread = False
            raise RuntimeError('crash after Discord created the thread')
        return self.thread


class Channel:
    def __init__(self, bot, channel_id):
        self.bot, self.id, self.messages, self.archived = bot, channel_id, [], False

    async def send(self, content='', **kwargs):
        self.bot.message_id += 1
        message = Message(self, self.bot.message_id, dict(kwargs, content=content))
        self.messages.append(message)
        if self.bot.crash_after_send:
            self.bot.crash_after_send = False
            raise RuntimeError('crash after Discord accepted the message')
        return message

    def get_partial_message(self, message_id):
        return next(m for m in self.messages if m.id == message_id)

    async def fetch_message(self, message_id):
        try:
            return self.get_partial_message(message_id)
        except StopIteration:
            raise missing()

    async def history(self, **kwargs):
        for message in reversed(self.messages):
            yield message

    async def edit(self, **kwargs):
        self.archived = kwargs.get('archived', self.archived)
        return self


class Bot:
    def __init__(self):
        self.user = SimpleNamespace(id=999)
        self.channels, self.message_id, self.thread_creates = {}, 100, 0
        self.crash_after_thread = self.crash_after_send = False
        self.channels[2] = Channel(self, 2)

    def get_channel(self, channel_id):
        return self.channels.get(channel_id)

    async def fetch_channel(self, channel_id):
        if channel_id not in self.channels:
            raise missing()
        return self.channels[channel_id]
