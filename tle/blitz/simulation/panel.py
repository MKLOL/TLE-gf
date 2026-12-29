"""Ephemeral Discord panels. Only the session registry holds playtest state."""
import discord

from tle.blitz import display, judge, rules, tables
from tle.blitz.model import BlitzError
from tle.blitz.progress import status
from tle.blitz.standings import deliver

from .scenarios import scenarios
from .session import EXPIRES

ACCENT = 0x48D6B2
STYLE = discord.ButtonStyle
VERDICTS = {'ac': 'AC', 'wa': 'WA', 'pending': 'Pending', 'tle': 'TLE', 're': 'RE'}
NO_PINGS = discord.AllowedMentions.none()


def command_help():
    return discord.Embed(title='Blitz simulation', color=rules.ACCENT, description=(
        '`/blitz debug start` opens a private board. You control both players and the clock.\n\n'
        '**Try a duel**\n'
        '`;blitz debug start div3` Start a fresh Div. 3 game\n'
        '`;blitz debug wa red` Give Red a wrong answer\n'
        '`;blitz debug ac blue` Give Blue the solve\n'
        '`;blitz debug time next` Skip the break\n'
        '`;blitz debug run RRBBRRB` Play all seven problems from a fresh board\n\n'
        '**Other controls**\n'
        '`tle` `re` `pending` take a side. Try `run pending b, test 5`, then `resolve ac`.\n'
        '`time 30s` `time end` `undo` `reset` `board` `stop`'
    )).set_footer(text='No real submissions or rating changes. Expires after 30 minutes of inactivity.')


def heading(row):
    m, f = row.match, row.frame
    lines = []
    if f.waiting:
        who = f.waiting[0]['author']['members'][0]['handle'][5:].title()
        problem = f.waiting[0]['problem']['contestId']
        index = next(i for i, t in enumerate(m.tiles) if t.problem.contest_id == problem)
        square = rules.LETTERS[index]
        progress = status('TESTING', f.waiting[0].get('passedTestCount'))
        queued = f' · {len(f.waiting) - 1} queued' if len(f.waiting) > 1 else ''
        lines.append(f'**{who} on {square}** · {progress}{queued}')
    if row.history and not (m.mode == 'blitz' and (m.state == 'finished' or m.next_at and f.notes)):
        lines.append('-# ' + row.history[-1][1][:230])
    return '\n'.join(lines)


def log_card(row, command='/blitz debug'):
    m = row.match
    card = tables.TableEmbed(title='🧪 Playtest · Move log', color=ACCENT)
    card.description = rules.summary(vars(m))
    card.attach(tables.lineup(m.blitz))
    lines = [entry[:220] for _, entry in row.history[-16:]]
    for i in range(0, len(lines), 4):
        card.add_field(name='Recent moves' if i == 0 else 'Continued', value='\n'.join(lines[i:i+4]), inline=False)
    card.set_footer(text=f'Use {command} help for shortcuts · {command} stop to clear your playtest')
    return card


def key_of(interaction):
    return interaction.guild_id, interaction.channel_id, interaction.user.id


async def error_reply(interaction, error):
    if not isinstance(error, BlitzError):
        import logging
        logging.getLogger(__name__).error('Playtest failed', exc_info=error)
    text = str(error) if isinstance(error, BlitzError) else 'Use the board command to reopen the latest playtest.'
    send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
    await send(text, ephemeral=True, allowed_mentions=NO_PINGS)


class Input(discord.ui.Modal):
    def __init__(self, panel, action, blitz):
        title = 'Advance the clock' if action == 'time' else 'Run moves'
        super().__init__(title=title, timeout=300)
        self.panel, self.action = panel, action
        if action == 'time':
            hint = '10s, 3m, 1m30s, next or end'
            self.input = discord.ui.TextInput(max_length=12, placeholder=hint)
            item = discord.ui.Label(text='Time to add or timer to jump to', component=self.input)
        else:
            self.input = discord.ui.TextInput(max_length=800, style=discord.TextStyle.paragraph,
                placeholder='pending b, 10s, r, resolve wa, next')
            item = discord.ui.Label(text='Moves separated by commas or new lines', component=self.input,
                description='B or R per problem skips breaks, e.g. RRBBRRB.')
        self.add_item(item)

    async def on_submit(self, interaction):
        await self.panel.update(interaction, self.action, self.input.value)

    async def on_error(self, interaction, error):
        await error_reply(interaction, error)


class ScenarioSelect(discord.ui.Select):
    """Available only on a fresh board. A scenario never discards progress."""
    def __init__(self, panel, match):
        self.panel = panel
        cases = scenarios(match)
        self.moves = {name: moves for name, _, moves in cases}
        options = [discord.SelectOption(label=name, value=name, description=about) for name, about, _ in cases]
        super().__init__(placeholder='Try a scenario…', options=options)

    async def callback(self, interaction):
        await self.panel.update(interaction, 'run', self.moves[self.values[0]])


class Panel(discord.ui.LayoutView):
    def __init__(self, sessions, row):
        super().__init__(timeout=EXPIRES)
        self.sessions, self.key, self.token = sessions, row.key, row.token
        m, f = row.match, row.frame
        self.box = discord.ui.Container(accent_color=rules.ACCENT)
        display.scoreboard(self, self.box, m, frame=f)
        note = heading(row)
        if note:
            self.box.add_item(discord.ui.TextDisplay(note))
        active = m.state == 'active'
        verdict = VERDICTS[row.verdict]
        self.buttons(self.button('Solves', 'solves'), self.button('Rules', 'rules'))
        self.box.add_item(discord.ui.Separator())
        if judge.current(m):
            self.buttons(self.button('Blue ' + verdict, 'run', row.verdict + ' blue', STYLE.primary),
                         self.button('Red ' + verdict, 'run', row.verdict + ' red', STYLE.danger),
                         self.verdict_button(row))
        if f.waiting:
            choices = ['ac', 'wa', 'tle', 're']
            prefix = 'Set '
            self.buttons(*(self.button(prefix + VERDICTS[k], 'run', 'resolve ' + k,
                           STYLE.success if k == 'ac' else STYLE.secondary) for k in choices))
        if active:
            timers = f.timers()
            controls = []
            if timers:
                label = timers[0][1]
                primary = label == 'Skip break'
                controls.append(self.button(label, 'time', 'next', STYLE.primary if primary else STYLE.secondary))
            controls += [self.button('+10s', 'time', '10s'), self.button('Clock', 'time'),
                         self.button('Run moves', 'run')]
            self.buttons(*controls)
        controls = [self.button('Undo', 'undo', disabled=not row.history), self.button('Reset', 'reset'),
                    self.button('Log', 'log'), self.button('Help', 'help')]
        self.buttons(*controls)
        if not row.history:
            self.buttons(ScenarioSelect(self, m))
        self.add_item(self.box)

    def buttons(self, *items):
        self.box.add_item(discord.ui.ActionRow(*items))

    def button(self, label, action, value='', style=STYLE.secondary, **kwargs):
        item = discord.ui.Button(label=label, style=style, **kwargs)

        async def callback(interaction):
            await self.act(interaction, action, value)
        item.callback = callback
        return item

    def verdict_button(self, row):
        choices = [k for k in VERDICTS if k != 'pending' or not row.frame.waiting]
        following = choices[(choices.index(row.verdict) + 1) % len(choices)]
        return self.button(f'Verdict · {VERDICTS[row.verdict]} ↻', 'verdict', following)

    def current(self, interaction):
        self.sessions.check(interaction.user)
        if self.key != key_of(interaction):
            raise BlitzError(f'Open your own private panel with {self.sessions.command} start.')
        return self.sessions.get(self.key, expected=self.token)

    async def act(self, interaction, action, value=''):
        row = self.current(interaction)
        if action in ('solves', 'rules') and row.match.mode == 'blitz':
            card = (display.details(row.match, simulated=True) if action == 'solves'
                    else display.rules(row.match))
            return await deliver(interaction.response.send_message, embed=card, ephemeral=True)
        if action in ('help', 'log'):
            card = (log_card(row, self.sessions.command) if action == 'log'
                    else command_help())
            return await deliver(interaction.response.send_message, embed=card, ephemeral=True)
        if action in ('time', 'run') and not value:
            return await interaction.response.send_modal(Input(self, action, row.match.mode == 'blitz'))
        await self.update(interaction, action, value)

    async def update(self, interaction, action, value):
        row = self.current(interaction).edited(action, value)
        panel = Panel(self.sessions, row)
        with self.sessions.publish(row):
            await deliver(interaction.response.edit_message, panel, edit=True)
        self.stop()

    async def on_error(self, interaction, error, item):
        await error_reply(interaction, error)
