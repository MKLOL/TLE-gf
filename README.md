# TLE

TLE is a Discord bot centered around Competitive Programming.

## Features

The features of the bot are split into a number of cogs, each handling their own set of commands.

### Codeforces cogs

- **Codeforces** Commands that can recommend problems or contests to users, taking their rating into account.
- **Contests** Shows details of upcoming/running contests.
- **Graphs** Plots various data gathered from Codeforces, e.g. rating distributions and user problem statistics.
- **Handles** Gets or sets information about a specific user's Codeforces handle, or shows a list of Codeforces handles.
- **Duel** Commands to set up a duel between two users.
- **Training** Start a training session that gets harder and harder.
- **Lockout** Integration of the round command of the Lockout Bot.

### Other cogs

- **Starboard** Commands related to the starboard, which adds messages to a specific channel when enough users react with a ⭐️.
- **CacheControl** Commands related to data caching.

### Starboard fallback reactions

Channels marked NSFW (age-restricted) in Discord, including their threads and
forum posts, are excluded from both boards. No bot setting is needed. This also
blocks reactions on an existing board post from publishing its NSFW source to
another board. Marking a channel NSFW does not delete posts already on a board.

Moderators and admins can run `;starboard disable` in a thread to exclude only
that thread from every board, including custom emoji boards. In a channel, the
command excludes the channel and all its current and future threads.
`;starboard enable` clears the exclusion set in the current location. A parent
channel exclusion, a separate thread exclusion, or Discord's NSFW setting still applies.

Unconfigured reactions automatically use the configured ⭐ or 💊 board. A local
heuristic reads custom emoji names or Unicode names: death, mockery, lying, flag and pill
cues prefer 💊; ambiguous names default to ⭐. `reverse` and `nostar` are negation
cues, excluding reactions from both boards rather than redirecting them to ⭐.
Matching ignores case and separators, so `NoStar` and `no_star` also opt out.
There is no server-emote list, AI call, or automatic alias creation. Explicit
emoji/alias configuration always wins, and a destination without a configured
channel is skipped.

Each fallback emoji must independently reach the destination's configured
threshold (4 on ⭐ by default, and 4 on the configured 💊 board). Existing aliases
still pool as before. Two elephants plus two pills cannot qualify together. One post per
board shows separate counts, such as `⭐ 4 :chocoGasp: 4`, or just
`:chocoGasp: 4`. Each group must first meet the board's configured threshold to
appear. Once it qualifies on that message, its live count stays visible even
below threshold or at zero, including across restarts. Other groups that never
qualified remain hidden. Leaderboard totals count each person once per
board and message, including reactions made on the board post itself.

Migration 1.67.0 raises existing ⭐ boards set to 3 to 4 on startup; other
configured thresholds and existing posts are preserved.
Migration 1.68.0 adds per-message qualification history. Existing single-family
posts retain their main count; mixed legacy posts can only recover groups that
still meet threshold, because older versions did not store past crossings.

## Installation
> If you want to run the bot inside a docker container follow these [instructions](/Docker.md)

Clone the repository

```bash
git clone https://github.com/Denjell/TLE
```

### Optional: venv

If you want to isolate the TLE python environment from your system one, now would be the time to do it.
See the [venv documentation](https://docs.python.org/3/library/venv.html) for details.

If you decide to use a venv there is some convenience logic in the startup
script to automatically active your venv when running the bot.
See [Environment Variables](#environment-variables) for details.

### Dependencies

Now all dependencies need to be installed. TLE uses [Poetry](https://poetry.eustace.io/) to manage its python dependencies. After installing Poetry navigate to the root of the repo and run

```bash
poetry install
```

> :warning: **TLE requires Python 3.8 or later!**

If you are using Ubuntu with older versions of python, then do the following:

```bash
apt-get install python3.8-venv libpython3.8-dev
python3.8 -m pip install poetry
python3.8 -m poetry install
```

On some systems, Poetry is not able to install TLE's dependencies correctly. If you are unable to run `poetry install` without errors after completing the steps below, see the note at the end of the *final steps* section.

---

#### Library dependencies

TLE also depends on cairo and pango for graphics and text rendering, which you need to install. For Ubuntu, the relevant packages can be installed with:

```bash
apt-get install libcairo2-dev libgirepository1.0-dev libpango1.0-dev pkg-config python3-dev gir1.2-pango-1.0
```

Additionally TLE uses pillow for graphics, which requires the following packages:

```bash
apt-get install libjpeg-dev zlib1g-dev
```

`;queens time` reads a solve time off a screen recording and needs `ffmpeg` (which provides `ffprobe`); the command reports that it is unavailable if the binary is missing:

```bash
apt-get install ffmpeg
```

### Final steps

You will need to setup a bot on your server before continuing, follow the directions [here](https://github.com/reactiflux/discord-irc/wiki/Creating-a-discord-bot-&-getting-a-token). Following this, you should have your bot appearing in your server and you should have the Discord bot token. Finally, go to the `Bot` settings in your App's Developer Portal (in the same page where you copied your Bot Token) and enable the `Server Members Intent` and `Message Content Intent`.

Create a new file `environment`.

```bash
cp environment.template environment
```

Fill in appropriate variables in new "environment" file.

#### Environment Variables

- **BOT_TOKEN**: the Discord Bot Token for your bot.
- **LOGGING_COG_CHANNEL_ID**: the [Discord Channel ID](https://support.discord.com/hc/en-us/articles/206346498-Where-can-I-find-my-User-Server-Message-ID-) of a Discord Channel where you want error messages sent to.
- **TLE_ADMIN**: the name of the role that can run admin commands of the bot. If this is not set, the role name will default to "Admin".
- **TLE_MODERATOR**: the name of the role that can run moderator commands of the bot. If this is not set, the role name will default to "Moderator".
- **VENV_DIR**: If non-empty, automatically activate this venv when running the bot.

To start TLE just run:

```bash
./run.sh
```

On some systems, Poetry is unable to correctly install TLE's dependencies even after completing the above steps. In this case, using Pip to manage the dependencies instead may work. Note that Poetry still must be installed.

To install dependencies in a virtual environment using Pip and start TLE, just run:

```bash
./run-pip.sh
```

### Notes

- In order to run admin-only commands, you need to have the `Admin` role, which needs to be created in your Discord server and assign it to yourself/other administrators.
- In order to prevent the bot suggesting an author's problems to the author, a python file needs to be run (since this can not be done through the Codeforces API) which will save the authors for specific contests to a file. To do this run `python extra/scrape_cf_contest_writers.py` which will generate a JSON file that should be placed in the `data/misc/` folder.
- In order to display CJK (East Asian) characters for usernames, we need appropriate fonts. Their size is ~36MB, so we don't keep in the repo itself and it is gitignored. They will be downloaded automatically when the bot is run if not already present.
- One of the bot's features is to assign roles to users based on their rating on Codeforces. In order for this functionality to work properly, the following roles need to exist in your Discord server
  - Unrated
  - Newbie
  - Pupil
  - Specialist
  - Expert
  - Candidate Master
  - Master
  - International Master
  - Grandmaster
  - International Grandmaster
  - Legendary Grandmaster
- One of the bot's commands require problemsets to be cached. Run `;cache problemsets all` at the very first time the bot is used. The command may take around 10 minutes to run.

## Usage

In order to run bot commands you can either ping the bot at the beginning of the command or prefix the command with a semicolon (;), e.g. `;handle pretty`.

In order to find available commands, you can run `;help` which will bring a list of commands/groups of commands which are available. To get more details about a specific command you can type `;help <command-name>`.

## Contributing

Pull requests are welcome. For major changes please open an issue first to discuss what you would like to change.

Before submitting your PR, consider running some code formatter on the lines you touched or added. This will help reduce the time spent on fixing small styling issues in code review. Good options are [yapf](https://github.com/google/yapf) or [autopep8](https://github.com/hhatto/autopep8) which likely can be integrated into your favorite editor.

Please refrain from formatting the whole file if you just change some small part of it. If you feel the need to tidy up some particularly egregious code, then do that in a separate PR.

## Complaint automation

Admins can use hidden `;maketoken` to receive a server-scoped bearer token by DM,
then list, resolve, and reopen complaints through the bot's HTTP API. Resolution
replies include the fix summary and GitHub commit link. See [ComplaintAPI.md](ComplaintAPI.md)
for commands, endpoint examples, and connection setup.

The [LinkedIn games Chrome extension](GamesAPI.md) imports Queens and Tango
leaderboards with an in-extension preview and confirmation. Moderators can mint
one token for every game using `;make-games-token`.

## License

[MIT](https://choosealicense.com/licenses/mit/)

Akari current weekly standings use `;akari results +weekly`, with rating-tier
colors, completed weekly ratings, and provisional performance and prospective rating delta against that
weekly rating field. Use `;akari results +weekly +days=3` to score only
Monday through Wednesday (N may be 1–7). This filter does not alter completed
weekly ratings, shown with `;akari ratings +weekly`. The `/akari results`
slash command offers the equivalent `weekly` and `first_days` options.

Queens and Tango use the same commands: `;queens results +weekly +days=3`
and `;tango results +weekly +days=3` show Monday through Wednesday of the
current Pacific puzzle week, while `ratings +weekly` shows only completed-week
ratings. Both `/queens results` and `/tango results` offer `weekly` and
`first_days`. Moderator views use `results debug +weekly [+days=N]`.
GuessThe.Game keeps its pairwise results format and supports the same filter
with `;gg results @user1 @user2 +weekly +days=3`.
`+current` is no longer supported; use `results +weekly` for live results.

Queens and Tango support hypothetical daily ratings with `;queens ratings +all`,
`;queens results [date|number] +all`, `;queens rating [@user] +all`, and
`;queens perf [@user] +all` (replace `queens` with `tango`). These
replay all linked players' results, including opt-outs and manually unrated
results, without changing official ratings or opt-out settings. Unlinked scores
are excluded; existing hidden-player and public ban rules still apply. The
output is labeled hypothetical. `+unrated` remains display-only. `+all` supports
player/date/weekday filters and `+beta`, but cannot be combined with `+weekly`.
The corresponding slash commands offer `all_results`.
