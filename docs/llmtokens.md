# LLM token leaderboard

Send **`;llmtokens 500M`** with your lifetime token count. Keep the unit shown
by your app. Check the expanded number, then tap **Save Codex**, **Save Claude
Code**, **Save Gemini** or **Save Other**. The bot saves only the category you
choose. **Cancel** leaves every total unchanged.

Use **`;llmtokens ratings`** for the leaderboard. Repeat the command with a
new count whenever you want to update a category.

## Example

| Ada sends | Ada taps | Gemini | Other | Total |
| --- | --- | ---: | ---: | ---: |
| `;llmtokens 500M` | Save Gemini | 500M | — | 500M |
| `;llmtokens 1B` | Save Other | 500M | 1B | 1.5B |
| `;llmtokens 1.5B` | Save Gemini | 1.5B | 1B | **2.5B** |

The third report replaces the original 500M. Other stays at 1B.

![Example ranklist with Ada in second place](llmtokens.png)

[Watch the command demo with sample data](llmtokens-demo.gif)

## Which number to use

| Category | What to copy |
| --- | --- |
| Codex | [`/usage`](https://learn.chatgpt.com/docs/developer-commands) → Overview → **Lifetime tokens** |
| Claude Code | [`/stats`](https://code.claude.com/docs/en/commands) → All time → **Total tokens** |
| Gemini | Your lifetime count across sessions. [Gemini CLI](https://geminicli.com/docs/reference/commands/#stats) shows the current session by default. Only use the heatmap summary if its date range covers your full history. |
| Other | One combined count for all remaining agents. Exclude usage already reported in any of the three named categories. |

## Controls

- `/llmtokens report` gives you a private preview. Confirmed totals, display names
  and update dates are visible to the server. Prefix commands appear in chat.
- `;llmtokens rating [@member]` shows exact totals and rank.
- Filter `;llmtokens ratings` with `+codex`, `+claude`, `+gemini` or `+other`.
  Add a page number for large boards. Equal totals share a rank.
- `;llmtokens forget gemini` removes just Gemini. Omit the category to clear all.
- Admins and moderators can use `;meta config enable llmtokens` to turn on
  the board and `;llmtokens remove @member [category]` to remove a report.

This is an honor system. TLE keeps only the latest confirmed count and UTC date
per category, member and server. It never asks for account access, keys or files.
Clients can round totals, count cached tokens differently or cover different periods.
