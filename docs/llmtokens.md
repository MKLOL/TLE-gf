# LLM token leaderboard

Copy your **lifetime** count, including the unit.

| App | Where to look |
| --- | --- |
| Codex | [`/usage`](https://learn.chatgpt.com/docs/developer-commands) → Overview → **Lifetime tokens** |
| Claude Code | [`/stats`](https://code.claude.com/docs/en/commands) → All time → **Total tokens** |

Send **`;llmtokens 12.3B`** with your number. Check the expanded count, then tap
**Save Codex** or **Save Claude Code**. Use **`;llmtokens ratings`** for the board.

Repeat whenever you want. Each update replaces that app’s previous total.
If you use both, report them separately and TLE adds them together.
Only the latest count and UTC date for each app are kept.

![LLM token leaderboard with fictional members](llmtokens.png)

## Controls

- `/llmtokens report` gives you a private preview. Confirmed totals, display names
  and update dates are visible to the server. Prefix commands appear in chat.
- `;llmtokens rating [@member]` shows exact totals and rank.
- `;llmtokens ratings +codex` or `+claude` shows one app. Add a page number
  for large boards. Equal totals share a rank.
- `;llmtokens forget [codex|claude]` removes your entry for one or both apps.
- Admins and moderators can use `;meta config enable llmtokens` to turn on
  the board and `;llmtokens remove @member [codex|claude]` to remove a report.

This is an honor system. TLE never asks for account access, keys, or files.
The board measures reported volume. The apps can round totals, count cached
tokens differently, or cover different periods.
