"""One current lifetime counter per server, member and coding agent."""


def create_agent_usage_schema(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS agent_usage (
        guild_id TEXT NOT NULL,
        user_id  TEXT NOT NULL,
        agent    TEXT NOT NULL CHECK (agent IN ('codex', 'claude', 'gemini', 'other')),
        day      TEXT NOT NULL,
        tokens   INTEGER NOT NULL CHECK (tokens > 0),
        PRIMARY KEY (guild_id, user_id, agent)
    ) WITHOUT ROWID''')


class AgentUsageDbMixin:
    def get_agent_usage(self, guild_id, user_id):
        rows = self.conn.execute('''
            SELECT agent, tokens FROM agent_usage WHERE guild_id = ? AND user_id = ?
        ''', (str(guild_id), str(user_id)))
        return {row.agent: row.tokens for row in rows}

    def save_agent_usage(self, guild_id, user_id, totals, today):
        """Replace only the counters the member confirmed, including corrections."""
        with self.conn:
            self.conn.executemany('''
                INSERT INTO agent_usage (guild_id, user_id, agent, day, tokens)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (guild_id, user_id, agent)
                DO UPDATE SET tokens = excluded.tokens, day = excluded.day
            ''', [(str(guild_id), str(user_id), agent, today.isoformat(), tokens)
                  for agent, tokens in totals.items()])

    def get_agent_standings(self, guild_id, *, agent=None):
        return self.conn.execute('''
            SELECT user_id,
                   SUM(CASE WHEN agent = 'codex' THEN tokens ELSE 0 END) AS codex,
                   SUM(CASE WHEN agent = 'claude' THEN tokens ELSE 0 END) AS claude,
                   SUM(CASE WHEN agent = 'gemini' THEN tokens ELSE 0 END) AS gemini,
                   SUM(CASE WHEN agent = 'other' THEN tokens ELSE 0 END) AS other,
                   SUM(tokens) AS total, MAX(day) AS latest
            FROM agent_usage
            WHERE guild_id = ? AND (? IS NULL OR agent = ?)
            GROUP BY user_id
            ORDER BY total DESC, user_id
        ''', (str(guild_id), agent, agent)).fetchall()

    def delete_agent_usage(self, guild_id, user_id, agent=None):
        with self.conn:
            return self.conn.execute('''
                DELETE FROM agent_usage WHERE guild_id = ? AND user_id = ?
                    AND (? IS NULL OR agent = ?)
            ''', (str(guild_id), str(user_id), agent, agent)).rowcount
