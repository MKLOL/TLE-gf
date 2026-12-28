# TLE-gf native systemd restart recovery

For the production Compose controller, see [Docker.md](../Docker.md). The
instructions below cover the native Python fallback.

The systemd unit runs `/opt/tle-gf/service-run.sh` as `ubuntu`, with
`Restart=on-failure` and `KillMode=control-group`. Use the existing virtual
environment. This launcher does not install packages or rewrite remote history.

Install from a tested checkout that includes the ready signal in `tle/__main__.py`.
Save the previous launcher before the first install.

```bash
cd /opt/tle-gf
install -d -m 700 .service
cp -n service-run.sh .service/previous-launcher.sh
install -m 600 restart_supervisor.py .service/restart_supervisor.py
install -m 755 deploy/service-run.sh service-run.sh
sudo systemctl restart tle-gf
sudo journalctl -u tle-gf -n 100 --no-pager
```

Keep the installed supervisor separate from incoming changes. Repeat the two
file installs and restart when adopting reviewed changes to the supervisor.
The existing `environment` file must have mode 600 or 400. A manual return to
the previous launcher requires restoring its saved copy and restarting the unit.

## How to check a restart

* On service start or `;meta restart`, the supervisor fetches once and accepts
  only a fast-forward. A dirty tracked checkout or a failed fetch keeps the
  previous revision. No reset, force push, or automatic revert commit occurs.
* A fresh signal after Discord connects and initialization finishes records
  the running SHA in `data/misc/last-ready-revision`. Check the journal for
  `Ready on` and use `;meta git` to verify the serving checkout. The deployment
  branch can be newer while a fallback is active.
* If the process exits before readiness or hangs for five minutes, try earlier
  first-parent revisions. Try at most eleven new revisions and then the last
  one known to work. Each fallback uses a detached temporary worktree and
  shares `data/`, `logs/`, the bot environment and the existing Python packages.
* Only a Discord-requested restart has a channel to notify. On recovery, the
  bot sends the failed and running commit links there and mentions the configured
  Admin role. Allow the bot to mention that role in the requesting channel.
  A successful ordinary restart edits the original status without a ping.
* If the previous working revision fails too, check the journal, disk space,
  dependencies, Discord connectivity and database schema. The supervisor exits
  with an error for systemd to handle. A post-ready crash also goes to systemd.
  Recovery never undoes database migrations or restores data from backup.
  A backward-incompatible schema change can require manual intervention.

Fix a failed deployment by pushing a corrected commit and requesting another
restart. The supervisor always checks the primary checkout for new code.
