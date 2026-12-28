# TLE-gf on Docker Compose

The VPS runs one bot and publishes its existing complaints and games APIs on
IPv4 port 8080. Systemd starts a host controller. Compose creates the bot from a
tested local image. Keep Docker's restart policy disabled so the controller
can handle intentional stops, updates and failed starts.

## Daily use

Push to the tracked Git branch and run `;meta restart` in Discord. The current
bot remains online through fetch, build and offline tests. The host only
fast-forwards a clean checkout. Failed preparation leaves the current process
running and sends an Admin alert in the requesting channel. After a successful
handoff the bot connects to Discord, initializes its caches, starts the API
and syncs commands. A successful restart edits the original status message.
Use `;meta git` to see the branch and recent commits for the **running image**.

If the new process exits too early or takes over five minutes to initialize,
the controller tries earlier first parents, then the last ready image. It can
try up to eleven new revisions in total. After the initial failure it spends
up to two minutes deciding which intermediate attempts to start. A running
attempt has its own deadlines. A recovery alert links the failed commits and
the working revision. The bot needs permission to mention the configured Admin
role. A manual systemd restart has no requesting Discord channel.

The host checkout stays at the updated commit. No Git history changes during
recovery. Push the fix and use `;meta restart` again from the fallback.
`;meta kill` requests a clean stop. Start the unit manually to resume.
A crash after readiness goes through systemd's on-failure policy.

## Install on the existing VPS

These instructions target the production layout. Use the ubuntu account
(UID and GID 1000), a full Git clone tracking origin/master, host Python 3.12+
with SQLite, Docker Engine, Buildx and Compose v2. The host controller needs
noninteractive Git fetch and `sudo -n /usr/bin/docker`. Keep the Docker socket,
host credentials and repository outside the container. Only deploy reviewed
commits from a trusted upstream. A build executes the upstream Dockerfile.

Keep `environment` as a private shell file owned by ubuntu, mode 600 or 400.
It is sourced from a read-only mount at runtime. Leave the in-container HTTP
listener at 0.0.0.0 on port 8080. Review the published host address and
firewall when installing elsewhere. Docker can bypass host firewall rules.
Preserve the existing host data, logs and export directories. The controller
requires real directories and refuses indirect paths.

Prepare while the native bot is serving. The existing systemd unit should
run `/opt/tle-gf/service-run.sh` as ubuntu with `Restart=on-failure`,
`KillMode=control-group` and at least 20 seconds of stop time.

```bash
cd /opt/tle-gf
install -d -m 700 .service
mkdir -p data logs extra/pillboard_exports
cp -n -p service-run.sh .service/native-launcher.sh
install -m 600 deploy/compose_supervisor.py deploy/compose_release.py \
    deploy/release_metadata.py deploy/snapshot.py compose.yaml .service/
/usr/bin/python3 -I .service/compose_supervisor.py prepare
/usr/bin/python3 -I .service/snapshot.py
/usr/bin/python3 -I .service/snapshot.py --verify-only
```

The controller archives committed files, generates release metadata from
full Git history and builds a local image tagged with the commit SHA. The
smoke test uses disposable databases, no network and no bot token. Compose
creates the container without pulling. The controller checks the exact image
ID and project ownership before starting it. Keep the last ready image and
its tag available locally. Monitor disk space with `sudo docker system df`.

For a disposable rehearsal tag a tested local image as
`tle-gf-pilot:<sha>` and run the following from the checkout. The harness
uses its own Git remote, fixture bot, port 18081 on loopback and a shortened
readiness timeout. Expected failures include a failed fetch and a broken build.

```bash
revision=$(git rev-parse HEAD)
sudo docker tag "tle-gf:$revision" "tle-gf-pilot:$revision"
TLE_REHEARSAL_BASE="tle-gf-pilot:$revision" python3 -I tests/compose_rehearsal.py
```

After the checks pass and no Blitz games are active, switch launchers once.
Do not run another bot with the production token.

```bash
sudo install -D -m 644 deploy/compose.conf /etc/systemd/system/tle-gf.service.d/compose.conf
sudo install -m 644 deploy/tle-gf-snapshot.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now tle-gf-snapshot.timer
sudo systemctl start tle-gf-snapshot.service
install -m 755 deploy/compose-run.sh .service/new-launcher.sh
mv .service/new-launcher.sh service-run.sh
sudo systemctl restart tle-gf
sudo journalctl -fu tle-gf
```

The first start uses the prepared bootstrap image. Subsequent systemd starts
check upstream and use the last ready image if preparation fails. Check
`Ready on` in the journal, the health of `tle-gf-bot`, `;meta git` and both
APIs. A request without credentials should return 401 after initialization.
Keep installed controller files and Compose settings stable across pulls.
Upgrade them separately after review and testing, with the unit stopped.

## State and emergency recovery

* `.service/compose-ready.json` records the last ready commit and exact local
  image ID. `data/misc/last-ready-revision` mirrors the commit for operators.
  The bot only shares a fresh control directory for its own launch, the
  runtime environment file and the three persistent directories.
* Every twelve hours the timer snapshots user.db and blitz.db under
  `.service/backups`. It keeps 14 local pairs and checks restoration to a
  temporary directory. Each database is independently SQLite-consistent.
  The existing off-site job and `;meta backup` still cover user.db only.
  Local snapshots cannot protect against loss of the VPS.
* Image fallback preserves current data. A schema change must remain compatible
  with the fallback release or have its own tested recovery procedure.
* If the first cutover fails, stop the unit and confirm that no bot container
  is running. Restore the saved launcher with
  `install -m 755 .service/native-launcher.sh service-run.sh` and start
  `tle-gf`. Keep the [native runtime](docs/restart-recovery.md) installed
  until it is safe to retire. Never start both launchers at once.
