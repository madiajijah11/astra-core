# Astra Core V1 — Data Operations and Deployment Runbook

**Status:** Milestone 2D.18  
**Supported V1 host:** Linux with systemd and a same-host TLS reverse proxy.  
**Additional supported operator environment:** Windows PowerShell for local operation and recovery.  
**Database:** SQLite, WAL journal mode, schema versions 0 through 18.

## 1. Operating model and boundaries

Astra Core is a single-operator backend. Keep the API bound to loopback and
place remote HTTPS access behind a TLS reverse proxy. The V1 API does not
trust forwarded client-IP headers; when it is behind a proxy, per-IP request
limits see the proxy connection address. Do not expose the API port directly
to the public internet.

The application does not encrypt SQLite database or backup contents. These
files contain conversations, memory, provider-independent tool results,
source-governance decisions, and memory-context snapshots. Protect the data
directory and backup directory with operating-system permissions or use
full-volume encryption. Do not put database files, backups, secrets, or
environment files in the Git repository.

Use one SQLite file for conversation and memory maintenance. Astra config
validation rejects different effective paths when both services are enabled.

## 2. First-run configuration

1. Copy config/astra.example.toml to /etc/astra-core/astra.toml (Linux) or
   config/astra.toml (Windows development).
2. Copy config/agents/assistant.example.toml and replace the model placeholder
   with the exact model ID supported by the configured provider.
3. Copy config/providers/openai-compatible.example.toml and set provider_id,
   base_url, api_key_env, and request timeout. The provider URL must use HTTPS
   unless the endpoint is loopback.
4. Set conversation.enabled = true. Keep api.bind_addr on 127.0.0.1:8787 for
   the V1 reverse-proxy deployment. Keep tool discovery empty unless the
   read-only memory.search tool is deliberately required.
5. Set conversation.agent_profile_path and provider_config_path to the
   installed profile files, and set conversation.database_path to the
   persistent data directory. If memory maintenance is enabled, give it the
   exact same database path. On Linux use absolute paths such as
   /opt/astra-core/config/agents/assistant.toml,
   /opt/astra-core/config/providers/openai-compatible.toml, and
   /var/lib/astra-core/astra.sqlite.
6. Supply the conversation bearer token and provider API key through the
   environment variables named by the config. The bearer token must contain
   at least 32 bytes. Never put either secret in TOML or command-line args.
7. Run the first-run validation below. It validates TOML semantics, loads the
   agent and provider profiles, rejects placeholder model IDs and provider
   mismatches, requires both secret variables, and requires a loopback bind.

Linux:

~~~bash
sudo useradd --system --create-home --user-group --home-dir /var/lib/astra-core --shell /usr/sbin/nologin astra
sudo install -d -m 0750 -o root -g astra /etc/astra-core
sudo install -m 0640 -o root -g astra config/astra.example.toml /etc/astra-core/astra.toml
sudo install -m 0640 -o root -g astra /dev/null /etc/astra-core/secrets.env
sudoedit /etc/astra-core/secrets.env
sudo install -d -m 0700 -o astra -g astra /var/lib/astra-core
sudo install -d -m 0700 -o astra -g astra /var/backups/astra-core
sudo install -d -m 0750 -o astra -g astra /var/log/astra-core
sudo install -d -m 0750 -o root -g astra /opt/astra-core/config/agents
sudo install -d -m 0750 -o root -g astra /opt/astra-core/config/providers
sudo install -m 0640 -o root -g astra config/agents/assistant.example.toml /opt/astra-core/config/agents/assistant.toml
sudo install -m 0640 -o root -g astra config/providers/openai-compatible.example.toml /opt/astra-core/config/providers/openai-compatible.toml
sudo ln -s /opt/astra-core/bin/astra-cli /usr/local/bin/astra
~~~

Before validation, edit /etc/astra-core/astra.toml to enable conversation, use
the loopback bind, set the absolute profile/provider paths shown above, and set
conversation.database_path to /var/lib/astra-core/astra.sqlite. If maintenance
is enabled, memory_maintenance.database_path must match exactly.

Edit /etc/astra-core/astra.toml and set:
- conversation.enabled = true
- api.bind_addr = "127.0.0.1:8787"
- conversation.agent_profile_path =
  "/opt/astra-core/config/agents/assistant.toml"
- conversation.provider_config_path =
  "/opt/astra-core/config/providers/openai-compatible.toml"
- conversation.database_path = "/var/lib/astra-core/astra.sqlite"
- memory_maintenance.database_path to the same SQLite path if maintenance is enabled.

For a real deployment, the agent user must be able to read config/profile files
and write only to its data/log directories. Example secrets file:

~~~ini
ASTRA_API_TOKEN=replace-with-a-random-value-at-least-32-bytes
ASTRA_OPENAI_API_KEY=replace-with-provider-key
~~~

Protect that file with owner/group read-only access (for example chown
root:astra and chmod 0640) and restrict its parent directory. Do not commit it.
systemd reads EnvironmentFile as the service manager and passes the values
to both ExecStartPre and ExecStart. The unit's ExecStartPre runs
`astra-cli check-config` with the same service user and injected environment
before the API starts, without sourcing secrets in an interactive shell or
printing their values.

Windows PowerShell:

~~~powershell
Copy-Item .\config\astra.example.toml .\config\astra.toml
# Edit config\astra.toml and the agent/provider profile files first.
$env:ASTRA_API_TOKEN = Read-Host "Astra API token"
$env:ASTRA_OPENAI_API_KEY = Read-Host "Provider API key"
cargo run -p astra-cli -- check-config .\config\astra.toml
~~~

The example config leaves conversation disabled, so first-run validation does
not demand live secrets until the operator explicitly enables the API.

## 3. Linux systemd deployment

Create a dedicated service user/group first, then build release binaries from
a reviewed source revision and copy astra-api and astra-cli into
/opt/astra-core/bin. Keep config under /etc/astra-core and the database under
/var/lib/astra-core. For convenience, install a symlink named astra pointing
to astra-cli. Example directory setup:

~~~ini
[Unit]
Description=Astra Core API
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=astra
Group=astra
WorkingDirectory=/opt/astra-core
Environment=ASTRA_CONFIG_PATH=/etc/astra-core/astra.toml
EnvironmentFile=/etc/astra-core/secrets.env
ExecStartPre=/opt/astra-core/bin/astra-cli check-config /etc/astra-core/astra.toml
ExecStart=/opt/astra-core/bin/astra-api
Restart=on-failure
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=30
UMask=0077
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/astra-core /var/log/astra-core /var/backups/astra-core

[Install]
WantedBy=multi-user.target
~~~

Before starting, ensure the configured database parent exists and is writable
by the service user. The API handles SIGINT/SIGTERM and performs bounded
graceful shutdown. Prefer systemctl stop/restart; do not kill the process
forcefully during normal operations.

~~~bash
sudo systemctl daemon-reload
sudo systemctl enable --now astra-core
sudo systemctl status astra-core
curl --fail http://127.0.0.1:8787/health
curl --fail http://127.0.0.1:8787/ready
journalctl -u astra-core -f
~~~

### Nginx TLS reverse-proxy example

Terminate TLS at Nginx. Keep the Astra API bound to loopback. For SSE, disable
proxy buffering and use a read timeout longer than the configured model turn
timeout.

~~~nginx
server {
    listen 443 ssl http2;
    server_name astra.example.com;

    ssl_certificate     /etc/letsencrypt/live/astra.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/astra.example.com/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto https;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_buffering off;
        proxy_read_timeout 180s;
        proxy_send_timeout 180s;
    }
}
~~~

The current API intentionally does not trust X-Forwarded-For for rate-limit
identity. A proxy therefore presents one peer IP for its downstream clients.
That is acceptable for the V1 single-operator deployment; do not assume
per-public-client IP rate limiting behind this proxy.

## 4. Windows local start and stop

Use a persistent PowerShell window so the child process receives the required
environment variables. Run from the repository or release directory:

~~~powershell
$env:ASTRA_CONFIG_PATH = "$PWD\config\astra.toml"
$env:ASTRA_API_TOKEN = Read-Host "Astra API token"
$env:ASTRA_OPENAI_API_KEY = Read-Host "Provider API key"
.\target\release\astra-api.exe
~~~

Stop with Ctrl+C and wait for the graceful-shutdown message before closing the
window. Avoid Stop-Process -Force or Task Manager termination except during
emergency recovery; a forced process kill may leave WAL/SHM sidecars for
SQLite to recover on its next open. For a persistent Windows service, install
Astra under a dedicated service account and use a service manager configured
to send a graceful control event; that wrapper is outside the V1 repository.

## 5. Backup and verification

Astra opens its SQLite database in WAL mode. Never back up a live installation
by copying only the .sqlite file. Committed pages may still reside in the WAL.
Use the database backup command, which asks SQLite to create a consistent
VACUUM INTO snapshot, verifies the resulting database, restricts Unix backup
file permissions to 0600, and publishes the result without overwriting an
existing file.

~~~bash
astra database verify --database-path /var/lib/astra-core/astra.sqlite
astra database backup \
  --database-path /var/lib/astra-core/astra.sqlite \
  --output /var/backups/astra-core/astra-2027-01-02T1400Z.sqlite
astra database verify --database-path /var/backups/astra-core/astra-2027-01-02T1400Z.sqlite
~~~

Windows PowerShell:

~~~powershell
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
New-Item -ItemType Directory -Force .\backups | Out-Null
.\target\release\astra-cli.exe database verify --database-path .\data\astra.sqlite
.\target\release\astra-cli.exe database backup --database-path .\data\astra.sqlite --output ".\backups\astra-$stamp.sqlite"
.\target\release\astra-cli.exe database verify --database-path ".\backups\astra-$stamp.sqlite"
~~~

The backup command does not run migrations. It is therefore the supported
pre-upgrade snapshot operation. The backup file is self-contained and does
not need its own WAL sidecar. The CLI stages output beside its destination and
publishes with a no-overwrite hard link, so keep staging and destination on a
local filesystem that supports hard links. Keep backups on a separate
protected volume or storage target; a backup on the same failing disk is not
disaster recovery.

A backup may temporarily require free disk space approximately equal to the
database size in addition to the live database. Keep sufficient headroom.

## 6. Restore and rollback

Restore is deliberately non-destructive. It refuses a backup with a non-empty
WAL sidecar and refuses to overwrite an existing destination. Restore does
not migrate the restored schema.

1. Stop Astra gracefully and wait for the process to exit.
2. Preserve the current database and any -wal/-shm sidecars together in a
   timestamped rollback directory. Do not delete the only known-good copy.
3. Verify the standalone backup.
4. Ensure the configured destination path does not exist.
5. Restore to that new path with explicit confirmation.
6. Verify the restored database and inspect the schema version.
7. Update config only if you restored to a different path, then run the
   first-run config check and start Astra.
8. The application applies supported additive schema migrations on startup.
   Run verification again and inspect logs/readiness before returning traffic.

~~~bash
astra database verify --database-path /var/backups/astra-core/astra-2027-01-02T1400Z.sqlite
astra database restore \
  --backup-path /var/backups/astra-core/astra-2027-01-02T1400Z.sqlite \
  --database-path /var/lib/astra-core/astra.sqlite \
  --confirm
astra database verify --database-path /var/lib/astra-core/astra.sqlite
~~~

~~~powershell
# Stop Astra gracefully with Ctrl+C before doing this.
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
New-Item -ItemType Directory -Force .\backups\rollback | Out-Null
Move-Item .\data\astra.sqlite ".\backups\rollback\astra-$stamp.sqlite"
foreach ($suffix in @("-wal", "-shm")) {
    $sidecar = ".\data\astra.sqlite$suffix"
    if (Test-Path $sidecar) {
        Move-Item $sidecar ".\backups\rollback\astra-$stamp.sqlite$suffix"
    }
}
.\target\release\astra-cli.exe database verify --database-path ".\backups\astra-2027-01-02T1400Z.sqlite"
.\target\release\astra-cli.exe database restore --backup-path ".\backups\astra-2027-01-02T1400Z.sqlite" --database-path .\data\astra.sqlite --confirm
.\target\release\astra-cli.exe database verify --database-path .\data\astra.sqlite
~~~

Restore to a new path only. To replace the configured database, stop Astra
gracefully, move the existing database and its sidecars together into a
timestamped rollback directory, then restore to the now-absent configured
path. Never restore over a live or open SQLite database.

## 7. Schema upgrade and rollback boundary

The current schema version is 18. The migration dispatcher explicitly handles
every prior user_version from 0 through 17 and upgrades to 18 inside a SQLite
transaction. Version 18 is accepted as current; future versions are rejected
by this binary. Startup migration is additive and transactional.

Supported upgrade sequence:

1. Stop writers if performing a planned maintenance window.
2. Run database verify on the current database.
3. Create and verify a pre-upgrade backup using database backup. This command
   does not run migration.
4. Deploy the new binary and run check-config.
5. Start Astra. It checks user_version and applies the required migration
   sequence transactionally.
6. Verify database integrity and check /ready.

Migrations are forward-only for the running binary. Do not point an older
binary at a database after it has been migrated to a newer schema. Rollback
means stop the service, preserve the upgraded database for investigation,
restore the pre-upgrade backup to a new/empty path, and run the previous
binary against that restored database. Do not try to reverse migration SQL
manually.

## 8. Data protection and recovery checks

- SQLite database and backup files are not encrypted by Astra Core.
- Protect database, WAL/SHM, config, secret, and backup directories with
  restrictive owner/group permissions or OS-level ACLs.
- Store at least one backup outside the host and test restoration periodically.
- Include conversation messages, pending turns, tool ledgers/checkpoints,
  memory, source trust/lineage, lifecycle decisions/reminders, and memory
  context snapshots in backup verification.
- Preserve backup timestamps, schema version, size, and verification output.
- A database backup does not resolve Unknown external tool executions. Follow
  the existing recovery reconciliation runbook; never replay an uncertain
  side effect automatically.
