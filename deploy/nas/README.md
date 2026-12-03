# The backup host

Where galata-datawatch's backups live (`add-state-backup`): an always-on NAS
on the tailnet, running Docker, with a Btrfs volume. Two services run here:

- **rest-server**, restic's REST server, started `--append-only`: this Mac
  adds snapshots to its repositories and can delete or overwrite none.
- **galata-backup**, the live copy of the broker's authoritative state (the
  algo records, the strategy overrides, the watchlist, the algo change log),
  each change written within a minute.

Nothing here can read a backup: the repositories are encrypted on the Mac,
and their password lives in the Mac's vault and the owner's recovery kit.

## 1. Two backup shares, never mounted

The backups live in two shares of their own on one Btrfs volume, apart from
anything a Mac mounts (your home share, the research data):

```text
share: galata-backup       NO SMB, AFP or NFS export; owned by sercan
  restic/                  rest-server's logins and the galata-records repository
  state/                   galata-backup's live copy
share: marketdata-backup   NO SMB, AFP or NFS export; owned by sercan
  galata-market/           the galata-market repository (the archive)
```

Whatever a Mac mounts over SMB it can delete. Both shares are reached from
the Mac only through rest-server's append-only API. **Not a folder in a
home share**: a home share is mounted by its owner's Macs, so a backup
there can be deleted from them.

1. Create the shares `galata-backup` and `marketdata-backup`. In the NAS's
   file-service settings, export them over **none** of SMB, AFP or NFS.
2. Create `galata-backup/restic/`, `galata-backup/state/` and
   `marketdata-backup/galata-market/`, each owned by `sercan`, mode 700. Both
   containers run as `sercan`; note its UID and GID (`id sercan`).
3. Schedule Btrfs snapshots of both shares daily, kept 30 days. Nothing
   prunes the repositories themselves: every backup is kept, and each
   repository's size is in its status on the Mac.

## 2. Tailscale and the tailnet rules

Install Tailscale from the NAS's app centre and join the tailnet. In the
tailnet's access rules:

- the NAS may reach the galata Mac on **4222** (the broker) alone;
- the galata Mac may reach the NAS on **8100** (rest-server; 8000 and 8001
  are ADM's own web page) and, for the research data, SMB.

## 3. The images

rest-server is pulled by its pinned digest. galata-backup is built on the
Mac, for this NAS's platform, and carried over:

```sh
# on the Mac
scripts/build-images.sh backup
container image save galata-backup:latest -o build/galata-backup.tar
# on the NAS
docker load -i galata-backup.tar
```

## 4. The secrets and the `.env`

Beside `compose.yaml` on the NAS, owner-only:

- `backup_bus_password`: the `backup` identity's broker password,
  `GALATA_BROKER_PASSWORD_BACKUP` in the Mac's vault, owned by `sercan`,
  mode 400 (compose hands a file secret over as the file itself, so its
  owner is who can read it). galata-backup reads it with `--password-file`,
  never from its environment. It can only read the
  algo records, the overrides and the watchlist: no address, key or amount.
- `.env`:

  ```sh
  BACKUP_SHARE=/volume1/galata-backup
  MARKETDATA_BACKUP_SHARE=/volume1/marketdata-backup
  NAS_TAILNET_ADDRESS=100.x.y.z          # the NAS's tailnet address
  GALATA_BROKER_HOST=<the galata Mac's tailnet name>
  NAS_UID=…  NAS_GID=…                   # sercan's, from `id sercan`
  ```

Then `docker compose up -d`, and give rest-server one login per backup job:

```sh
docker compose exec rest-server create_user records
docker compose exec rest-server create_user market
```

Those two passwords go into the Mac's vault (`GALATA_BACKUP_REST_RECORDS`,
`GALATA_BACKUP_REST_MARKET`), never into the repository.

## 5. Checking it

- `docker compose logs galata-backup` says it is copying; `state/` fills with
  `kv_algos.jsonl`, `kv_strategies.jsonl`, `kv_watchlist.jsonl`,
  `algo_changes.jsonl` and `kv_exec.jsonl`.
- From the Mac, a `restic forget` against either repository is refused: the
  server is append-only.
- galata-markets' `/v1/health` reads how far the copy is from the broker, and
  says so when it falls behind.

## 6. Stopping and starting again

`sudo docker compose stop` stops both. To start them again, recreate them:

```sh
sudo docker compose up -d --force-recreate
sudo docker port deploy-rest-server-1     # 8000/tcp -> <the NAS's tailnet address>:8100
```

Not `docker compose start`: on 2026-12-03 it brought galata-backup back but
left rest-server with no published port, so nothing answered on 8100 until
it was recreated. Recreating changes nothing kept: the repositories, the
logins and the live copy are on the shares. From the Mac, rest-server
answers `401` to an unauthenticated request when it is up:

```sh
curl -s -o /dev/null -w '%{http_code}\n' http://<the NAS's tailnet address>:8100/
```
