# syncthing — ServiceBackend + ReplicationStatusProvider + StorageBackend contract

Pure-Rust plugin (**no bash/compose/provision scripts**) driven by the generic
`service.*` surface — no per-plugin tools. Runtimes: **docker,podman,lxc,vm**.
One `[[bin]]` advertises three domain backends: the `ServiceBackend` (deploy/
status of a syncthing instance), the `replication` **ReplicationStatusProvider**
and a `storage` **StorageBackend** with `list`. See orca `docs/storage-seam.md`.

## Members

A member resolves to a registered `syncthing` endpoint by its endpoint id or
name first, then by matching its `route` against the endpoints' enabled route
hosts. Each endpoint's routes give the REST URL and its `apikey` secret
(`syncthing.<endpoint>.apikey`, set by `syncthing.create --apikey`) the key.

## Replication (`ReplicationStatusProvider`)
- [x] `status(folder, members)` — one `MemberStatus` per member: folder type as
      `mode`, `connected` and `shared` against every other member's device,
      `state` (`path_missing` when Syncthing reports `folder path missing`),
      `state_since_ms` from `stateChanged`, and each pull error with its path.
      `healthy` also needs nothing pending (`needBytes`, `needTotalItems`,
      `needDeletes` all 0), no receive-only local changes, every peer complete
      in `/rest/db/completion`, an unpaused folder and no empty-sender deletion
      risk (`docs/diagnostics.md`). A member that cannot be reached or lacks the
      folder is left out and named in `detail`. Two members that resolve to one
      device fail.
- [x] `reconcile(folder, members, mode)` — adds every member's device
      (unpausing paused ones), shares the folder with every member, unpauses it
      and sets each member's folder type from the mode. A member that must start
      sending (promoted from `receiveonly`, paused, or not yet shared with every
      member) is first set `receiveonly`; it is promoted only when its status has
      no problems, so a stale or emptied folder pulls instead of propagating
      deletions. Until then `detail` says it is held and reconcile is re-run.
      `receiveencrypted` folders are never changed. A failure on one member does
      not stop the others; the call then errors naming what changed.
- [x] `repair(folder, members, action)` — `rescan` scans the folder on every
      member; `clear_errors` restarts the folder on members with pull errors and
      a present path; `recreate_path` restarts a path-missing folder as
      `receiveonly` so the new empty folder only pulls, and reconcile restores
      the declared mode once it is in sync.

## Shares (`StorageBackend::list_shares`)
- [x] One `folder` share per folder id across every registered endpoint:
      `members` are the device names it is shared with, `path` is set when every
      holder uses the same path, `access` is `read_write` / `read_only` when
      every holder is `sendreceive` / `receiveonly`, `health` is `degraded` when
      a holder is not idle and clean and `unknown` when an endpoint did not answer.

## Transport security

The endpoint's API key grants full control of the Syncthing node, so it is
only sent over `https` routes. A keyed call against an `http` route is refused
before any request carrying the key is made, with an error naming the endpoint.
To fix: enable Syncthing GUI TLS (`gui.tls=true`) and set `insecure` on the
endpoint for its self-signed cert, or opt in to plaintext with
`allow_plaintext` (default `false`).

## Per-plugin code (the only work this repo owns)
- [x] `provider` / `runtimes` / `default_port` / `capabilities` / `data_paths` — declarative descriptor
- [ ] `workload_spec(runtime)` — *what* to run; `deploy_target` renders it to a container / LXC / VM
- [ ] `configure` — apply syncthing config via its upstream API
- [ ] `status` — health + rich diagnostics returned in the typed `ServiceStatus.info`

> Declarative descriptor is implemented and the plugin **registers + loads live**
> in orca today (`service.list` shows it). `workload_spec`/`configure`/`status`
> are being filled in per plugin.

## Provided generically by orca (NO code here)
- `deploy` — `service.deploy` → `deploy_target.launch(WorkloadSpec)`
- `backup` / `restore` — pluggable `BackupMethod` (tar; **PBS** for Proxmox guests)
- single `service.*` tool surface, exposed over CLI / REST / MCP
