# sc-plugin-mongodb

The MongoDB Atlas plugin for Simple Container. Extracted from
`pkg/clouds/{mongodb,pulumi/mongodb}` in `simple-container-com/api` per
Phase 3+ of the plugin-architecture roadmap.

Operators who deploy a `type: mongodb-atlas` resource in a parent stack
need this plugin loaded; see the
[Upgrading to Plugins](https://github.com/simple-container-com/api/blob/main/docs/docs/guides/upgrading-to-plugins.md)
guide — SC's parse-time fool-protection auto-resolves the latest release
unless an operator pins a specific version via `plugins.mongodb.source.version`.

## Shipped scope (v1)

- Atlas Provider (`mongodbatlas:index/provider:Provider`).
- Cluster provisioning — project + cluster + optional backup schedule +
  ProjectIpAccessList for `networkConfig.allowCidrs` /
  `networkConfig.allowAllIps`.
- Adopt an existing Atlas cluster via `adopt: true` + `clusterName`.
- ClusterComputeProcessor — a dependent compose/k3s stack picks up
  `MONGO_URI`, cluster id, project id as env vars + template extensions.
- PreDestroy — reads `cloudExtras.mongoDbDestroyDatabase` off the
  deploying stack's client descriptor and drops per-service databases
  enumerated from stack outputs.

## Atlas resource names

Omitting `namingStrategyVersion` preserves SC 2025.12.6's built-in provider
names. The project name is `<stack>--<resource>--<env>` (using `parentEnv` when
present). Cluster names use `TrimStringMiddle(projectName, 21, "--")`: names
longer than 21 characters become the first 10 characters, `--`, and the last
10 characters. Keep the resulting hyphens exactly as generated. For example,
`myexample-co--mongodb--prod` becomes `myexample---godb--prod`.

Pulumi logical names append `-cluster`, `-<username>-user`, `-ip-access-list`,
or `-backups-schedule` to that cluster name. The Atlas cluster name uses the
same prefix; database usernames remain the configured usernames.

Hash-based naming is available with an explicit `namingStrategyVersion: 2`
for new stacks. Stacks already provisioned with the plugin's former hash-based
default must set `namingStrategyVersion: 2` to retain those names. Changing
the version on an existing stack changes resource identities and can cause
deletion and recreation. Explicit custom cluster names retain their existing
behavior. Consumers can still read legacy, hash-based, and custom parent exports.

## Deferred (follow-up)

- **PrivateLink** + AWS VPC endpoint + MongoDB private link endpoint
  service. The in-tree driver reached into pulumi-aws for SecurityGroup
  + VpcEndpoint; porting that into this plugin would re-import ~200 MB
  of AWS SDK and defeat the extraction. Lands via the Phase 1e PeerInvoke
  pattern once sc-plugin-aws exists:
  sc-plugin-mongodb will `PeerInvoke` into sc-plugin-aws's `Provision`
  for the AWS SecurityGroup + VpcEndpoint resources.

## Repo layout

```
sc-plugin-mongodb/
├── api/                        ← config tier. Own Go module; SC core imports it.
│   ├── init.go                 ← RegisterProviderConfig + RegisterPluginRequirement
│   └── mongodb.go              ← AtlasConfig + nested shapes (backup, networkConfig)
│
├── plugin/                     ← provisioning tier. The go-plugin binary.
│   ├── cmd/sc-plugin-mongodb/
│   │   ├── main.go             ← Schema + per-RPC wiring
│   │   └── collector.go        ← ComputeContextCollector adapter for ComputeProcess v2
│   └── internal/
│       ├── provider.go         ← Atlas Provider
│       ├── cluster.go          ← Cluster + AllowCidrs/AllowAllIps + db users (strips PrivateLink)
│       ├── adopt_cluster.go    ← sdk.Import flow for existing clusters
│       ├── compute_proc.go     ← ClusterComputeProcessor
│       ├── pre_destroy.go      ← DropDatabaseHook (lifted verbatim)
│       ├── pre_destroy_plugin.go ← v2 PreDestroyRequest unwrapper → DropDatabaseHook
│       ├── drop_db.go          ← mongo-driver DB drop
│       └── util.go             ← MongoURI user+password helpers
│
└── .github/workflows/release.yml ← CalVer, three-platform build, OOM-safe pins
```

## Prior art

Lifted from `simple-container-com/sc-plugin-echo` (the template every
plugin clones from). See the authoring guide at
`api/docs/docs/guides/plugin-authoring.md` for the walkthrough.

## Network access

**A cluster is not reachable from the internet unless its `server.yaml` asks for
it.** That is a change: `networkConfig` used to be optional in the sense that
leaving it out meant *allow the world* — a cluster became reachable from every
address on the internet without anybody choosing it. A default is not a decision
anybody remembers making, and credential theft turns a publicly reachable
cluster into a read of its contents.

Public access is still available, and it has to be typed out:

```yaml
networkConfig:
  allowAllIps: true # every address on the internet; warned about on every provision
```

The recommended shape names the addresses instead:

```yaml
networkConfig:
  allowCidrs: [203.0.113.10/32] # actual application/NAT egress IPs
```

`allowCidrs` is honoured as written — the plugin never narrows or rewrites an
entry, because that renames the Pulumi resource and so deletes and recreates a
live access-list entry. It does warn when the list reaches the public posture
through the narrow field: an entry with a `/0` prefix (`ALLOW-ALL CIDR`), and a
set that contains no such entry but together covers every address of a family,
such as `[0.0.0.0/1, 128.0.0.0/1]` (`ALLOW-ALL CIDR SET`). A value with
whitespace around it is flagged too (`PADDED CIDR`): it is sent to Atlas as
written, which Atlas may reject.

### Upgrading an existing cluster

A cluster provisioned before this change **has** a `0.0.0.0/0` access-list entry
named `<cluster>-ip-access-list`. This program no longer declares it, so the next
`sc provision` of a stack with no `networkConfig` plans to **delete** it — and
what happens then depends on which release last provisioned the stack:

| The entry was created by | What the next provision does |
| --- | --- |
| `v2026.11.13-815dda7` or later | Pulumi refuses to delete a protected resource and **fails the update**. The cluster stays reachable and you choose. |
| any earlier release | The entry is in state **without** `protect`. Nothing stops the delete: the provision **succeeds** and every client not covered by another entry loses access. |

`protect` arrived with the closed-by-default change itself, so a stack that has
not been provisioned since is in the second row. **Decide before you provision**;
the plugin cannot read its own Pulumi state during a provision, so its warning
names both outcomes rather than promising the stop.

| You want | Do this |
| --- | --- |
| the cluster closed | `pulumi state unprotect` the `<cluster>-ip-access-list` resource if it is protected, then provision again. The entry is **project-wide** — see below. |
| it reachable from anywhere | set `networkConfig.allowAllIps: true` — same resource name, same CIDR, so it is re-declared in place and nothing is deleted |
| it reachable from known addresses | set `networkConfig.allowCidrs: [...]` **and** unprotect the old entry: the new entries are named per-CIDR and do not replace it |
| closed, on the record, no warning | set `networkConfig.allowAllIps: false` |

Atlas access-list entries are **project-level, not per-cluster**. Two stacks
sharing an Atlas project both own the same entry, so unprotecting and deleting
it cuts off every other cluster in that project too, not just this one — worth
checking before following the first row. The `protect` flag exists because of
exactly that: a sibling stack's `sc destroy` severed a live cluster's allow-all
entry in 2026-11.

Going the other way — from an allow-all CIDR in `allowCidrs` to
`allowAllIps: true` — is **not** a one-provision edit. The per-CIDR entry and
`<cluster>-ip-access-list` carry the same Atlas project and the same CIDR, and
the provider deletes an entry by project and CIDR, so the delete of the old one
can take the entry just created. Either drop the allow-all entry, provision
(closed in between), then set `allowAllIps: true` and provision again; or rename
the existing resource in Pulumi state to `<cluster>-ip-access-list` first.

PrivateLink's existing unsupported status is unchanged.

## License

MIT. See [LICENSE](LICENSE).

## Optional Atlas hardening (S-04)

Upgrading with unchanged config preserves the original behavior for everything
except network access, covered above. Generated service users keep their
names, passwords, `dbAdmin`/`readWrite` on their database, `read` on `local`, and
the `oplogUri` template key.

The following explicit opt-in is **recommended for new stacks**. Set it in
the `mongodb-atlas` resource config in `server.yaml`:

```yaml
leastPrivilegeUsers: true
networkConfig:
  allowCidrs: [203.0.113.10/32] # actual application/NAT egress IPs
oplogReaders:
  - meeting-app/staging
```

| Flag | Opt-in behavior |
| --- | --- |
| `disableDefaultPublicAccess` | **Deprecated, now a no-op.** It used to stop the implicit open access-list entry being created when `networkConfig` was absent; that entry is no longer created at all. The field still decodes, so a `server.yaml` that sets it keeps working — the plugin logs that it can be removed. |
| `leastPrivilegeUsers` | Removes `read@local` and `oplogUri` from ordinary users. Only consumers explicitly listed in `oplogReaders` receive oplog credentials and the template key. |

Enabling `leastPrivilegeUsers` on an existing stack is an intentional migration.

With `leastPrivilegeUsers: true`, each `oplogReaders` entry must match exactly
`stack-name/consuming-environment` for both `uses` and `dependencies`. Wildcards
and bare names grant nothing. An allowed reader gets a separate environment
specific `sc-oplog-<hash>` principal, and MONGO_USER/PASSWORD/URI and template
values switch together. The legacy user and its cleanup export remain, with
reduced roles. Oplog access exposes writes from every database in the cluster;
use a dedicated cluster when that trust boundary is required. Remove the reader
and redeploy that consuming stack to revoke its separate principal. With the
flag omitted, `oplogReaders` does not alter legacy usernames or permissions.

Structured config crosses older scalar-only plugin transports through the JSON
fallback emitted by this plugin's `/api` module. Upgrade both the config module
used by SC and the plugin binary to use CIDR and reader lists reliably. The
legacy missing-network default requires no nested-map transport or JSON payload.

## Rotating database passwords

Atlas never returns a user's password, so Pulumi state is the only copy and
rotating it in the Atlas console is pointless — the next consumer deploy PATCHes
the stored value back. `passwordVersion` is the supported lever, mirroring
`s3-bucket.accessKeyVersion` in sc-plugin-aws:

```yaml
passwordVersion: 2 # was unset; bump by one per rotation
```

Unset and `1` keep the historical resource name `<projectId>-<username>-password`,
so existing stacks are byte-identical and never rotate by accident. `N >= 2` names
it `<projectId>-<username>-password-v<N>`, so one update generates the new
password, PATCHes the user in place — it is never deleted, and keeps its roles and
scopes — and deletes the old password resource. Review it in `sc preview` first.

It covers admins, developers and the per-consumer service users behind
`MONGO_USER`/`MONGO_PASSWORD`/`MONGO_URI`, including the derived
`sc-oplog-<hash>` principal. It does **not** cover peer-invoke-minted scoped
users, whose lever is `scopedUserPasswordSalt`.

**Rotation is staged, not atomic, and consumers break in between.** Export names
are unchanged, so each consumer converges on its own next deploy:

1. Bump `passwordVersion` in the parent's `server.yaml` and `sc provision` the
   parent. Admin and developer passwords rotate now.
2. `sc deploy` each consuming stack. That stack's service user rotates on its own
   deploy and authenticates with the old password until then.

Redeploy consumers deliberately rather than leaving the fleet half-rotated, and
do not bump the number for a service you cannot currently deploy.

