# AWS IAM authentication for consuming services

By default every consuming service gets an Atlas user with a generated password,
and that password is part of its `MONGO_URI`. A service that runs on AWS can
authenticate with its IAM role instead (`MONGODB-AWS`), so there is no database
password to store, leak or rotate.

The option is off by default. A stack that does not set it keeps the same
resources, names and exports.

## Usage

List the consumer in the `mongodb-atlas` resource config in `server.yaml`:

```yaml
awsIamConsumers:
  orders/staging: arn:aws:iam::123456789012:role/orders-staging
```

The key is `<stack-name>/<environment>`: the client stack name as written in its
directory, and the environment it is deployed to. The value is the ARN of the
role the service's containers or functions run as. Then deploy that consumer.
The parent stack does not need to be provisioned again.

| | Password consumer (default) | Consumer in `awsIamConsumers` |
| --- | --- | --- |
| Atlas user | `<stack>`, auth database `admin` | the role ARN, auth database `$external`, `awsIamType: ROLE` |
| Roles | `dbAdmin` + `readWrite` on its database, `read` on `local` | the same |
| URI | `mongodb://user:password@host/db?...` | `mongodb://host/db?...&authSource=%24external&authMechanism=MONGODB-AWS` |
| `uses` variables | `MONGO_URI`, `MONGO_DATABASE`, `MONGO_USER`, `MONGO_PASSWORD` | `MONGO_URI`, `MONGO_DATABASE` |
| `dependencies` variables | `MONGO_DEP_<OWNER>_URI`, `_USER`, `_PASSWORD` | `MONGO_DEP_<OWNER>_URI` |
| Template values | `uri`, `dbName`, `user`, `password`, `oplogUri` | `uri`, `dbName`, `oplogUri` |

`leastPrivilegeUsers` and `oplogReaders` decide on `read` on `local` and
`oplogUri` as they do for password users. No separate `sc-oplog-<hash>` user is
created, because the role is already specific to one stack and environment.

Provision and deploy fail on a value that is not an IAM role ARN (partitions
`aws`, `aws-cn` and `aws-us-gov` are accepted), on a malformed key, and when two
consumers share a role. IAM users (`:user/`) are rejected: they need long-lived
access keys, which would replace one stored secret with another.

## What the consumer needs

- An IAM role of its own, attached to the running workload: the ECS **task**
  role, the Lambda execution role, an EC2 instance role, or web identity on EKS.
  No IAM policy for Atlas is needed on it.
- A MongoDB driver with `MONGODB-AWS` support. Some drivers need an extra
  package for it (for example `pymongo[aws]`, or
  `@aws-sdk/credential-providers` for Node.js). The driver finds the role's
  temporary credentials itself.
- To connect with the URI as given. An application that builds its own URI from
  `MONGO_USER` and `MONGO_PASSWORD`, or reads `${resource:<name>.password}`, has
  to change first: those values do not exist for it, and an unknown placeholder
  is left in place as literal text, not reported as an error.
- No `AWS_ACCESS_KEY_ID` of another identity in its environment. Drivers prefer
  it over the task role, and Atlas would then see the wrong principal.

Atlas does not allow IAM authentication while LDAP authorization is enabled.

## Moving an existing service

1. Deploy it with its password user, as today. This creates the role.
2. Take the role ARN from AWS or from the stack's outputs and add the entry.
3. Run `sc preview`. Expect one new database user, and the removal of the old
   user and its password.
4. Deploy. Pulumi deletes the old user after the service has been updated.
   Instances of the old version that are still running at that point lose
   access, so wait for the rollout in the deployment, or plan a short window.

Removing the entry and deploying again brings the password user back with a new
password.

A consumer that is not listed keeps its password, so check step 3 for a typo in
the key. The deploy also logs each consumer that is not listed while others are.

## Limits

- **One database per role and Atlas project.** Atlas identifies the user by
  project and ARN. A stack that both `uses` a cluster and has `dependencies` on
  it, or has several such dependencies, would register the same user twice. The
  user's resource name contains only the project and the role, so this fails as
  a duplicate resource instead of two grants overwriting each other. The same
  role listed in two separate cluster configs of one Atlas project is not
  detected, and Atlas rejects the second user.
- `admins`, `developers` and peer-minted scoped users still use passwords.
- `passwordVersion` has no effect on a listed consumer.
- `mongoDbDestroyDatabase` does not drop the database of a listed consumer: the
  machine that runs the destroy does not hold the service's role. It logs a
  warning with the database name.
- Role ARNs with a path (`role/team/name`) are accepted, but the Atlas
  documentation does not say how they are matched. STS session ARNs leave the
  path out. Prefer a role without one until it has been tested.

## Design note

**Where the option lives.** The user of a consuming service is created in the
consumer's own deploy, from the parent's resource config. Consumers are already
addressed there as `<stack>/<environment>` by `oplogReaders`, so the option has
the same shape. A cluster-wide switch would force all consumers to move at once.
A map from consumer to ARN also leaves no place for a password next to a role.

**The role ARN has to be configured.** The plugin cannot find it out by itself:

1. SC core runs the processors of all used resources first, and builds the
   service, including its IAM role, from their results. When the database user
   is created, the role of a new service does not exist.
2. The request the plugin receives does not carry a role.
3. Role names are not always predictable. They can contain a random suffix.

Ways to close this gap, all outside this plugin:

| Option | Trade-off |
| --- | --- |
| Create the role outside the service stack and pass it to both sides | Works once the compute plugin accepts an existing role. No first deploy with a password |
| Core creates the role before it runs the processors and adds the ARN to the request | Removes the configuration. Changes core, the protocol and the compute plugins |
| A step after the service is created that registers the database user | The service starts before its user exists and has to retry |
| Read the ARN from the consumer's previous outputs | No change to the protocol, but the first deploy still needs a password, and a replaced role breaks access until the next deploy |

The second option fits best in the long term. `awsIamConsumers` would stay as
the explicit override.
