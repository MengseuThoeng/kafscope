# Kafscope

Kafscope — a UI for Apache Kafka. Open source, one small binary, and built to be fast, clean and pleasant to use.

[![CI](https://github.com/MengseuThoeng/kafscope/actions/workflows/ci.yml/badge.svg)](https://github.com/MengseuThoeng/kafscope/actions/workflows/ci.yml)

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/messages-dark.webp"><img src="docs/screenshots/messages-light.webp" alt="Browsing the messages of a topic, with one opened to show its key, JSON value and headers"></picture>

| See who falls behind, and since when | Find out why a message failed, and send it back |
|---|---|
| <picture><source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/lag-dark.webp"><img src="docs/screenshots/lag-light.webp" alt="A consumer group with a chart of its lag and the lag of each partition"></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/dead-letter-dark.webp"><img src="docs/screenshots/dead-letter-light.webp" alt="A dead letter with the error, the exception and where the message came from"></picture> |
| **Read why a connector failed, and restart it** | **Compare the versions of a schema** |
| <picture><source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/connect-dark.webp"><img src="docs/screenshots/connect-light.webp" alt="A failed connector with the reason in plain words"></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/schema-dark.webp"><img src="docs/screenshots/schema-light.webp" alt="Two versions of an Avro schema, with the added lines marked"></picture> |

## What it does

- **Clusters**: connect with SASL and TLS, test a connection step by step with errors that say what to fix, mark clusters read-only, and give production its own color.
- **Brokers**: health, the controller, disk use, and partitions that are offline or out of sync.
- **Topics**: search, create, change settings, add partitions, purge and delete.
- **Messages**: browse by time or offset, search the text or by field, export to JSON or CSV, read JSON with exact 64-bit numbers, and watch new messages arrive live.
- **Row changes**: messages from Debezium show what was inserted, updated or deleted, with each field before and after.
- **Schema Registry**: read, search and export Avro, Protobuf and JSON Schema messages as JSON. See the versions of a schema, compare them, and add new ones after a compatibility check.
- **Dead letters**: see why messages failed, and send them back to their topic after a preview.
- **Kafka Connect**: create and edit connectors such as Debezium in a form that knows their settings, read why one failed, and restart, pause or stop it.
- **Consumer groups**: lag by partition, members, and resetting offsets with a preview of every change.
- **Share groups**: the same for the groups that work like a queue, with their settings in plain words and the messages they gave up on.
- **ACLs**: see who may read or write a topic, and give an application the permissions it needs after a review of what changes.
- **Lag history and alerts**: a chart of how far behind each group is, and a message in Slack, Discord or your own service when it is too far behind.
- **Send messages** with a key, headers and a chosen partition, or copy an existing message into a new one.
- **Login and roles**: give each person an account as viewer, editor or admin, with another role on single clusters if you like, and see who changed what in the audit log.
- **Single sign-on** with Google, Microsoft, Keycloak or any other OpenID Connect provider, with roles from their groups.

Everything is keyboard friendly: `/` searches, `g` then a letter changes page.

Safety is built into the server, not only the UI:

- Deleting a topic, purging it, deleting a group, a connector or a schema, and resetting offsets all need the name typed out.
- Read-only clusters refuse every change.
- Every scan of a topic has limits, and browsing never joins a consumer group.

## Install

### Docker

```
docker run -d --name kafscope -p 127.0.0.1:8080:8080 -v kafscope-data:/data \
  -e KAFSCOPE_CLUSTERS_0_NAME=Production \
  -e KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092 \
  ghcr.io/mengseuthoeng/kafscope:latest
```

Open http://localhost:8080. The image runs on amd64 and arm64, as a user without root, and has a health check. Tags are `latest`, a version such as `0.1.0`, or `0.1` for its latest patch.

The clusters are optional: you can also add them in the UI.

### Binary

Download the archive for your system from [Releases](https://github.com/MengseuThoeng/kafscope/releases), unpack it and run `kafscope`. It serves the UI on http://localhost:8080 and keeps its data in your user config folder. `checksums.txt` lists the SHA-256 of each archive.

The binaries are not signed yet. On macOS, run `xattr -d com.apple.quarantine kafscope` once. On Windows, choose **More info** and then **Run anyway** in SmartScreen.

### Try it with a sample Kafka

You need Docker and this repository.

```
docker compose up --build
```

Open http://localhost:8080. This also starts a local Kafka with sample topics (`orders`, `payments`, `user-profiles`, `app-logs`, `shipments` in Avro, and `payments.DLT` with failed messages), a Schema Registry, Kafka Connect with a few connectors (one of them fails on purpose), a PostgreSQL database to [try Debezium with](#try-debezium), and a consumer group with some lag, already connected to Kafscope as "Local".

| Connecting from | Kafka address | Schema Registry | Kafka Connect |
|---|---|---|---|
| A container in this compose network | `kafka:9092` | `http://schema-registry:8081` | `http://connect:8083` |
| Your computer | `localhost:29092` | `http://localhost:28081` | `http://localhost:28083` |

Stop it with `docker compose down`. Add `-v` to also delete the Kafka data, the sample database and your saved clusters.

## Search by field

In the **Where** box of a topic's messages, write conditions and join them with `and`:

| Example | Finds messages where |
|---|---|
| `status = paid` | the JSON value has this `status`. Capital letters matter |
| `customer.id = 7 and total > 100` | both are true, with fields inside other fields |
| `items.sku = book` | any entry of the list matches. `items.0.sku` is only the first |
| `key = order-5`, `key.id = 5` | the key, or a field of a JSON key, matches |
| `headers.source contains web` | the header contains this text. `contains` ignores capital letters |
| `value = null` | there is no value |
| `name = "Tom and Jerry"` | the value has `and` in it, so it needs quotes |
| `"order.id" = 3`, `value.key = a` | the field has a dot in its name, or is called `key`, `value` or `headers` |

You can compare with `=`, `!=`, `>`, `>=`, `<`, `<=` and `contains`. Only messages that have the field are found, also with `!=`.

## Avro, Protobuf and JSON Schema

Add the address of a Schema Registry to a cluster, and messages written with a schema show up as JSON. It works with registries that have Confluent's API, such as Confluent, Karapace and Apicurio (with `/apis/ccompat/v7` in the address).

- Search, conditions on fields, live messages and exports all use the readable form. Protobuf fields have the names from the `.proto` file.
- **Show original** in the message panel shows the bytes as they were sent, and copying a message keeps them exactly.
- Kafscope can't send new messages in Avro or Protobuf yet.
- The registry uses the TLS settings of the cluster, and public certificates work too.

### Manage schemas

The **Schemas** page lists what is in the registry. Open a schema to see its versions and to compare two of them. Editors can also:

- **Add a version.** Kafscope first asks the registry whether it fits the earlier versions, and shows what would break. With a rule about all versions, it compares with the latest 100.
- **Change the compatibility rule**, for one schema or the default for all. The default also counts for other applications that use this registry.
- **Delete** a version or a whole schema. The registry only marks it as deleted, so messages written with it stay readable. Kafscope never deletes schemas for good.

## Dead letters

When an application can't process a message, it often moves it to another topic, the dead letter queue. Browse that topic, and Kafscope shows the error of each message, read from its headers. It knows the headers of Spring Kafka, Spring Cloud Stream, Kafka Connect, Kafka Streams, Quarkus and Kafka's own share groups.

Once the cause is fixed, select the messages and choose **Send back**:

- A preview shows where they go, and which ones can't be sent and why.
- Each goes to the topic it came from, and to the same partition if that is known. You can also choose another topic, for example if the headers don't name one.
- Key, value and headers stay exactly the same, only the headers about the failure are removed. The messages get a new time.
- The messages also stay in the dead letter topic, because Kafka can't remove single messages. Kafscope marks the ones it sent only until you leave the page, so take care not to send them twice.

You can send back up to 1,000 messages at once.

## Lag history and alerts

Kafscope reads the lag of all consumer groups once a minute while it runs, also when nobody has it open. The page of a group shows it as a chart.

- Each minute is kept for a day, and the highest value of every ten minutes for a week. `KAFSCOPE_LAG_DAYS` changes the week, and 0 turns off recording and alerts.
- A gap in the chart means that the lag was unknown, for example because Kafka or Kafscope was down.
- With more than 5,000 groups and topics in a cluster, some of them get no history. Alerts still cover all groups.

Under **Alerts**, set how many messages a group may be behind, and for how long. `*` in the group name stands for any text, so `billing-*` covers several groups and `*` covers all.

An admin can have alerts sent to a webhook, when they start and when they end. It works with Slack, Mattermost, Google Chat and Discord, or sends JSON to your own service:

```json
{
  "source": "kafscope",
  "text": "Alert: billing on Production is 12,345 messages behind. The limit is 1,000 for 5 minutes.",
  "alerts": [
    {
      "status": "firing",
      "cluster": "Production",
      "group": "billing",
      "lag": 12345,
      "peak": 12345,
      "limit": 1000,
      "minutes": 5,
      "startedAt": "2026-12-25T10:00:00Z",
      "endedAt": null
    }
  ]
}
```

`status` is `firing` or `resolved`. If the webhook can't be reached, Kafscope tries again every minute for an hour. It can't tell you when it is down itself, or when it can't reach Kafka: the Alerts page shows the second, but sends no message.

## Kafka Connect

Add the address of a Kafka Connect worker to a cluster, and its connectors show up under **Connect**. A cluster can have several, and one that is down does not hide the others.

- A failed connector or task shows the cause first, with the whole stack trace below it.
- **Restart failed** restarts only what has failed, and tells you if it failed again. Resume, pause, stop and restart work too, and single tasks can be restarted.
- Settings that look like secrets, such as passwords and keys, never leave the server. Kafscope goes by the name of the setting and finds passwords in addresses. A connector can still print a secret in its own error message, so use Kafka Connect's `${file:...}` references for them.
- **New connector** lists what your Kafka Connect has installed, and shows the settings that the chosen class needs, with their descriptions. **Paste JSON** fills in the form from the documentation of a connector.
- **Check settings** lets Kafka Connect try them without saving. Many connectors also log in to their database for that. What is wrong shows at the setting.
- When you edit a connector, hidden settings keep their value unless you type a new one. If you change where it connects to, you have to type its passwords again.
- Deleting a connector keeps its topics. A Debezium connector for PostgreSQL also leaves its replication slot in the database, which then keeps old logs until you drop the slot.
- Kafka Connect uses the TLS settings of the cluster, and public certificates work too. Stopping needs Kafka 3.5 or newer.

### Try Debezium

The sample setup has a PostgreSQL database with a table `customers`, and the Debezium connector. Under **Connect**, choose **New connector**, then **Paste JSON**:

```json
{
  "name": "shop-customers",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.user": "shop",
    "database.password": "sample",
    "database.dbname": "shop",
    "plugin.name": "pgoutput",
    "topic.prefix": "shop",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false"
  }
}
```

Create it, and the rows show up in the topic `shop.public.customers`. Open **Live** there, change a row, and watch the change arrive:

```
docker compose exec postgres psql -U shop -c "UPDATE customers SET city = 'Kep' WHERE id = 1"
```

The message shows the city before and after. For that, PostgreSQL has to send the old values too: the sample table is set to `REPLICA IDENTITY FULL`. Without it, Kafscope only shows the new row.

## Share groups

Since Kafka 4.2, the consumers of a share group can take messages from the same partition, like workers on one queue. They are on the **Consumers** page, marked as share groups, and have lag history and alerts too.

- **Lag** counts the messages that are not done, also those that a consumer is working on.
- **Settings** has what Kafka does with a message: how long a consumer may take, how many tries it gets and where it goes after that. A new share group only gets new messages. Set `share.auto.offset.reset` to `earliest` for the ones that are there already.
- **Reset offsets** brings back every message from the new offset on, also those that are done.

Kafka can move messages that a share group gives up on to another topic, set with `errors.deadletterqueue.topic.name`. Kafka takes any name there but drops the messages if the topic is not ready, so Kafscope checks it first. It also leaves out the content unless `errors.deadletterqueue.copy.record.enable` is `true`, and without it a message can't be sent back.

If the consumers of a share group get no partitions on a small cluster, set `share.coordinator.state.topic.replication.factor` and `share.coordinator.state.topic.min.isr` on the brokers. By default Kafka needs 3 brokers for them.

## ACLs

ACLs are Kafka's own permissions: which application may read or write which topic. They have nothing to do with the [accounts in Kafscope](#login-roles-and-the-audit-log). The **ACLs** page lists them, and topics and consumer groups have an **ACLs** tab with every rule that counts for them, also rules for all topics or for the start of a name.

Admins can add and remove permissions. For an application that reads or sends messages, enter its user and topic, and Kafscope picks the operations. Before anything changes, a review shows the rules and warns, for example if they shut out everyone else.

- The cluster needs an authorizer (`authorizer.class.name`). Without one, Kafka lets everyone do everything, and the page says so.
- The Kafka user of the connection needs `Describe` on the cluster to list ACLs and `Alter` to change them.
- Super users are set on the brokers, so they are not in the list.

## Login, roles and the audit log

Login is off at first, and everyone who can open Kafscope can do everything. Turn it on with **Set up login** in the menu at the top of the sidebar. That creates the first admin, who then adds the others under **Users**.

| Role | Can |
|---|---|
| No access | See nothing of the cluster, not even its name |
| Viewer | See everything in the cluster, including messages, and export them |
| Editor | Also send messages, and change topics, consumer groups, schemas, connectors and alerts |
| Admin | Also change ACLs, manage cluster connections, users and notifications, and read the audit log |

The server checks the role on every request. A read-only cluster refuses changes from everyone, also from admins.

A user can have another role on single clusters, for example editor on staging and viewer on production. Set this on the **Users** page. The user's main role counts for all other clusters, also for those that you add later. If someone should only see a few clusters, make **No access** their main role and give them a role on those few. Admins always manage everything.

The roles belong to the cluster in Kafscope. If you rename one that is [set by environment variables](#connect-your-own-clusters), it counts as a new cluster, and the main role applies to it until you set the others again.

To have login on from the first start, set `KAFSCOPE_ADMIN_USERNAME` and `KAFSCOPE_ADMIN_PASSWORD`. They create the first admin and are ignored once there is a user.

To let people use their company account instead, see [Single sign-on](#single-sign-on).

If nobody can sign in anymore, give a user a new password from the command line. It is printed once:

```
docker exec kafscope /kafscope -reset-password ann
```

The **audit log** has every change made with Kafscope, and also exports, sign-ins and wrong passwords: who, when, on which cluster, and whether it worked. It never contains messages or passwords. It also works while login is off, but then without names. Entries are kept for a year, or as long as `KAFSCOPE_AUDIT_DAYS` says, and also go to the server's log output.

## Connect your own clusters

Choose **Add cluster** in the cluster menu, or define clusters with environment variables. Those can't be edited in the UI.

```yaml
environment:
  KAFSCOPE_CLUSTERS_0_NAME: Production
  KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092
  KAFSCOPE_CLUSTERS_0_READ_ONLY: "true"
  KAFSCOPE_CLUSTERS_0_COLOR: red
```

Each cluster takes these, after `KAFSCOPE_CLUSTERS_<number>_`:

| Variable | Meaning |
|---|---|
| `NAME`, `BOOTSTRAP_SERVERS` | Required |
| `READ_ONLY` | `true` refuses every change |
| `COLOR` | `red`, `orange`, `green`, `blue` or `purple`, to tell clusters apart |
| `SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `SASL_USERNAME`, `SASL_PASSWORD` | Login |
| `TLS_ENABLED`, `TLS_SKIP_VERIFY` | `true` or `false` |
| `TLS_CA_FILE`, `TLS_CERT_FILE`, `TLS_KEY_FILE` | Paths to PEM files |
| `SCHEMA_REGISTRY_URL` | Such as `http://schema-registry:8081` |
| `SCHEMA_REGISTRY_USERNAME`, `SCHEMA_REGISTRY_PASSWORD` | Login for the registry, if it needs one |
| `CONNECT_0_URL` | A Kafka Connect worker, such as `http://connect:8083`. Use `CONNECT_1_URL` for the next one, up to 19 |
| `CONNECT_0_NAME` | Tells several apart. Left out, it is the host name |
| `CONNECT_0_USERNAME`, `CONNECT_0_PASSWORD` | Login for this Kafka Connect, if it needs one |

If Kafscope runs in Docker and Kafka runs on your computer, use `host.docker.internal` instead of `localhost`. The broker's `advertised.listeners` must also be an address the container can reach.

## Security

Until you [set up login](#login-roles-and-the-audit-log), anyone who can open Kafscope can use it, so the examples here only publish it on `127.0.0.1`. To share it with a team:

1. Turn on login first, while only you can reach it.
2. Put it behind a proxy with HTTPS that sets `X-Forwarded-Proto`, because Kafscope itself only speaks HTTP. Without HTTPS, passwords can be read on the way.
3. Add the host name to `KAFSCOPE_ALLOWED_HOSTS`, and mark production clusters read-only.

To report a security problem, see [SECURITY.md](SECURITY.md).

Saved passwords and private keys are encrypted. The key is `secret.key` in the data folder, next to the database, so anyone who can copy that whole folder can decrypt them. Set `KAFSCOPE_SECRET_KEY` to keep the key somewhere else. If the key is lost, saved clusters can't be read.

The API only answers to `localhost` and IP addresses, which stops other websites from reaching it through your browser. Add your own host name to `KAFSCOPE_ALLOWED_HOSTS` if you use one.

## Single sign-on

People can sign in with their company account through OpenID Connect. Register Kafscope with your provider as a web application, with this redirect address:

```
https://kafscope.example.com/api/v1/session/sso/callback
```

Then start Kafscope with these settings. Login is on from then, also without any users.

```
KAFSCOPE_URL=https://kafscope.example.com
KAFSCOPE_OIDC_NAME=Keycloak
KAFSCOPE_OIDC_ISSUER=https://login.example.com/realms/main
KAFSCOPE_OIDC_CLIENT_ID=kafscope
KAFSCOPE_OIDC_CLIENT_SECRET=...
KAFSCOPE_OIDC_ADMIN_GROUPS=platform
KAFSCOPE_OIDC_EDITOR_GROUPS=backend,data
KAFSCOPE_OIDC_VIEWER_GROUPS=support
```

**With groups**, the provider decides about the main role each time someone signs in. The highest role counts, and people in none of the groups get `KAFSCOPE_OIDC_DEFAULT_ROLE`, which is no access unless you change it. Admins can still give someone a role on single clusters.

**Without groups**, new people start with the default role and an admin gives them another one under **Users**. For the first admin, also set `KAFSCOPE_ADMIN_USERNAME` and `KAFSCOPE_ADMIN_PASSWORD`.

| Provider | Issuer | Good to know |
|---|---|---|
| Keycloak | `https://<host>/realms/<realm>` | Add a *Group Membership* mapper with the claim name `groups` to the client. For roles instead of groups, set `KAFSCOPE_OIDC_GROUPS_CLAIM`, for example to `realm_access.roles`, and add them to the ID token. |
| Microsoft Entra ID | `https://login.microsoftonline.com/<tenant ID>/v2.0` | Use app roles with `KAFSCOPE_OIDC_GROUPS_CLAIM=roles`, or add the groups claim and use the IDs of the groups. Microsoft [leaves groups out](https://learn.microsoft.com/en-us/security/zero-trust/develop/configure-tokens-group-claims-app-roles) for people in more than 200, so choose *Groups assigned to the application*. Leave `KAFSCOPE_OIDC_EMAIL_DOMAINS` out, because Microsoft doesn't say whether an address is verified. |
| Google | `https://accounts.google.com` | `KAFSCOPE_OIDC_EMAIL_DOMAINS` is required, or anyone with a Google account could sign in. Google sends no groups, so give people their role under **Users**. |

- Accounts with a password keep working, and someone who signs in with single sign-on never gets one of them, also not with the same name.
- A session lasts 12 hours at most, and then it is one click to sign in again. Someone who lost their company account or a group keeps what they had until then. To cut them off at once, delete them under **Users**.
- If it doesn't work, the reason is in the log of Kafscope.

To try it on your computer with a sample Keycloak:

```
docker compose -f docker-compose.yml -f docker-compose.sso.yml up --build
```

Sign in as `ada` (admin), `eli` (editor), `vic` (viewer) or `nia` (no access). The password is the same as the name.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `KAFSCOPE_ADDR` | `127.0.0.1:8080` (`0.0.0.0:8080` in the image) | Address the server listens on |
| `KAFSCOPE_DATA_DIR` | `kafscope` in your user config folder (`/data` in the image) | Where saved clusters, users, the audit log and the lag history are kept |
| `KAFSCOPE_SECRET_KEY` | A generated key file | Encrypts saved passwords, 16 characters or more |
| `KAFSCOPE_ALLOWED_HOSTS` | None | Extra host names for the UI, separated by commas |
| `KAFSCOPE_ADMIN_USERNAME`, `KAFSCOPE_ADMIN_PASSWORD` | None | Turn on login with this admin, if there are no users yet |
| `KAFSCOPE_URL` | None | The address people open Kafscope with. Needed for single sign-on |
| `KAFSCOPE_OIDC_ISSUER` | None | Address of the provider. Turns on [single sign-on](#single-sign-on) |
| `KAFSCOPE_OIDC_CLIENT_ID`, `KAFSCOPE_OIDC_CLIENT_SECRET` | None | What the provider gave you for Kafscope |
| `KAFSCOPE_OIDC_NAME` | `single sign-on` | The name on the button, as in "Sign in with Google" |
| `KAFSCOPE_OIDC_ADMIN_GROUPS`, `_EDITOR_GROUPS`, `_VIEWER_GROUPS` | None | Groups for each role, separated by commas |
| `KAFSCOPE_OIDC_DEFAULT_ROLE` | `none` | Role without any of these groups: `none`, `viewer` or `editor` |
| `KAFSCOPE_OIDC_GROUPS_CLAIM` | `groups` | Where the provider puts the groups |
| `KAFSCOPE_OIDC_EMAIL_DOMAINS` | Everyone the provider lets in | Only allow verified email addresses of these domains |
| `KAFSCOPE_OIDC_SCOPES` | `openid profile email` | What to ask the provider for |
| `KAFSCOPE_AUDIT_DAYS` | `365` | How many days the audit log goes back |
| `KAFSCOPE_LAG_DAYS` | `7` | How many days the lag history goes back, up to 365. 0 turns off history and alerts |
| `KAFSCOPE_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

## Develop

See [CONTRIBUTING.md](CONTRIBUTING.md) for the setup, the checks and how releases work.

## Keyboard shortcuts

| Keys | Action |
|---|---|
| `/` or `Ctrl K` | Search |
| `g` then `b`, `t`, `c`, `a`, `m`, `l`, `s` or `k` | Go to brokers, topics, consumers, alerts, messages, ACLs, schemas or Connect |
| `j` and `k` | Next and previous message in the message panel |
| `Ctrl Enter` | Send, in the send message dialog |

## License

[Apache 2.0](LICENSE). Apache Kafka is a trademark of the Apache Software Foundation. Kafscope is not affiliated with or endorsed by it.
