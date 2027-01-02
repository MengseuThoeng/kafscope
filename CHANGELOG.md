# Changelog

Kafscope follows [semantic versioning](https://semver.org). Below 1.0, a minor version may change settings or the API.

## 0.13.0 - 2027-01-02

- **Row changes**: messages from Debezium say what happened to the row. The list shows an update as `city: "Phnom Penh" → "Kep"`, and the message panel compares the fields before and after. It works with JSON, with or without the schema in it, and with Avro.
- Long header values in the message panel wrap between words, not inside them.

## 0.12.0 - 2026-12-26

- **Share groups**, where several consumers take messages from the same partition like workers on a queue: see their members, lag and history, set alerts, reset and delete them.
- **Settings of a group**: read and change them on the page of a share group, or of a group with the newer consumer protocol. For share groups they are also explained in words.
- Dead letters of share groups show why they failed, and can be sent back. Kafscope refuses dead letter topics that Kafka would not write to, and doesn't send back messages that Kafka stored without their content.
- The sample setup has a share group with a few dead letters. Run `docker compose up --build` to get it.

## 0.11.0 - 2026-12-26

- **Single sign-on**: people can sign in with Google, Microsoft, Keycloak or any other OpenID Connect provider, and their groups there can decide about their role. Accounts with a password keep working. Try it with `docker-compose.sso.yml`.
- The database changes on the first start. Version 0.10 can't be used with it anymore, so copy the data folder first if you may want to go back.

## 0.10.0 - 2026-12-26

- **ACLs**: a new page that shows who may do what in Kafka, and an ACLs tab on topics and consumer groups with every rule that counts for them. Admins can add permissions, with a form for consumers and producers and a review before anything changes, and remove them.
- The sample Kafka now checks permissions and has a few made-up ones. Nothing is refused, because clients without a login are super users there.

## 0.9.0 - 2026-12-26

- **Schemas**: a new page for clusters with a Schema Registry. Search the schemas, see their versions and compare two of them. Add a schema or a new version, with a check for what it would break, change the compatibility rule, and delete a version or a schema.
- The sample setup has a second version of its Avro schema. It is only added to a new one.

## 0.8.0 - 2026-12-26

- **Roles per cluster**: a user can be an editor on one cluster, a viewer on another, and not see a third at all. Set it on the Users page. Existing users keep their role on all clusters.
- The database gets a new table on the first start. Version 0.7 can't be used with it anymore, so copy the data folder first if you may want to go back.

## 0.7.0 - 2026-12-26

- **Create, edit and delete connectors.** The form shows the settings that a connector needs, with descriptions from the connector itself, or is filled in from JSON. Kafka Connect checks the settings before they are saved, and problems show at the setting. Passwords stay hidden and are kept, unless the connector is pointed at another server.
- The sample setup has a PostgreSQL database and the Debezium connector. Run `docker compose up --build` to get them.

## 0.6.0 - 2026-12-25

- **Lag history**: Kafscope records the lag of all consumer groups every minute, and shows it as a chart on the page of a group. It goes back a week, or as long as `KAFSCOPE_LAG_DAYS` says. This means that Kafscope now talks to your clusters also while nobody has it open. Set it to 0 to turn that off.
- **Alerts**: set how far a consumer group may fall behind, and for how long. Alerts show up in Kafscope, and can be sent to Slack, Mattermost, Google Chat, Discord or your own service.
- The database gets new tables on the first start. Version 0.5 can't be used with it anymore, so copy the data folder first if you may want to go back.

## 0.5.0 - 2026-12-25

- **Login and roles**: give each person an account as viewer, editor or admin. Login stays off until you set it up in the UI, or with `KAFSCOPE_ADMIN_USERNAME` and `KAFSCOPE_ADMIN_PASSWORD`, so an update changes nothing by itself.
- **Audit log**: see who changed what and when, and also exports and sign-ins. Entries are kept for a year, or as long as `KAFSCOPE_AUDIT_DAYS` says.
- `kafscope -reset-password <user>` gives a user a new password if nobody can sign in anymore.
- The database gets new tables on the first start. Version 0.4 can't be used with it anymore, so copy the data folder first if you may want to go back.

## 0.4.0 - 2026-12-24

- **Kafka Connect**: see connectors and their tasks, read why one failed, and restart, pause, resume or stop it. A cluster can have several addresses, set in the cluster form or with `KAFSCOPE_CLUSTERS_<n>_CONNECT_<m>_URL`. Settings that look like secrets are hidden.
- **Dead letters**: messages that an application gave up on show why they failed and where they came from. Select them to send them back to their topic, or to another one, after a preview. This works with the headers of Spring, Kafka Connect, Kafka Streams and Quarkus.
- The sample setup has a topic with failed messages, `payments.DLT`, and Kafka Connect with sample connectors.

## 0.3.0 - 2026-12-24

- **Schema Registry**: a cluster can have one, set in the cluster form or with `KAFSCOPE_CLUSTERS_<n>_SCHEMA_REGISTRY_URL`. Avro, Protobuf and JSON Schema messages then show up as JSON, also in search, live messages and exports. The original bytes stay available.
- Data with a zero byte in it now counts as binary, instead of showing invisible characters.
- The sample setup has a Schema Registry (Karapace) and a topic with Avro messages, `shipments`.

## 0.2.0 - 2026-12-24

- **Copy to new message** in the message panel opens the send form filled with that message. Binary keys and headers, null and empty values stay as they are.
- Clusters can have a color, such as red for production. It marks every page, and the dialogs that send, purge, delete or reset name the cluster. Set it in the cluster form or with `KAFSCOPE_CLUSTERS_<n>_COLOR`.
- Read-only clusters show a clear badge next to the page title.
- **Search by field**, in Browse and Live: `status = paid and customer.id = 7`. It reads JSON values and keys, plain keys, and headers.
- **Export** what you browse to JSON or CSV, up to 10,000 whole messages at a time. In CSV files, text that a spreadsheet would run as a formula gets a `'` in front.
- **Add partitions** to a topic, with a warning about messages that have keys.
- Searching live messages with capital letters works.
- Sending a message uses partitions that were just added, also by other tools.

## 0.1.1 - 2026-12-24

- Searching topics and consumer groups no longer drops letters when you type fast.
- A click anywhere in the row of a cluster, broker, topic or consumer group opens it.
- An empty cluster says "No partitions yet" instead of "All partitions are in sync".
- The page of a topic that does not exist no longer offers to browse its messages.
- The cluster form has a Cancel button.
- Creating a topic, browsing messages and resetting offsets show every error next to its field, instead of some in a browser popup.
- "Add header" puts the cursor in the new header's name.

## 0.1.0 - 2026-12-24

The first release.

- **Clusters.**
  - Connect with SASL (PLAIN, SCRAM) and TLS, from the UI or from environment variables.
  - A connection test explains each failed step.
  - Saved passwords are encrypted.
  - Clusters can be read-only.
- **Brokers.** Cluster health, the active controller, disk use per broker, broker settings, and partitions that are offline or out of sync.
- **Topics.**
  - Search, sort and page on the server.
  - Create, change settings, purge and delete, with the name typed out to purge or delete.
  - See which consumer groups read each topic.
- **Messages.**
  - Browse every partition merged by time, from the newest, the oldest, an offset or a time, with search.
  - Scans are limited to 50,000 messages or 15 seconds.
  - JSON keeps 64-bit numbers exact.
- **Live tail.** New messages over Server-Sent Events, with pause, search and a partition filter. It reconnects without missing anything and keeps up with busy topics.
- **Consumer groups.**
  - Lag by partition and the members, for both the classic and the newer consumer protocol.
  - Reset offsets to the start, the end, a time, an offset or by a number of messages, with a preview first.
  - Delete groups.
- **Send messages** with a key, headers, a chosen partition, and a text, JSON, base64 or null value. Keys choose the partition as Kafka's own producer does.
- **Packaging.**
  - One binary with the UI inside, for Linux, macOS and Windows on amd64 and arm64.
  - A 32 MB container image for amd64 and arm64 with a health check.
