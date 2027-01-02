# Kafscope

Kafscope is an open-source web UI for Apache Kafka (Apache 2.0). UX is the main selling point: fast, clean, dense but readable, closer to Linear than to an enterprise admin panel.

Always write the name as "Kafscope" or "Kafscope — a UI for Apache Kafka". Never use "Kafka" as the product name (Apache trademark).

## Stack

- Backend: Go, `chi`, `franz-go` + `kadm`, SQLite via `modernc.org/sqlite` (pure Go, no cgo), `slog`
- Frontend: React, TypeScript, Vite, Tailwind CSS 4, shadcn/ui conventions, TanStack Query
- Ships as one static binary with the React build embedded
- Local Kafka runs in KRaft mode through Docker Compose
- Schemas: `twmb/avro`, `protocompile` + `dynamicpb`, and `franz-go/pkg/sr` for the registry

Some libraries only arrive with the phase that needs them. Check `backend/go.mod` for what is in use.

## Architecture

`api` (HTTP, validation, error mapping, SSE) → `service` (rules, limits, short metadata cache) → `kafka` (franz-go). `store` holds saved clusters, users, sessions and the audit log in SQLite. Its migrations are only ever added to.

- `cluster` is the shared connection model. Clusters come from `KAFSCOPE_CLUSTERS_<n>_*` (managed, not editable) or SQLite.
- `kafka.Check` tests a connection step by step and explains failures. Put new connection errors in `internal/kafka/errors.go`.
- `kafka.Pool` holds one shared client per cluster. New services get it from `service.Connections`, whose `explain` turns Kafka errors into user messages. Register per-cluster caches with `Clusters.OnChange` so edits clear them.
- Shared clients dial through `skipDialer`, so a dead bootstrap server does not slow down every request.
- Every change to a cluster goes through `Connections.write`. It rejects read-only clusters and clears the cached state.
- The cluster snapshot is shared by the overview, broker and topic pages. The topic list searches, sorts and pages on the server.
- `service.cache` keeps cluster state for 5 seconds and lets simultaneous requests share one load.
- In KRaft clusters the controller in the metadata is a random broker. Ask the quorum instead (`quorumLeader`).
- Browsing (`internal/kafka/messages.go`) sends plain fetch requests, not a consumer: those say how far they read, so gaps from compaction or transactions can't hang it. It merges all partitions by time and involves no consumer group.
- Search and field conditions (`internal/kafka/filter.go`) are one `matcher`, shared by Browse, live tail and export. Its parse errors are shown to the user as they are.
- An export (`internal/api/export.go`) is one Browse with `Full` set: up to 10,000 whole messages and 100 MB, at most 2 at a time. The `Kafscope-` response headers say why it stopped.
- `internal/schema` turns Avro, Protobuf and JSON Schema data into JSON. Schemas and data come from strangers: it recovers from panics, imports never reach the disk, and tests cover deep nesting and huge lists.
- `internal/kafka/registry.go` reads schemas and caches them for good. It asks for at most 50 new ones per request, and remembers a failure for 15 seconds. `decoder.message` is the one place that decodes, filters and copies a record.
- `Data.Bytes` is always the original and `Data.Decoded` the readable form. Search and export use the decoded form, copying uses the original.
- Managing schemas is in `internal/kafka/schemas.go`, apart from the cached lookups by ID for messages. Karapace compares with one version at a time and Confluent with all, so `CheckSchema` asks for each version that the rule is about. Deletes are always soft, because a permanent one makes messages unreadable. Karapace answers some errors without a reason, so `readable` finds it.
- Kafka Connect (`internal/kafka/connect.go`) is its REST API. A cluster has a list of addresses, told apart by name, and `service.Connect` reads them side by side: one that fails becomes a problem in the list. `internal/kafka/http.go` has the HTTP client and error text it shares with the registry.
- Connector settings hold secrets that Connect does not mark. `isSecret` and `maskText` hide them before they leave the `kafka` package, also in stack traces and errors.
- Creating and editing connectors is in `internal/kafka/connect_edit.go`. Connectors rarely say which settings are required, so `ConnectorSettings` lets Kafka Connect check an empty one and takes what it misses.
- A hidden setting is sent back as `keep`. `resolve` fills in its value, and refuses that if an address changed (`addressKey`), also for a check, because checks log in to databases. Kafka Connect repeats values in errors: pass them as `secrets` to `send`, which hides them.
- A restarted task counts as running for a moment before it fails again, so `service.Connect` waits a second before it reads the state.
- Debezium's change events are read in the browser (`features/messages/change.ts`), from the same text that the value shows. `jsonFields` keeps large numbers exact. An event that is cut off in the list shows as plain text there, and in full in the panel.
- Live tail (`internal/kafka/tail.go`) reads each leader in its own loop on its own connections, and streams over SSE whose event IDs resume it. At most 20 are open, and a browser gets at most 2,000 messages a second.
- Never cancel a fetch that Kafka is holding open: the client then closes the connection, and other requests on it fail. `fetchOnce` lets sent requests finish.
- Consumer groups (`internal/kafka/groups.go`) get their lag from `kadm.Lag`, which covers both the classic and the newer consumer protocol. `service.Groups` caches the list per cluster for 5 seconds and clears it after every change.
- Kafka only changes the offsets of a group without members. A reset is previewed first (`/reset/preview`), every new offset lies between the first and next offset of its partition, and the server checks the typed group name.
- Share groups (`internal/kafka/share.go`) are in the same list, with type `share`. Offsets of the two kinds need different requests, so `isShare` asks before each read or change. Kafka moves their start offset late: only the lag is exact, and messages after the start can be done already. Several members read one partition, so `GroupOffset.Member` is empty.
- Kafka takes any dead letter topic for a share group and silently drops messages it can't write there. `DeadLetterProblem` checks the prefix (`dlq.` by default), the topic and its setting. `WithoutContent` finds dead letters that only name the message. Never send those back: that would be an empty message.
- ACLs (`internal/kafka/acls.go`) use Kafka's names, and `service.ACLs` joins those that only differ in their operation into one `ACLRule`. Only admins change them, because ACLs decide who gets at the data. `/acls/check` gives the warnings before a change. Kafka silently takes rules that never match, such as `orders-*` or a host name, so `checkRules` refuses them. Never let ANY or MATCH into a deletion (`ACL.codes`).
- Sending (`internal/kafka/produce.go`) uses one producer per cluster, started on first use and closed with its client. Keys pick the partition as Kafka's Java producer does, acks are from all in-sync replicas, and it never creates topics or writes to internal ones.
- Dead letters: `internal/kafka/failure.go` knows the failure headers of each framework, and sets `Message.Failure`. `ReadAt` reads the selected messages by position (at most 1,000 and 50 MB), so their bytes never pass through the browser. `planResend` in `internal/service/resend.go` is shared by the preview and the sending.
- Kafka refuses a whole batch for one bad message, so `ProduceAll` sends refused ones again alone.
- `learnPartitions` refreshes the producer when a topic got more partitions. Without it, keys would go to the wrong partition for minutes.
- `service.Monitor` runs in the background, without a user. Every minute it reads the groups of all clusters, saves their lag (`internal/store/lag.go`) and checks the alert rules (`alerts.go`). Unknown lag is not recorded, and neither starts nor ends an alert.
- An alert is stored, with whether people were told about its start and end, so a restart sends nothing twice. `internal/alert` sends webhooks. Their address is a secret: never put it in a response, log or error.
- The lag chart (`lag-chart.tsx`) is plain SVG. Its line uses the `chart` color token, because the yellow means a warning.
- Login is off until the first user exists, and everyone acts as an admin until then. `internal/api/auth.go` checks sessions and roles: every request that is not a GET needs an editor, and ACL changes, connections, users and the audit log need an admin. `TestEveryRouteNeedsItsRole` lists each route with its role, so add new ones there.
- A user has one role for all clusters and may have others on single ones (`account.User.On`). `clusterAccess` checks them for every route below `/clusters`, and `Clusters.Get`, `Clusters.List`, `writable` and `editable` check the user in the context again. A hidden cluster answers like one that does not exist. Without a user in the context, as in the monitor, everything is allowed.
- Single sign-on: `internal/sso` speaks OpenID Connect (go-oidc, with PKCE, state and nonce), and `service/sso.go` finds or creates the user. `User.SSO` is the issuer and subject. Never match accounts by name or email. With SSO configured, login is always on and `/setup` is refused. Group roles are set at each sign-in, and may leave no admin on purpose.
- The provider may be down when Kafscope starts, so `Discover` is tried again at each sign-in. The `kafscope_sso` cookie is SameSite Lax, because the callback comes from another site, and the session cookie stays Strict. Failures go to `/?sso=<code>`, with the words in `auth-gate.tsx` and the details in the log. `ssotest` is a fake provider for tests.
- `service.Audit` records changes. `Connections.write` takes the event, and `f` may fill in its details. Never put message contents or secrets in it. The names of actions are in `audit-page.tsx`.
- `service.WithActor` puts the user into the context. Live views check the session and the roles again every 15 seconds.
- Brokers confirm changes before they apply them. Wait with `await` in `internal/service/topics.go`, so the next page load shows the change.
- All API paths start with `/api/v1`. Errors are always `{"error":{"code","message"}}`, with a message a user can act on.

## Rules that must hold

- Never scan a topic without limits. Browse: 100 messages by default, 1,000 max, at most 50,000 records or 15 seconds per scan. An export may return 10,000 messages within the same scan limits. Everything stops when the request is cancelled.
- Deleting or purging a topic, deleting a group, a connector or a schema, and resetting offsets need the typed name. The server checks it, not just the UI.
- Read-only clusters reject every write on the server.
- Never return or log cluster passwords. Store them encrypted. A saved password is only reused if the servers and their security did not change (`resolve` in `internal/service/clusters.go`).
- Every API route stays behind the host and cross-origin checks in `internal/api/api.go`.
- Login is off by default, so published ports bind to `127.0.0.1` by default.

## Commands

```
docker compose up --build          # everything, UI on http://localhost:8080
cd backend && go test ./...        # backend tests, -short skips the ones that need Docker
cd backend && go run ./cmd/kafscope
cd frontend && npm run dev         # http://localhost:5173, proxies /api to :8080
cd frontend && npm run lint && npm test && npm run build
scripts/build-release.sh v0.1.0    # release archives in dist/
scripts/smoke-test.sh <image>      # checks that an image becomes healthy
```

CI (`.github/workflows/ci.yml`) runs all checks, with `-race` and govulncheck, and smoke-tests the image. Pushing a tag `v*` runs `release.yml`: binaries on GitHub Releases with the notes from `CHANGELOG.md`, and the image on `ghcr.io/mengseuthoeng/kafscope`. A release published on GitHub with a new tag does the same: the workflow then adds the binaries and notes to it. Add a changelog section before tagging.

Kafka is at `kafka:9092` inside the compose network and `localhost:29092` from the host. The Schema Registry is at `schema-registry:8081` and `localhost:28081`, Kafka Connect at `connect:8083` and `localhost:28083`. `docker-compose.sso.yml` adds a sample Keycloak at `keycloak.localhost:28090`. Connect is built from `docker/connect.Dockerfile`, which adds Debezium. PostgreSQL is at `postgres:5432` and `localhost:25432`.

## Conventions

- Frontend code is grouped by feature in `src/features/<name>`. Shared pieces go in `src/components`, primitives in `src/components/ui`.
- Data read from a cluster uses query keys that start with `['cluster', id]`.
- Lists use `Table` with `SearchField`, `LinkRow`, `SortHeader`, `Pages` and `useListParams` from `src/components/list.tsx`, failed loads use `QueryError`, states use `StatusDot` with words next to it.
- Format JSON with `formatJson`. `JSON.parse` rounds 64-bit numbers.
- Actions that destroy data use `ConfirmDialog` with `typeToConfirm`. List search, sort and page live in the URL.
- Cluster pages live at `/c/:clusterId/<page>` and use `ClusterPage`, which handles loading and connection errors.
- Frontend tests use the fake server in `src/test-server.ts`. Kafka tests use `kfake`, plus one real broker with Testcontainers.
- Use the colour tokens in `src/index.css`, never raw colours in components. Check dark and light.
- Monospace is for Kafka data (topic names, keys, offsets, payloads), not for UI labels.
- UI copy: sentence case, plain verbs, and errors that say how to fix the problem.
- Show a cluster's color with `ClusterMark`, always next to its name. Dialogs that change a cluster name it with `CurrentCluster`, and `ReadOnlyBadge` marks read-only ones (`src/features/clusters/cluster-label.tsx`).
- A copied message must stay exact: `Part` in `send-message.tsx` keeps binary, null and empty apart, and a cut-off message can't be copied.
- Hide actions with `useCanChange(cluster)`, `useCan(role, clusterId)`, or `useCan('admin')` for what is not about one cluster, from `src/features/auth/api.ts`. The server checks them too.
- Every list page has search focused by `/`.
- Small commits with clear messages. Build one phase at a time, then tell the user how to run and test it.

## Phases

- [x] 0 Setup: repo, compose, sample data, app shell
- [x] 1 Cluster connections
- [x] 2 Brokers overview
- [x] 3 Topics, including purge
- [x] 4 Message browser
- [x] 5 Live tail
- [x] 6 Consumer groups
- [x] 7 Produce message
- [x] 8 Release: docs, CI, published image
- [x] 9 Copy a message into a new one, cluster colors, read-only badge
- [x] 10 Search by field, export to JSON and CSV
- [x] 11 Add partitions
- [x] Release 0.2
- [x] 12 Schema Registry: read Avro, Protobuf and JSON Schema
- [x] Release 0.3
- [x] 13 Dead letters: show why messages failed, send them back
- [x] 14 Kafka Connect: connectors, why they fail, restart and pause
- [x] Release 0.4
- [x] 15 Login, roles and the audit log
- [x] Release 0.5
- [x] 16 Lag history and alerts
- [x] Release 0.6
- [x] 17 Create, edit and delete connectors, with a Debezium sample
- [x] Release 0.7
- [x] 18 Roles per cluster
- [x] Release 0.8
- [x] 19 Schemas page: versions, compare, compatibility, add and delete
- [x] Release 0.9
- [x] 20 ACLs: list, add with a review, remove, tabs on topics and groups
- [x] Release 0.10
- [x] 21 Single sign-on: OpenID Connect, roles from groups
- [x] Release 0.11
- [x] 22 Share groups: lag, settings, reset, dead letters
- [x] Release 0.12
- [x] 23 Row changes: Debezium messages with the fields before and after
- [x] Release 0.13

All planned phases are done. The README screenshots are in `docs/screenshots`, made with sample data in dark and light. Next: a polish round with real users, then 1.0.
