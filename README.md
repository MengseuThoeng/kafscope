# Kafscope

Kafscope — a UI for Apache Kafka. Open source, and built to be fast, clean and pleasant to use.

> Early development. You can connect to clusters, check their brokers and health, manage topics, browse messages, watch new ones arrive, and follow consumer groups and their lag, and send messages today. A first release with docs and a published image comes next.

## Run it

You need Docker.

```
docker compose up --build
```

Open http://localhost:8080. This also starts a local Kafka with sample topics (`orders`, `payments`, `user-profiles`, `app-logs`) and a consumer group with some lag, already connected to Kafscope as "Local".

| Connecting from | Kafka address |
|---|---|
| A container in this compose network | `kafka:9092` |
| Your computer | `localhost:29092` |

Stop it with `docker compose down`. Add `-v` to also delete the Kafka data and your saved clusters.

## Connect your own clusters

Choose **Add cluster** in the cluster menu, or define clusters with environment variables. Those can't be edited in the UI.

```yaml
environment:
  KAFSCOPE_CLUSTERS_0_NAME: Production
  KAFSCOPE_CLUSTERS_0_BOOTSTRAP_SERVERS: kafka-1:9092,kafka-2:9092
  KAFSCOPE_CLUSTERS_0_READ_ONLY: "true"
```

Each cluster takes these, after `KAFSCOPE_CLUSTERS_<number>_`:

| Variable | Meaning |
|---|---|
| `NAME`, `BOOTSTRAP_SERVERS` | Required |
| `READ_ONLY` | `true` refuses every change |
| `SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `SASL_USERNAME`, `SASL_PASSWORD` | Login |
| `TLS_ENABLED`, `TLS_SKIP_VERIFY` | `true` or `false` |
| `TLS_CA_FILE`, `TLS_CERT_FILE`, `TLS_KEY_FILE` | Paths to PEM files |

If Kafscope runs in Docker and Kafka runs on your computer, use `host.docker.internal` instead of `localhost`. The broker's `advertised.listeners` must also be an address the container can reach.

## Security

Kafscope has no login yet. Anyone who can open it can use it, so the compose file only publishes it on `127.0.0.1`. Don't expose it to a network you don't trust.

Saved passwords and private keys are encrypted. The key is `secret.key` in the data folder, next to the database, so anyone who can copy that whole folder can decrypt them. Set `KAFSCOPE_SECRET_KEY` to keep the key somewhere else. If the key is lost, saved clusters can't be read.

The API only answers to `localhost` and IP addresses, which stops other websites from reaching it through your browser. Add your own host name to `KAFSCOPE_ALLOWED_HOSTS` if you use one.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `KAFSCOPE_ADDR` | `127.0.0.1:8080` (`0.0.0.0:8080` in the image) | Address the server listens on |
| `KAFSCOPE_DATA_DIR` | `kafscope` in your user config folder (`/data` in the image) | Where saved clusters are kept |
| `KAFSCOPE_SECRET_KEY` | A generated key file | Encrypts saved passwords, 16 characters or more |
| `KAFSCOPE_ALLOWED_HOSTS` | None | Extra host names for the UI, separated by commas |
| `KAFSCOPE_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

## Develop

You need Go 1.27+ and Node 24+.

```
docker compose up -d kafka seed
cd backend && go run ./cmd/kafscope
cd frontend && npm install && npm run dev
```

Open http://localhost:5173. Changes to the frontend show up at once.

Checks:

```
cd backend && go vet ./... && go test ./...   # add -short to skip tests that need Docker
cd frontend && npm run lint && npm test && npm run build
```

## Keyboard shortcuts

| Keys | Action |
|---|---|
| `/` or `Ctrl K` | Search |
| `g` then `b`, `t`, `c` or `m` | Go to brokers, topics, consumers or messages |

## License

[Apache 2.0](LICENSE). Apache Kafka is a trademark of the Apache Software Foundation. Kafscope is not affiliated with or endorsed by it.
