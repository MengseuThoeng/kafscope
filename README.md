# Kafscope

Kafscope — a UI for Apache Kafka. Open source, and built to be fast, clean and pleasant to use.

> Early development. The app shell, API server and local Kafka work today. Connecting to clusters comes next.

## Run it

You need Docker.

```
docker compose up --build
```

Open http://localhost:8080. This also starts a local Kafka with sample topics (`orders`, `payments`, `user-profiles`, `app-logs`) and a consumer group with some lag.

| Connecting from | Kafka address |
|---|---|
| A container in this compose network | `kafka:9092` |
| Your computer | `localhost:29092` |

Stop it with `docker compose down`. Add `-v` to also delete the Kafka data.

## Security

Kafscope has no login yet. Anyone who can open it can use it, so the compose file only publishes it on `127.0.0.1`. Don't expose it to a network you don't trust.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `KAFSCOPE_ADDR` | `127.0.0.1:8080` (`0.0.0.0:8080` in the image) | Address the server listens on |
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
cd backend && go vet ./... && go test ./...
cd frontend && npm run lint && npm test && npm run build
```

## Keyboard shortcuts

| Keys | Action |
|---|---|
| `/` or `Ctrl K` | Search |
| `g` then `b`, `t`, `c` or `m` | Go to brokers, topics, consumers or messages |

## License

[Apache 2.0](LICENSE). Apache Kafka is a trademark of the Apache Software Foundation. Kafscope is not affiliated with or endorsed by it.
