# Contributing to Kafscope

Thanks for helping. Bug reports, ideas and pull requests are all welcome. For a larger change, open an issue first so we can agree on the approach.

## Set up

You need Go 1.27+, Node 24+ and Docker.

```
docker compose up -d kafka seed      # a local Kafka with sample data
cd backend && go run ./cmd/kafscope  # API on http://localhost:8080
cd frontend && npm install && npm run dev
```

Open http://localhost:5173. Frontend changes show up at once, and `/api` is passed on to the Go server.

## Checks

CI runs these on every push and pull request. Run them before you open one:

```
cd backend && gofmt -l . && go vet ./... && go test -race ./...
cd frontend && npm run lint && npm test && npm run build
```

`go test` starts a real Kafka broker in Docker for some tests. Add `-short` to skip those.

## How the code is laid out

- `backend/internal/api` handles HTTP: routing, input, error responses and Server-Sent Events.
- `backend/internal/service` holds the rules, such as limits, read-only clusters and typed confirmation.
- `backend/internal/kafka` talks to Kafka through franz-go.
- `backend/internal/store` keeps saved clusters in SQLite.
- `frontend/src/features/<name>` holds the frontend code for one area. Shared parts are in `src/components`.

[CLAUDE.md](CLAUDE.md) has the conventions in detail. The most important ones:

- Every change to a cluster goes through `Connections.write`, so read-only clusters can't be missed.
- Actions that destroy data need the name typed out, and the server checks it.
- Errors tell the user how to fix the problem. UI text is in sentence case with plain verbs.
- Use the colour tokens in `src/index.css`, and check dark and light mode.
- Write the product name as "Kafscope", never as "Kafka".

Keep commits small, with a message that says what changes and why.

## Releases

1. Add a section for the version to [CHANGELOG.md](CHANGELOG.md), such as `## 0.2.0 - 2027-02-01`.
2. Tag the commit and push the tag:

   ```
   git tag v0.2.0
   git push origin v0.2.0
   ```

   Without a terminal, use the Releases page on GitHub: draft a new release, create the tag `v0.2.0` on `main` and publish it. Leave the title and the notes empty, because the workflow fills them in.

The release workflow then:

- builds the binaries for Linux, macOS and Windows, on amd64 and arm64;
- publishes them on GitHub with the changelog section as notes;
- pushes the image to `ghcr.io`.

A tag with a hyphen, such as `v0.2.0-rc.1`, becomes a pre-release and does not move `latest`.

To build the archives locally, run `scripts/build-release.sh v0.2.0`. They end up in `dist/`.
