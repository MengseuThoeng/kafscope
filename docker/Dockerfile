FROM --platform=$BUILDPLATFORM node:26-alpine AS frontend
WORKDIR /src
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-fund --no-audit
COPY frontend/ ./
RUN npm run build

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS backend
WORKDIR /src
COPY backend/go.mod backend/go.sum ./
RUN go mod download
COPY backend/ ./
COPY --from=frontend /src/dist ./internal/web/dist
ARG VERSION=dev TARGETOS TARGETARCH
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/kafscope ./cmd/kafscope
RUN mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=backend /out/kafscope /kafscope
# A new volume mounted here takes over the owner, so the app can write to it.
COPY --from=backend --chown=nonroot:nonroot /out/data /data
# Inside a container the port is only reachable once it is published.
ENV KAFSCOPE_ADDR=0.0.0.0:8080 KAFSCOPE_DATA_DIR=/data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s CMD ["/kafscope", "-healthcheck"]
ENTRYPOINT ["/kafscope"]
