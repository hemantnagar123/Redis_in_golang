# syntax=docker/dockerfile:1
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/redis-go ./cmd/server \
 && mkdir -p /out/data

# Small image without a shell. The server runs as a normal user (65532), not as root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/redis-go /redis-go
COPY --from=build --chown=65532:65532 /out/data /data
WORKDIR /data
VOLUME /data
EXPOSE 6379 8080 9121
USER 65532:65532
ENTRYPOINT ["/redis-go"]
# The server does not start on a public address without REDIS_PASSWORD.
CMD ["--bind", "0.0.0.0", "--dir", "/data"]
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD ["/redis-go", "--healthcheck", "--port", "6379"]
