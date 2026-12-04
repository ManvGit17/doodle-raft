# One image for every node; DR_* environment variables say which node it is.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/doodle-raft ./cmd/doodle-raft

FROM alpine:3.22
RUN adduser -D -u 10001 raft && mkdir /data && chown raft /data
COPY --from=build /out/doodle-raft /usr/local/bin/doodle-raft
USER raft
ENV DR_DATA=/data DR_RAFT_LISTEN=:7000 DR_HTTP_LISTEN=:8080
VOLUME /data
EXPOSE 7000 8080
HEALTHCHECK --interval=5s --timeout=2s --retries=3 CMD wget -qO- http://127.0.0.1:8080/api/status >/dev/null || exit 1
ENTRYPOINT ["doodle-raft"]
