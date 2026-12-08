# Build stage: a static taukv-server binary.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/taukv-server ./cmd/taukv-server

# Runtime stage: a small image running as an unprivileged user.
FROM alpine:3.22
RUN adduser -D -H -u 10001 taukv && mkdir /data && chown taukv:taukv /data
COPY --from=build /out/taukv-server /usr/local/bin/taukv-server
USER taukv
VOLUME /data
EXPOSE 6380
ENTRYPOINT ["taukv-server", "-addr", "0.0.0.0:6380", "-dir", "/data"]
