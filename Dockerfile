# Build container
FROM golang:1.26 AS builder

RUN go version

COPY . /go/src/github.com/TicketsBot-cloud/gdpr-worker
WORKDIR /go/src/github.com/TicketsBot-cloud/gdpr-worker

RUN git submodule update --init --recursive --remote

RUN set -eux && \
    go mod download && \
    go mod verify

RUN GOOS=linux GOARCH=amd64 \
    go build \
    -tags=jsoniter \
    -trimpath \
    -o main cmd/main.go

# Prod container
FROM debian:trixie-slim

RUN apt-get update && \
    apt-get upgrade -y && \
    rm -rf /var/lib/apt/lists/* && \
    useradd -m -u 1000 container

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /go/src/github.com/TicketsBot-cloud/gdpr-worker/main /srv/gdpr-worker/main
COPY --from=builder /go/src/github.com/TicketsBot-cloud/gdpr-worker/locale /srv/gdpr-worker/locale

USER 1000
WORKDIR /srv/gdpr-worker

CMD ["/srv/gdpr-worker/main"]
