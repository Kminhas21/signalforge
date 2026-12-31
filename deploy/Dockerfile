FROM golang:1.22.12-alpine3.21 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingester ./cmd/ingester \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/enricher ./cmd/enricher \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

FROM alpine:3.21 AS runtime
RUN apk add --no-cache ca-certificates curl
RUN addgroup -S signalforge && adduser -S -G signalforge signalforge
USER signalforge

FROM runtime AS ingester
COPY --from=build /out/ingester /usr/local/bin/ingester
ENTRYPOINT ["/usr/local/bin/ingester"]

FROM runtime AS enricher
COPY --from=build /out/enricher /usr/local/bin/enricher
ENTRYPOINT ["/usr/local/bin/enricher"]

FROM runtime AS api
COPY --from=build /out/api /usr/local/bin/api
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/api"]
