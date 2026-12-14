FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /dispatch ./cmd/dispatch

FROM alpine:3.23
RUN apk add --no-cache ca-certificates \
    && addgroup -S dispatch && adduser -S -G dispatch dispatch
COPY --from=build /dispatch /usr/local/bin/dispatch
USER dispatch
EXPOSE 8080
ENTRYPOINT ["dispatch"]
CMD ["-addr", ":8080"]
