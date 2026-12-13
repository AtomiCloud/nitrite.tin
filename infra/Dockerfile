FROM golang:1.21.6-alpine3.18 as builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download && go mod verify

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /app/snatcherseal-tin

FROM alpine:3.18

# hadolint ignore=DL3018
RUN apk add --no-cache tzdata ca-certificates && update-ca-certificates
WORKDIR /app
COPY --from=builder /app/snatcherseal-tin /app/snatcherseal-tin

ENTRYPOINT [ "/app/snatcherseal-tin" ]
CMD [ "cdc" ]