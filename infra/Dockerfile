FROM mirror.gcr.io/library/golang:1.21.6-alpine3.18 as builder

WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download && go mod verify

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /app/nitrite-tin

FROM mirror.gcr.io/library/alpine:3.18

# hadolint ignore=DL3018
RUN apk add --no-cache tzdata ca-certificates && update-ca-certificates
WORKDIR /app
COPY --from=builder /app/nitrite-tin /app/nitrite-tin

ENTRYPOINT [ "/app/nitrite-tin" ]
CMD [ "cdc" ]