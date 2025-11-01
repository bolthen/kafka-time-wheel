FROM golang:1.25 AS build

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go test -v ./... && GOOS=linux go build -o chronos ./cmd/chronos


FROM alpine:3.22

WORKDIR /app
COPY --from=build /app/chronos .

ENTRYPOINT ["./chronos"]
