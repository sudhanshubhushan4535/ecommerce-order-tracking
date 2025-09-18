FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o notification_service .

FROM alpine:3.18
WORKDIR /app
COPY --from=build /src/notification_service .
CMD ["./notification_service"]
