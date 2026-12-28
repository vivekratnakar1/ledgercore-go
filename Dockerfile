# Build with the Go toolchain; runtime image contains only the static binary and UI.
FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ledgercore .

FROM alpine:3.20
RUN adduser -D -H -u 10001 ledgercore
WORKDIR /app
COPY --from=builder /out/ledgercore ./ledgercore
COPY --chown=ledgercore:ledgercore static ./static
USER ledgercore
EXPOSE 8080
ENV ADDR=:8080
ENTRYPOINT ["./ledgercore"]
