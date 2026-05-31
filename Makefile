.PHONY: run test test-integration build docker-up docker-down

run:
	go run ./cmd/server

# Unit tests only (no Docker required — uses miniredis).
test:
	go test ./... -v -race -count=1

# Integration tests — requires Docker (spins up Postgres + Redis containers).
test-integration:
	go test -tags integration ./... -v -race -count=1

build:
	CGO_ENABLED=0 go build -o bin/payment-routing ./cmd/server

docker-up:
	docker compose up --build

docker-down:
	docker compose down -v
