.PHONY: run test build docker-up docker-down

run:
	go run ./cmd/server

test:
	go test ./... -v -race -count=1

build:
	CGO_ENABLED=0 go build -o bin/payment-routing ./cmd/server

docker-up:
	docker compose up --build

docker-down:
	docker compose down -v
