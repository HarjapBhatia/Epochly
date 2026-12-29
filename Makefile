-include .env
export

.PHONY: up down db-reset migrate sqlc test test-int build

up:
	docker compose up -d --wait

down:
	docker compose down

# deletes all local data, then rebuilds the database from nothing
db-reset:
	docker compose down -v
	$(MAKE) up
	$(MAKE) migrate

migrate:
	goose -dir migrations postgres "$(DATABASE_URL)" up

sqlc:
	docker run --rm -u $(shell id -u):$(shell id -g) -v "$(CURDIR):/src" -w /src sqlc/sqlc:1.30.0 generate

test:
	go test -race ./...

# starts real databases in Docker, then removes them
test-int:
	go test -tags=integration -race ./test/integration/... ./internal/lock/...

build:
	go build -o bin/ ./cmd/...
