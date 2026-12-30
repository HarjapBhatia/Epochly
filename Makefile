-include .env
export

.PHONY: up down key mongo-init replica-init db-reset migrate sqlc test test-int build

up:
	docker compose up -d --build --wait

# joins the three MongoDB members into one replica set; needed once, harmless to repeat
MONGO_INIT = try { rs.status() } catch (e) { rs.initiate({_id: "rs0", members: [ \
	{_id: 0, host: "mongo1:27017", priority: 2}, {_id: 1, host: "mongo2:27017"}, {_id: 2, host: "mongo3:27017"}]}) } \
	for (let i = 0; i < 60 && !db.hello().isWritablePrimary; i++) sleep(1000); \
	rs.status().members.map(m => m.name + " " + m.stateStr)

mongo-init:
	docker compose exec -T mongo1 mongosh --quiet --eval '$(MONGO_INIT)'

# makes an API key for a user and shows it once. The default user owns the jobs made before stage 14.
EMAIL ?= dev@epochly.local
key:
	@docker compose exec -T api1 /app/api create-key '$(EMAIL)'

# lets the replica connect to a database that was created before the replica existed
replica-init:
	docker compose exec -T postgres bash /docker-entrypoint-initdb.d/init-primary.sh

down:
	docker compose down

# deletes all local data, then rebuilds the database from nothing
db-reset:
	docker compose down -v
	$(MAKE) up
	$(MAKE) mongo-init
	$(MAKE) migrate

migrate:
	goose -dir migrations postgres "$(DATABASE_URL)" up

sqlc:
	docker run --rm -u $(shell id -u):$(shell id -g) -v "$(CURDIR):/src" -w /src sqlc/sqlc:1.30.0 generate

test:
	go test -race ./...

# starts real databases in Docker, then removes them
test-int:
	go test -tags=integration -race ./test/integration/... ./internal/lock/... ./internal/history/... ./internal/cache/... ./internal/ratelimit/...

build:
	go build -o bin/ ./cmd/...
