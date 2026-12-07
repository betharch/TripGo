-include .env
export

BIN            := bin/trip-service
IMAGE          := trip-service:dev
MIGRATIONS_DIR := migrations
PROTO_DIR      := contracts/proto
GENERATED_DIR  := internal/generated
COVERPKG      := ./internal/domain/...,./internal/usecase/...
COVERPROFILE   := coverage.out

.PHONY: build run test test-integration lint generate clean \
	migrate migrate-down migrate-reset migrate-status migration check-db-url \
	docker-build docker-run

build:
	go build -o $(BIN) ./cmd/service

run:
	go run ./cmd/service

test:
	go test -race -count=1 -coverpkg=$(COVERPKG) -coverprofile=$(COVERPROFILE) ./...
	go tool cover -func=$(COVERPROFILE) | tail -n 1

test-integration: check-db-url
	go test -race -count=1 -tags=integration ./internal/repository/... ./internal/infra/kafka/... ./internal/container/...

lint:
	golangci-lint run ./...

generate:
	protoc -I $(PROTO_DIR) \
		--plugin=protoc-gen-go=$$(go tool -n protoc-gen-go) \
		--plugin=protoc-gen-go-grpc=$$(go tool -n protoc-gen-go-grpc) \
		--go_out=$(GENERATED_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(GENERATED_DIR) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/trip/v1/trip_service.proto $(PROTO_DIR)/push/v1/push.proto
	go generate ./...

clean:
	rm -rf bin $(COVERPROFILE)

migrate: check-db-url
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$$DATABASE_URL" up

migrate-down: check-db-url
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$$DATABASE_URL" down

migrate-reset: check-db-url
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$$DATABASE_URL" reset

migrate-status: check-db-url
	go tool goose -dir $(MIGRATIONS_DIR) postgres "$$DATABASE_URL" status

migration:
	@test -n "$(name)"
	go tool goose -dir $(MIGRATIONS_DIR) -s create $(name) sql

check-db-url:
	@test -n "$$DATABASE_URL"

docker-build:
	env -u OTEL_EXPORTER_OTLP_ENDPOINT docker build -f deploy/Dockerfile -t $(IMAGE) .

docker-run: docker-build
	env -u OTEL_EXPORTER_OTLP_ENDPOINT IMAGE=$(IMAGE) sh deploy/docker-run.sh
