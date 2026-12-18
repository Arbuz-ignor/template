SHELL := /bin/bash
PROTOC_INCLUDE ?= /usr/include
RPK ?= rpk
LINT_VERSION := v2.15.0
LINT := $(CURDIR)/.tools/bin/golangci-lint

.PHONY: generate check-env configure-dlq migrate migrate-down run test test-integration test-db lint format tools

generate: generate-proto
	go tool oapi-codegen -generate types,chi-server -include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready -package api -o internal/generated/api.gen.go contracts/openapi/trip-service.openapi.yaml
	go generate ./internal/...
	@find internal \( -name 'mocks_test.go' -o -name 'api.gen.go' \) -exec sh -ec 'for file do awk "/^[[:space:]]*\\/\\// && !/^\\/\\/ Code generated/ { next } { print }" "$$file" > "$$file.tmp"; mv "$$file.tmp" "$$file"; done' sh {} +
	gofmt -w internal/generated $$(find internal -name mocks_test.go)

check-env:
	@test -f .env || { echo 'Run tripgoctl environment start first.' >&2; exit 1; }

configure-dlq: check-env
	@set -eu; set -a; . .env.example; . .env; set +a; : "$${BROKER_BROKERS:?Run tripgoctl connect first.}"; "$(RPK)" topic alter-config "$$TRIP_COMMANDS_DLQ_TOPIC" --set max.message.bytes=8388608 -X brokers="$$BROKER_BROKERS"

migrate: check-env
	@set -eu; set -a; . .env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down: check-env
	@set -eu; set -a; . .env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" down

run: check-env
	@set -eu; set -a; . .env.example; . .env; set +a; go run ./cmd/trip-service

test:
	go test -race -count=2 -coverprofile=coverage.out -coverpkg=./internal/domain/...,./internal/usecase/... ./...
	go tool cover -func=coverage.out

test-integration: test-db test-broker

test-db:
	@set -eu; set -a; if [ -f .env ]; then . .env; fi; set +a; : "$${DATABASE_URL:?Run tripgoctl environment start and make migrate first.}"; go test -race -count=2 -tags=integration ./internal/repository/...

.PHONY: test-broker
test-broker:
	@set -eu; set -a; if [ -f .env ]; then . .env; fi; set +a; : "$${DATABASE_URL:?Run make migrate first.}" "$${BROKER_BROKERS:?Run tripgoctl environment start first.}"; go test -race -count=2 -tags=integration ./internal/infra/kafka

tools: $(LINT)

$(LINT):
	mkdir -p .tools/bin
	GOBIN=$(CURDIR)/.tools/bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(LINT_VERSION)

lint: $(LINT)
	$(LINT) run

format: $(LINT)
	$(LINT) fmt

.PHONY: generate-proto
generate-proto:
	protoc -I contracts/proto -I "$(PROTOC_INCLUDE)" \
	  --plugin=protoc-gen-go="$(CURDIR)/tools/protoc-gen-go" \
	  --plugin=protoc-gen-go-grpc="$(CURDIR)/tools/protoc-gen-go-grpc" \
	  --go_out=internal/generated --go_opt=paths=source_relative \
	  --go_opt=Mpush/v1/push.proto=github.com/Arbuz-ignor/template/internal/generated/push/v1 \
	  --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
	  --go-grpc_opt=Mpush/v1/push.proto=github.com/Arbuz-ignor/template/internal/generated/push/v1 \
	  contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
