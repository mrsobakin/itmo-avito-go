.PHONY: generate migrate migrate-down run lint test test-integration docker-build docker-run

PUSH_PROTO := push/v1/push.proto
PUSH_GO_PACKAGE := github.com/mrsobakin/itmo-avito-go/internal/generated/push/v1

-include .env
export

generate:
	go tool oapi-codegen -config oapi-codegen.yaml -o api/api.gen.go contracts/openapi/trip-service.openapi.yaml
	protoc \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		--go_opt=M$(PUSH_PROTO)=$(PUSH_GO_PACKAGE) --go-grpc_opt=M$(PUSH_PROTO)=$(PUSH_GO_PACKAGE) \
		-I contracts/proto \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/$(PUSH_PROTO)
	go generate ./...

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	go run ./cmd/trip-service

lint:
	golangci-lint run ./...

test:
	go test -race -coverprofile=coverage.out ./...
	@grep -E '^mode:|/internal/(domain|usecase)/' coverage.out > coverage.core.out
	@go tool cover -func=coverage.core.out | tail -1 | sed 's/^total:/coverage domain+usecase:/'
	@go tool cover -func=coverage.out | tail -1 | sed 's/^total:/coverage total:/'

test-integration:
	go test -race -count=1 -tags integration ./internal/repository/... ./internal/consumer/... ./internal/worker/...

docker-build:
	docker build -f deploy/Dockerfile -t trip-service .

docker-run:
	docker run --rm --network host --env-file .env trip-service
