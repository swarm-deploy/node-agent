.PHONY: run lint check

run:
	docker compose -f docker-compose.local.yaml up

lint:
	golangci-lint run

check: lint
	go test ./...
	go vet ./...
