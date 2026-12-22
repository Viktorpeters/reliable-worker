.PHONY: build test integration lint up down publish chaos

build:        ## Build all binaries into ./bin
	CGO_ENABLED=0 go build -trimpath -o bin/ ./cmd/...

test:         ## Unit tests with the race detector
	go test -race -count=1 ./...

integration:  ## Needs RabbitMQ and Redis (make up)
	go test -tags integration -race -count=1 -v ./test/...

lint:
	golangci-lint run

up:           ## RabbitMQ, Redis and 3 workers
	docker compose up -d --build --wait

down:
	docker compose down -v

publish:      ## Send 5,000 demo jobs
	docker compose run --rm publisher -n 5000 -bad 0.01

chaos:        ## Kill workers under load and verify nothing is lost or doubled
	./scripts/chaos.sh
