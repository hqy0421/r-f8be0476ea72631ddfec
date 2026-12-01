.PHONY: build test vet verify demo failure-demo legacy-fixture

build:
	go build ./cmd/servicefederator ./cmd/fixture-service ./cmd/legacy-fixture

test:
	go test ./...

vet:
	go vet ./...

verify: test vet

demo:
	docker compose up --build -d
	bash scripts/demo.sh

failure-demo:
	bash scripts/failure-demo.sh

legacy-fixture:
	mkdir -p var
	go run ./cmd/legacy-fixture -db var/legacy-v1.db
