.PHONY: build test check run

build:
	go build -o bin/vscale-gate ./cmd/vscale/gate
	go build -o bin/vscale-tablet ./cmd/vscale/tablet

test:
	go test ./...

check:
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; exit 1)
	go vet ./...
	go test -race ./...
	@for script in scripts/*.sh; do bash -n "$$script" || exit 1; done

run:
	./scripts/start_local.sh --build
