VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: build runner-image test integration clean

build:
	go build -ldflags "$(LDFLAGS)" -o bin/k8s_gahp ./cmd/k8s_gahp
	CGO_ENABLED=0 go build -o bin/k8s-gahp-runner ./cmd/k8s-gahp-runner

runner-image:
	docker build -f deploy/runner/Dockerfile -t k8s-gahp-runner:$(VERSION) .

# Unit tests: no Docker, no HTCondor.
test:
	go test -race -count=1 ./backend/... ./internal/... ./cmd/...

# k3s in Docker, and a mini HTCondor pool (needs condor_* in PATH).
integration:
	go test -count=1 -timeout 30m -v ./test/...

clean:
	rm -rf bin
