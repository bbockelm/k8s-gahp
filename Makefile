VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: build build-release runner-image glidein-image test integration e2e-glideinwms e2e-chart rpm deb packages clean

build:
	go build -ldflags "$(LDFLAGS)" -o bin/k8s_gahp ./cmd/k8s_gahp
	CGO_ENABLED=0 go build -o bin/k8s-gahp-runner ./cmd/k8s-gahp-runner

# A static linux binary for packaging: PKG_ARCH=amd64|arm64.
PKG_ARCH ?= $(shell go env GOARCH)
build-release:
	mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=$(PKG_ARCH) go build -trimpath \
		-ldflags "-s -w $(LDFLAGS)" -o dist/k8s_gahp-linux-$(PKG_ARCH) ./cmd/k8s_gahp

runner-image:
	docker build -f deploy/runner/Dockerfile -t k8s-gahp-runner:$(VERSION) .

# The image a Kubernetes CE runs glideins in (deploy/glidein).
glidein-image:
	docker build -f deploy/glidein/Dockerfile -t k8s-gahp-glidein:$(VERSION) deploy/glidein

# Unit tests: no Docker, no HTCondor.
test:
	go test -race -count=1 ./backend/... ./internal/... ./cmd/...

# k3s in Docker, and a mini HTCondor pool (needs condor_* in PATH).
integration:
	go test -count=1 -timeout 30m -v ./test/...

# GlideinWMS factory -> HTCondor-CE -> k8s_gahp -> k3s, in Docker.
E2E_ARCH ?= $(shell docker version -f '{{.Server.Arch}}' 2>/dev/null)
e2e-glideinwms:
	$(MAKE) build-release PKG_ARCH=$(E2E_ARCH)
	docker build -f deploy/runner/Dockerfile -t k8s-gahp-runner:test .
	docker build -f deploy/glidein/Dockerfile -t k8s-gahp-glidein:test deploy/glidein
	test/glideinwms/run.sh

# osg-hosted-ce in Kubernetes mode in k3s, with the CE image (amd64 only).
e2e-chart:
	$(MAKE) build-release PKG_ARCH=amd64
	docker build --platform linux/amd64 -f deploy/ce/Dockerfile -t k8s-gahp-ce:chart .
	docker build --platform linux/amd64 -f deploy/runner/Dockerfile -t k8s-gahp-runner:chart .
	docker build --platform linux/amd64 -f deploy/glidein/Dockerfile -t k8s-gahp-glidein:chart deploy/glidein
	test/chart/run.sh

# `make rpm`/`make deb` package dist/k8s_gahp-linux-$(PKG_ARCH), built by
# build-release. nfpm is the version pinned in .github/tools:
#   (cd .github/tools && GOWORK=off go build -o "$HOME/go/bin/nfpm" github.com/goreleaser/nfpm/v2/cmd/nfpm)
NFPM ?= nfpm
PKG_DIR ?= dist
# nfpm globs contents.src literally; this path is spelled out in
# packaging/nfpm.yaml too, and the two must agree.
PKG_STAGE := packaging/staging
PKG_MAINTAINER ?= Brian Bockelman <bbockelman@morgridge.org>
PKG_VENDOR ?= HTCondor / PATh

define package
	@command -v $(NFPM) >/dev/null || { echo "nfpm not found; see the comment above the rpm target"; exit 1; }
	@test -f dist/k8s_gahp-linux-$(PKG_ARCH) || { echo "no dist/k8s_gahp-linux-$(PKG_ARCH); run make build-release PKG_ARCH=$(PKG_ARCH)"; exit 1; }
	@rm -rf $(PKG_STAGE) && mkdir -p $(PKG_STAGE) $(PKG_DIR)
	@cp dist/k8s_gahp-linux-$(PKG_ARCH) $(PKG_STAGE)/k8s_gahp
	set -- $$(packaging/rpm-version.sh "$(VERSION)"); \
	PKG_VERSION=$$1 PKG_RELEASE=$$2 PKG_ARCH=$(PKG_ARCH) \
	PKG_MAINTAINER="$(PKG_MAINTAINER)" PKG_VENDOR="$(PKG_VENDOR)" \
		$(NFPM) package --config packaging/nfpm.yaml --packager $(1) --target $(PKG_DIR)
endef

rpm:
	$(call package,rpm)

deb:
	$(call package,deb)

packages: build-release
	$(MAKE) rpm deb

clean:
	rm -rf bin dist $(PKG_STAGE)
