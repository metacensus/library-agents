.PHONY: help install-tools-gen install-tools-lint proto mocks gen lint-proto-check breaking fmt vet test test-race sandbox-image test-integration kata-fc docker-build image-check tidy-check lint check release

.DEFAULT_GOAL := help

# Read out of go.mod so no copy can drift from what CI's setup-go uses.
GEN_TOOLCHAIN := go$(shell sed -n 's/^go //p' go.mod | head -1)
ifeq ($(GEN_TOOLCHAIN),go)
$(error could not read the Go version from go.mod; refusing to run unpinned)
endif
TOOL_PATH := PATH="$(CURDIR)/.bin:$$PATH"

SANDBOX_IMAGE := $(shell sed -n 's/^[[:space:]]*sandboxImage *= *"\([^"]*\)"/\1/p' lib/sandbox/v1/types.go)
ifeq ($(SANDBOX_IMAGE),)
$(error could not read sandboxImage from lib/sandbox/v1/types.go)
endif

GOLANGCI_LINT_VERSION := v2.14.0
TWF_VERSION := 0.16.0
KATA_VERSION := 4.3.1

WORKERS := sandboxes infra sidecar

help:
	@awk -F' — ' '/^## /{ sub(/^## /, ""); printf "  make %-22s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

## install-tools-gen — install buf, protoc plugins and mockery from tools/go.mod into .bin
install-tools-gen:
	@mkdir -p .bin
	@cd tools && GOWORK=off GOTOOLCHAIN=$(GEN_TOOLCHAIN) GOBIN=$(CURDIR)/.bin go install tool

## install-tools-lint — install golangci-lint into .bin
# Rebuilt when the version or Go changes: a build with older Go refuses the module.
install-tools-lint: install-tools-gen
	@$(CURDIR)/.bin/golangci-lint version 2>/dev/null | grep -qF "version $(GOLANGCI_LINT_VERSION:v%=%) built with $(GEN_TOOLCHAIN) " || \
		GOTOOLCHAIN=$(GEN_TOOLCHAIN) GOBIN=$(CURDIR)/.bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

## proto — regenerate protobuf code
proto: install-tools-gen
	@$(TOOL_PATH) buf generate

## mocks — regenerate mocks
mocks: install-tools-gen
	@GOWORK=off GOTOOLCHAIN=$(GEN_TOOLCHAIN) $(TOOL_PATH) mockery

## gen — proto + mocks
gen: proto mocks

## lint-proto-check — buf lint and format check
lint-proto-check: install-tools-gen
	@$(TOOL_PATH) buf lint
	@$(TOOL_PATH) buf format -d --exit-code

## breaking — buf breaking against origin/main
# buf refuses a ref with no protos, so nothing breaks until main has some.
breaking: install-tools-gen
	@git rev-parse --verify -q origin/main >/dev/null || { echo 'origin/main not fetched'; exit 1; }
	@if git ls-tree -d --name-only origin/main proto | grep -q .; then \
		$(TOOL_PATH) buf breaking --against '.git#ref=origin/main'; \
	else echo 'origin/main has no protos; nothing to break'; fi

## fmt — rewrite with gofmt (skip gen/)
fmt:
	@gofmt -w $$(git ls-files '*.go' | grep -v '^gen/')

## vet — go vet, integration-tagged code too
vet:
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go vet -tags=integration ./...

## test — unit tests
test:
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go test ./...

## test-race — unit tests under the race detector
test-race:
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go test -race -count=1 ./...

## sandbox-image — build the image sandboxes run commands in
sandbox-image:
	@docker build -t $(SANDBOX_IMAGE) - < lib/sandbox/v1/Dockerfile

## test-integration — tests that start their own dependencies in containers, against the images built here
# Tagged per checkout, so worktrees testing at once never load each other's images.
test-integration: TAG = test-$(shell printf %s '$(CURDIR)' | cksum | cut -d' ' -f1)
test-integration: SIDECAR_IMAGE = metacensus/worker-agents-sidecar:$(TAG)
test-integration: NODE_IMAGE = metacensus/e2e-node:$(TAG)
test-integration: sandbox-image
	@docker build -f cmd/workers/sidecar/Dockerfile -t $(SIDECAR_IMAGE) .
	@docker build -t $(NODE_IMAGE) e2e/harness
	@SIDECAR_IMAGE=$(SIDECAR_IMAGE) SANDBOX_IMAGE=$(SANDBOX_IMAGE) NODE_IMAGE=$(NODE_IMAGE) GOTOOLCHAIN=$(GEN_TOOLCHAIN) go test -tags=integration -count=1 -timeout 15m ./...

## kata-fc — Kata in /opt/kata and an empty kata-pool thin pool, under sudo, so test-integration runs kata-fc pods on this Linux host with KVM
# Remade each call: a run's thin devices outlive its k3s container, and the next run's containerd collides with them. Not while another checkout's test-integration uses the pool.
kata-fc:
	@sudo dmsetup ls | awk '/^kata-pool-snap-/ { print $$1 }' | xargs -r sudo dmsetup remove
	@if sudo dmsetup status kata-pool >/dev/null 2>&1; then sudo dmsetup remove kata-pool; fi
	@for f in data meta; do sudo losetup -j /var/lib/kata-pool/$$f | cut -d: -f1 | xargs -r sudo losetup -d && sudo rm -f /var/lib/kata-pool/$$f || exit 1; done
	@sudo mkdir -p /var/lib/kata-pool && \
		sudo truncate -s 10G /var/lib/kata-pool/data && sudo truncate -s 1G /var/lib/kata-pool/meta && \
		data=$$(sudo losetup --find --show /var/lib/kata-pool/data) && meta=$$(sudo losetup --find --show /var/lib/kata-pool/meta) && \
		sudo dmsetup create kata-pool --table "0 $$(sudo blockdev --getsz $$data) thin-pool $$meta $$data 128 32768 1 skip_block_zeroing"
	@curl -fsSL https://github.com/kata-containers/kata-containers/releases/download/$(KATA_VERSION)/kata-go-static-$(KATA_VERSION)-amd64.tar.zst \
		| zstd -dc | sudo tar -x -C /
	@sudo install -D -m 644 e2e/harness/kata.toml /opt/kata/share/defaults/kata-containers/config.d/50-user-overrides.toml

## docker-build — build the worker images for this machine
docker-build:
	@for w in $(WORKERS); do docker build -f cmd/workers/$$w/Dockerfile -t metacensus/worker-agents-$$w:local . || exit 1; done

## image-check — build the four images and check what each promises
image-check: sandbox-image docker-build
	@./scripts/image-check.sh sandbox-base $(SANDBOX_IMAGE)
	@for w in $(WORKERS); do ./scripts/image-check.sh worker-agents-$$w metacensus/worker-agents-$$w:local || exit 1; done

## tidy-check — go mod tidy leaves both modules unchanged
tidy-check:
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go mod tidy
	@cd tools && GOWORK=off GOTOOLCHAIN=$(GEN_TOOLCHAIN) go mod tidy
	@git diff --exit-code -- go.mod go.sum tools/go.mod tools/go.sum || (echo 'go.mod dirty; run go mod tidy' && exit 1)

## lint — proto lint, fmt check, vet, golangci-lint
lint: lint-proto-check install-tools-lint
	@test -z "$$(gofmt -l $$(git ls-files '*.go' | grep -v '^gen/') | tee /dev/stderr)"
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go vet -tags=integration ./...
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) $(TOOL_PATH) golangci-lint run ./...

## check — proto and mock freshness, twf, helm lint, tidy, lint, unit tests
check: lint tidy-check
	@$(TOOL_PATH) buf generate
	@git diff --exit-code -- gen proto || (echo 'proto gen dirty; run make proto' && exit 1)
	@GOWORK=off GOTOOLCHAIN=$(GEN_TOOLCHAIN) $(TOOL_PATH) mockery
	@git diff --exit-code -- mocks || (echo 'mocks dirty; run make mocks' && exit 1)
	@npx -y @temporal-architect/twf@$(TWF_VERSION) check twf
	@helm lint helm/*/ --set sandboxId=check --set taskQueue=sandbox-check
	@GOTOOLCHAIN=$(GEN_TOOLCHAIN) go test ./...

## release — tag and push VERSION=x.y.z or the next TYPE=major|minor|patch; prompts unless YES=1
release:
	@set -e; \
	git fetch -q --tags origin main; \
	VERSION=$$(./scripts/version.sh "$(VERSION)" "$(TYPE)"); \
	TAG="v$$VERSION"; \
	if git ls-remote --exit-code --tags origin "refs/tags/$$TAG" >/dev/null 2>&1; then \
		echo "Error: Tag $$TAG already exists on origin"; \
		exit 1; \
	fi; \
	if [ -n "$$(git status --porcelain)" ]; then \
		echo "Error: working tree is dirty; commit or clean it before releasing"; \
		exit 1; \
	fi; \
	if ! git merge-base --is-ancestor HEAD origin/main; then \
		echo "Error: HEAD is not on origin/main; refusing to tag"; \
		exit 1; \
	fi; \
	echo "About to tag and push $$TAG, which consumers pin in go.mod."; \
	if [ "$(YES)" != "1" ]; then \
		if [ -t 0 ]; then \
			printf "Proceed? [y/N] "; read -r reply; \
			case "$$reply" in y|Y|yes|YES) ;; *) echo "Aborted."; exit 1;; esac; \
		else \
			echo "Refusing to release non-interactively; pass YES=1 if you mean it."; \
			exit 1; \
		fi; \
	fi; \
	git tag -a "$$TAG" -m "Release $$VERSION" && \
	git push origin "$$TAG" && \
	echo "Released: $$TAG"
