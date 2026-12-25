.PHONY: help install-tools-gen install-tools-lint install-tools-helm proto mocks gen lint-proto-check breaking fmt vet test test-race sandbox-image test-integration kata-fc docker-build image-check tidy-check versions-check lint check release

.DEFAULT_GOAL := help

# Read out of go.mod so no copy can drift from what CI's setup-go uses.
export GOTOOLCHAIN := go$(shell sed -n 's/^go //p' go.mod | head -1)
ifeq ($(GOTOOLCHAIN),go)
$(error could not read the Go version from go.mod; refusing to run unpinned)
endif
TOOL_PATH := PATH="$(CURDIR)/.bin:$$PATH"
GO_SRC = $(shell git ls-files '*.go' | grep -v '^gen/')

BASE_IMAGE := $(shell scripts/sandbox-image.sh)
ifeq ($(BASE_IMAGE),)
$(error could not read BaseImage from lib/sandbox/v1/types.go)
endif

GOLANGCI_LINT_VERSION := v2.14.0
WORKFLOWCHECK := go.temporal.io/sdk/contrib/tools/workflowcheck
WORKFLOWCHECK_VERSION := v0.7.0
TWF_VERSION := 0.16.0
KATA_VERSION := 4.3.1
KATA_SHA256 := 66b35b06f6b41b56f8606ddf3ed3e5660b0971d1e309d903457c4056a0b9eff0
KATA_TARBALL := .bin/kata-go-static-$(KATA_VERSION)-amd64.tar.zst
# The helm the charts render with, read only where a target needs it.
HELM_VERSION = $(shell go list -m -f '{{.Version}}' helm.sh/helm/v3)

WORKERS := sandboxes infra sidecar

help:
	@awk -F' — ' '/^## /{ sub(/^## /, ""); printf "  make %-22s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

## install-tools-gen — install buf, protoc plugins and mockery from tools/go.mod into .bin
install-tools-gen:
	@mkdir -p .bin
	@cd tools && GOWORK=off GOBIN=$(CURDIR)/.bin go install tool

## install-tools-lint — install golangci-lint and workflowcheck into .bin
# Each is rebuilt when its version or Go changes: a build with older Go refuses the module.
install-tools-lint:
	@$(CURDIR)/.bin/golangci-lint version 2>/dev/null | grep -qF "version $(GOLANGCI_LINT_VERSION:v%=%) built with $(GOTOOLCHAIN) " || \
		GOBIN=$(CURDIR)/.bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	@go version -m $(CURDIR)/.bin/workflowcheck 2>/dev/null | awk 'NR == 1 { ok = $$2 == "$(GOTOOLCHAIN)" } $$1 == "mod" { ok = ok && $$3 == "$(WORKFLOWCHECK_VERSION)" } END { exit !ok }' || \
		GOBIN=$(CURDIR)/.bin go install $(WORKFLOWCHECK)@$(WORKFLOWCHECK_VERSION)

## install-tools-helm — install helm, at the version go.mod renders the charts with, into .bin
install-tools-helm:
	@go version -m $(CURDIR)/.bin/helm 2>/dev/null | tr -s '\n\t' '  ' | grep -qF ": $(GOTOOLCHAIN) path helm.sh/helm/v3/cmd/helm mod helm.sh/helm/v3 $(HELM_VERSION) " || \
		GOBIN=$(CURDIR)/.bin go install helm.sh/helm/v3/cmd/helm@$(HELM_VERSION)

## proto — regenerate protobuf code
proto: install-tools-gen
	@$(TOOL_PATH) buf generate

## mocks — regenerate mocks
mocks: install-tools-gen
	@GOWORK=off $(TOOL_PATH) mockery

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
	@gofmt -w $(GO_SRC)

## vet — go vet, integration-tagged code and e2e/plugin too
vet:
	@go vet -tags=integration ./...
	@cd e2e/plugin && go vet ./...

## test — unit tests
test:
	@go test ./...

## test-race — unit tests under the race detector
test-race:
	@go test -race -count=1 ./...

## sandbox-image — build the image sandboxes run commands in
sandbox-image:
	@docker build -t $(BASE_IMAGE) - < lib/sandbox/v1/Dockerfile

## test-integration — tests that start their own dependencies in containers, against the images built here, naming each end-to-end test and skip
# The unit tests run once, in `make test`; this runs the e2e suite.
# Tagged per checkout, so worktrees testing at once never load each other's images.
# The e2e run stops at its first failure so a red run ends in minutes; a rerun shows later failures.
test-integration: TAG = test-$(shell printf %s '$(CURDIR)' | cksum | cut -d' ' -f1)
test-integration: SIDECAR_IMAGE = metacensus/worker-agents-sidecar:$(TAG)
test-integration: NODE_IMAGE = metacensus/e2e-node:$(TAG)
test-integration: PLUGIN_IMAGE = metacensus/e2e-plugin:$(TAG)
test-integration: sandbox-image
	@docker build -f cmd/workers/sidecar/Dockerfile -t $(SIDECAR_IMAGE) .
	@docker build -f e2e/plugin/Dockerfile --build-arg SIDECAR_IMAGE=$(SIDECAR_IMAGE) -t $(PLUGIN_IMAGE) .
	@docker build -t $(NODE_IMAGE) e2e/harness
	@SIDECAR_IMAGE=$(SIDECAR_IMAGE) PLUGIN_IMAGE=$(PLUGIN_IMAGE) NODE_IMAGE=$(NODE_IMAGE) go test -v -failfast -tags=integration -count=1 -timeout 15m ./e2e/...

## kata-fc — Kata in /opt/kata and an empty kata-pool thin pool, under sudo, so test-integration runs kata-fc pods on this x86_64 Linux host with KVM
# Remade each call: a run's thin devices outlive its k3s container, and the next run's containerd collides with them. Not while another checkout's test-integration uses the pool.
kata-fc:
	@test "$$(uname -m)" = x86_64 || { echo "kata-fc installs Kata's amd64 build; this host is $$(uname -m)"; exit 1; }
	@sudo dmsetup ls | awk '/^kata-pool-snap-/ { print $$1 }' | xargs -r sudo dmsetup remove
	@if sudo dmsetup status kata-pool >/dev/null 2>&1; then sudo dmsetup remove kata-pool; fi
	@for f in data meta; do sudo losetup -j /var/lib/kata-pool/$$f | cut -d: -f1 | xargs -r sudo losetup -d && sudo rm -f /var/lib/kata-pool/$$f || exit 1; done
	@sudo mkdir -p /var/lib/kata-pool && \
		sudo truncate -s 10G /var/lib/kata-pool/data && sudo truncate -s 1G /var/lib/kata-pool/meta && \
		data=$$(sudo losetup --find --show /var/lib/kata-pool/data) && meta=$$(sudo losetup --find --show /var/lib/kata-pool/meta) && \
		sudo dmsetup create kata-pool --table "0 $$(sudo blockdev --getsz $$data) thin-pool $$meta $$data 128 32768 1 skip_block_zeroing"
	@echo "$(KATA_SHA256)  $(KATA_TARBALL)" | sha256sum -c --quiet --status 2>/dev/null || \
		{ mkdir -p .bin && curl -fsSL -o $(KATA_TARBALL) https://github.com/kata-containers/kata-containers/releases/download/$(KATA_VERSION)/kata-go-static-$(KATA_VERSION)-amd64.tar.zst; }
	@echo "$(KATA_SHA256)  $(KATA_TARBALL)" | sha256sum -c --quiet
	@zstd -dc $(KATA_TARBALL) | sudo tar -x -C /
	@sudo install -D -m 644 e2e/harness/kata.toml /opt/kata/share/defaults/kata-containers/config.d/50-user-overrides.toml

## docker-build — build the worker images for this machine
docker-build:
	@for w in $(WORKERS); do docker build -f cmd/workers/$$w/Dockerfile -t metacensus/worker-agents-$$w:local . || exit 1; done

## image-check — build the images and check what each promises
image-check: sandbox-image docker-build
	@./scripts/image-check.sh sandbox-base $(BASE_IMAGE)
	@for w in $(WORKERS); do ./scripts/image-check.sh worker-agents-$$w metacensus/worker-agents-$$w:local || exit 1; done

## tidy-check — go mod tidy leaves go.mod and tools/go.mod unchanged
tidy-check:
	@go mod tidy
	@cd tools && GOWORK=off go mod tidy
	@git diff --exit-code -- go.mod go.sum tools/go.mod tools/go.sum || (echo 'go.mod dirty; run go mod tidy' && exit 1)

## versions-check — go.mod and tools/go.mod agree on protoc-gen-go-temporal and protobuf, so generated code matches its runtime
versions-check:
	@for m in github.com/cludden/protoc-gen-go-temporal google.golang.org/protobuf; do \
		lib=$$(go list -m -f '{{.Version}}' $$m) && gen=$$(cd tools && GOWORK=off go list -m -f '{{.Version}}' $$m) || exit 1; \
		[ "$$lib" = "$$gen" ] || { echo "$$m is $$lib in go.mod but $$gen in tools/go.mod"; exit 1; }; \
	done

## lint — proto lint, fmt check, vet, golangci-lint, workflowcheck
lint: lint-proto-check install-tools-lint vet
	@test -z "$$(gofmt -l $(GO_SRC) | tee /dev/stderr)"
	@$(TOOL_PATH) golangci-lint run ./...
	@cd e2e/plugin && $(TOOL_PATH) golangci-lint run ./...
	@$(TOOL_PATH) workflowcheck -config workflowcheck.config.yaml ./...

## check — proto and mock freshness, twf, helm lint, tidy, versions, lint, unit tests
check: gen lint tidy-check versions-check install-tools-helm
	@git diff --exit-code -- gen proto mocks || (echo 'generated code dirty; run make gen' && exit 1)
	@test -z "$$(git ls-files --others --exclude-standard -- gen proto mocks | tee /dev/stderr)" || (echo 'untracked files under gen, proto or mocks; git add them' && exit 1)
	@npx -y @temporal-architect/twf@$(TWF_VERSION) check twf
	@$(TOOL_PATH) helm lint helm/*/ --set sandboxId=check --set taskQueue=sandbox-check
	@go test ./...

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
	MAIN=$$(gh run list -w Main -c "$$(git rev-parse HEAD)" -L 1 --json conclusion --jq '.[0].conclusion // ""'); \
	if [ "$$MAIN" != success ]; then \
		echo "Error: Main has not passed at HEAD, its latest run there reading '$$MAIN'; refusing to tag"; \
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
