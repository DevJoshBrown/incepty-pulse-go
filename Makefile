SHELL := /bin/bash
.DEFAULT_GOAL := check

# Pinned tool versions, installed into ./bin (the same versions Pulse uses).
STATICCHECK_VERSION := v0.8.2
GOSEC_VERSION       := v2.30.0
GOVULNCHECK_VERSION := v1.9.0

BIN         := $(CURDIR)/bin
STATICCHECK := $(BIN)/staticcheck-$(STATICCHECK_VERSION)
GOSEC       := $(BIN)/gosec-$(GOSEC_VERSION)
GOVULNCHECK := $(BIN)/govulncheck-$(GOVULNCHECK_VERSION)

.PHONY: check fmt fmt-check lint vuln test tools clean

## check: everything CI runs. Must pass before opening a pull request.
check: fmt-check lint vuln test

## fmt: format in place
fmt:
	gofmt -w .

## fmt-check: fail if anything is unformatted
fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

## lint: go vet + staticcheck + gosec
lint: $(STATICCHECK) $(GOSEC)
	go vet ./...
	$(STATICCHECK) ./...
	$(GOSEC) -quiet ./...

## vuln: govulncheck
vuln: $(GOVULNCHECK)
	$(GOVULNCHECK) ./...

## test: race-enabled tests
test:
	go test -race ./...

## tools: install the pinned tools
tools: $(STATICCHECK) $(GOSEC) $(GOVULNCHECK)

$(STATICCHECK):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) && mv $(BIN)/staticcheck $@

$(GOSEC):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION) && mv $(BIN)/gosec $@

$(GOVULNCHECK):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) && mv $(BIN)/govulncheck $@

clean:
	rm -rf bin
