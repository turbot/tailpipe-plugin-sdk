#rebuild the protobuf type definitions
protoc:
	protoc -I ./grpc/proto/ ./grpc/proto/plugin.proto --go_out=./grpc/proto/ --go-grpc_out=./grpc/proto/



# The PR test's checks that need no cloud account, the same ones .github/workflows/test-pr.yml runs.
.PHONY: test-pr lint build test
test-pr: lint build test

lint:
	@command -v golangci-lint >/dev/null || { echo "golangci-lint is not installed: see https://golangci-lint.run/welcome/install/ (CI uses v1.64.8)"; exit 1; }
	golangci-lint run --timeout=10m

build:
	go build ./...

test:
	go test -race -count=1 -timeout 900s ./...
