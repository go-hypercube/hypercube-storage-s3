.PHONY: test race lint fmt integration ci-check ci-test

# Test the codebase
test:
	@echo "Testing..."
	@go test ./...

# Test the codebase with race
race:
	@echo "Testing..."
	@go test -race -count=1 -timeout=5m ./...

lint:
	@echo "Running golangci-lint"
	@golangci-lint run ./...

# Format the codebase using golangci-lint fmt
fmt:
	@echo "Formatting using golangci-lint"
	@golangci-lint fmt ./...

integration:
	@S3_TEST_ENDPOINT="$${S3_TEST_ENDPOINT:-http://127.0.0.1:19000}" AWS_ACCESS_KEY_ID="$${AWS_ACCESS_KEY_ID:-HYPERCUBE}" AWS_SECRET_ACCESS_KEY="$${AWS_SECRET_ACCESS_KEY:-localtest-secret}" go test -count=1 -run TestLive ./...

# Check this repository using the dependency revisions declared by its CI.
ci-check:
	python3 scripts/ci-local.py --repo .

# Check this repository using the dependency revisions declared by its CI.
ci-test:
	python3 scripts/ci-local.py --repo . --full
