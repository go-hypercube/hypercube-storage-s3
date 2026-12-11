# Test the codebase
test:
	@echo "Testing..."
	@go test ./...

lint:
	@echo "Running golangci-lint"
	@golangci-lint run ./...

# Format the codebase using golangci-lint fmt
fmt:
	@echo "Formatting using golangci-lint"
	@golangci-lint fmt ./...

.PHONY: integration
integration:
	@S3_TEST_ENDPOINT="$${S3_TEST_ENDPOINT:-http://127.0.0.1:19000}" AWS_ACCESS_KEY_ID="$${AWS_ACCESS_KEY_ID:-HYPERCUBE}" AWS_SECRET_ACCESS_KEY="$${AWS_SECRET_ACCESS_KEY:-localtest-secret}" go test -count=1 -run TestLive ./...
