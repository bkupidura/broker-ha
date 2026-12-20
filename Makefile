# Run tests
.PHONY: test
test:
	go test -p 1 -shuffle=on -cover -covermode atomic ./...
	go test -cover -tags=integration .

# Format code
.PHONY: vet
vet:
	go fmt ./...
	go vet ./...
	go mod tidy
