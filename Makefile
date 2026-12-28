.PHONY: build test check
build:
	go build -trimpath -o c4-migrate .
test:
	go test -race ./...
check: test
	go vet ./...
	test -z "$$(gofmt -l .)"
	git diff --check
