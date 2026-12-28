.PHONY: build test check
build:
	go build -trimpath -o c4-migrate .
test:
	go test -race ./...
	python3 -B -m unittest discover -s tests/live -p 'test_*.py'
check: test
	go vet ./...
	test -z "$$(gofmt -l .)"
	git diff --check
