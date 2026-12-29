.PHONY: build test check
build:
	go build -trimpath -o cmotion .
	ln -sf cmotion c4-migrate
	@if ! test cmotion -ef cMotion; then ln -sf cmotion cMotion; fi
test:
	go test -race ./...
	python3 -B -m unittest discover -s tests/live -p 'test_*.py'
check: test
	go vet ./...
	test -z "$$(gofmt -l .)"
	git diff --check
