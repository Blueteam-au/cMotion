.PHONY: build check
build:
	go build -trimpath -o bin/cmotion .
	cp LICENSE NOTICE bin/
	ln -sf cmotion bin/c4-migrate
	@if ! test bin/cmotion -ef bin/cMotion; then ln -sf cmotion bin/cMotion; fi

check:
	go vet ./...
	test -z "$$(gofmt -l main.go internal)"
	git diff --check
