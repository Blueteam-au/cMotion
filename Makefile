.PHONY: build check kubernetes kubernetes-linux
build:
	go build -trimpath -o bin/cmotion .
	cp LICENSE NOTICE bin/
	ln -sf cmotion bin/c4-migrate
	@if ! test bin/cmotion -ef bin/cMotion; then ln -sf cmotion bin/cMotion; fi

kubernetes:
	go build -trimpath -o bin/cmotion-operator ./kubernetes/cmd/cmotion-operator
	go build -trimpath -o bin/kubectl-cmotion ./kubernetes/cmd/kubectl-cmotion

kubernetes-linux: export CGO_ENABLED = 0
kubernetes-linux: export GOOS = linux
kubernetes-linux: export GOARCH = amd64
kubernetes-linux:
	go build -trimpath -buildvcs=false -o bin/cmotion-linux .
	go build -trimpath -buildvcs=false -o bin/cmotion-operator-linux ./kubernetes/cmd/cmotion-operator
	go build -trimpath -buildvcs=false -o bin/kubectl-cmotion-linux ./kubernetes/cmd/kubectl-cmotion
	cp LICENSE NOTICE bin/

check:
	go vet ./...
	go test ./...
	test -z "$$(gofmt -l main.go internal kubernetes)"
	git diff --check

# Experimental binaries live outside the existing host release bundle.
.PHONY: native-lab
NATIVE_ARCH ?= amd64
native-lab:
	go build -trimpath -buildvcs=false -o bin/native-lab/kubectl-cmotion ./kubernetes/cmd/kubectl-cmotion
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-lab/linux-$(NATIVE_ARCH)/motion ./kubernetes/cmd/cmotion-lab
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-lab/linux-$(NATIVE_ARCH)/kubectl-cmotion ./kubernetes/cmd/kubectl-cmotion
	cp LICENSE NOTICE bin/native-lab/
