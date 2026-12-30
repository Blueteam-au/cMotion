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
	go test -tags cmotion_postexit ./kubernetes/internal/postexit ./kubernetes/cmd/cmotion-decision ./kubernetes/cmd/cmotion-runc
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

# Restore-only handler for disposable K3s workers. Never the default runtime.
.PHONY: native-runtime
native-runtime:
	go build -trimpath -buildvcs=false -o bin/native-runtime/kubectl-cmotion ./kubernetes/cmd/kubectl-cmotion
	go build -trimpath -buildvcs=false -o bin/native-runtime/cmotion-decision ./kubernetes/cmd/cmotion-decision
	go build -trimpath -buildvcs=false -o bin/native-runtime/cmotion-request ./kubernetes/cmd/cmotion-request
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-runtime/linux-$(NATIVE_ARCH)/cmotion-runc ./kubernetes/cmd/cmotion-runc
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-runtime/linux-$(NATIVE_ARCH)/cmotion-gate ./kubernetes/cmd/cmotion-gate
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-runtime/linux-$(NATIVE_ARCH)/cmotion-replica ./kubernetes/cmd/cmotion-replica
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-runtime/linux-$(NATIVE_ARCH)/cmotion-mounts ./kubernetes/cmd/cmotion-mounts
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -trimpath -buildvcs=false -o bin/native-runtime/linux-$(NATIVE_ARCH)/cmotion-worker ./kubernetes/cmd/cmotion-worker
	cp LICENSE NOTICE bin/native-runtime/

# The read-only CRI client has its own dependency graph and release path.
.PHONY: native-cri check-cri
native-cri:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -C kubernetes/cri -mod=readonly -trimpath -buildvcs=false -o ../../bin/native-cri/linux-$(NATIVE_ARCH)/cmotion-cri .
	cp LICENSE NOTICE bin/native-cri/
	cd kubernetes/cri && CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) bash notices.sh > ../../bin/native-cri/linux-$(NATIVE_ARCH)/THIRD_PARTY_NOTICES

check-cri:
	cd kubernetes/cri && go mod verify && go test -mod=readonly -race -vet=all ./...

# Optional, independently packaged read-only CSI observer.
.PHONY: native-csi check-csi
native-csi:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) go build -C kubernetes/csi -mod=readonly -trimpath -buildvcs=false -o ../../bin/native-csi/linux-$(NATIVE_ARCH)/cmotion-csi .
	cp LICENSE NOTICE bin/native-csi/
	cd kubernetes/csi && CGO_ENABLED=0 GOOS=linux GOARCH=$(NATIVE_ARCH) bash ../cri/notices.sh > ../../bin/native-csi/linux-$(NATIVE_ARCH)/THIRD_PARTY_NOTICES

check-csi:
	cd kubernetes/csi && go mod verify && go test -mod=readonly -race -vet=all ./...
