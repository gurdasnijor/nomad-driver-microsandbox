# Build the microsandbox Nomad task driver.
#
# cgo MUST be enabled: the microsandbox SDK uses a cgo dlopen shim to load
# libkrun at runtime. No Rust toolchain or libkrun is needed at BUILD time
# (the library is downloaded to MSB_HOME on first use), but a C compiler is.

BINARY  := nomad-driver-microsandbox
GOOS    ?= linux
GOARCH  ?= amd64

.PHONY: build vet test clean

build:
	CGO_ENABLED=1 GOOS=$(GOOS) GOARCH=$(GOARCH) go build -o $(BINARY) .

# Host-native build (e.g. on the Nomad client during an Ansible deploy).
build-native:
	CGO_ENABLED=1 go build -o $(BINARY) .

vet:
	CGO_ENABLED=1 go vet ./...

test:
	CGO_ENABLED=1 go test ./...

clean:
	rm -f $(BINARY)
