# Build the nomad-driver-microsandbox plugin in CI and carry the binary in a
# minimal image. Extract /nomad-driver-microsandbox for the client plugin_dir.
#
# cgo MUST be enabled — the microsandbox SDK loads its embedded native library at runtime, so a C
# compiler is needed at build time, but NO Rust toolchain and NO libkrun. Built
# on Debian 12 (glibc 2.36) so the binary runs on the newer-glibc sandbox hosts.
FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 GOOS=linux GOARCH=amd64 \
    go build -trimpath -o /out/nomad-driver-microsandbox .

FROM debian:12-slim
COPY --from=build /out/nomad-driver-microsandbox /nomad-driver-microsandbox
