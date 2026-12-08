module nsaas/worker

// Go 1.22 keeps the build inside the toolchain shipped by Ubuntu 24.04 and
// installable on the Ubuntu 22.04 nodes from the official tarball.
// The worker is built with CGO_ENABLED=0 only (static binary, no libc coupling).
go 1.22

require (
	github.com/klauspost/compress v1.17.11
	golang.org/x/sys v0.28.0
	gopkg.in/yaml.v3 v3.0.1
)
