module nsaas/worker

// Go 1.22 keeps the build inside the toolchain shipped by Ubuntu 24.04 and
// installable on the Ubuntu 22.04 nodes from the official tarball.
// The worker is built with CGO_ENABLED=0 only (static binary, no libc coupling).
go 1.22
