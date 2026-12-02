//go:build tools

// Package tools pins the external binaries CI builds. It is never
// imported; the build tag keeps it out of ordinary builds while still
// making the import a real dependency Dependabot can see and bump.
package tools

import (
	// nfpm: builds the RPM and DEB packages (`make rpm`, `make deb`).
	_ "github.com/goreleaser/nfpm/v2/cmd/nfpm"
)
