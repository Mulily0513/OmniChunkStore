# Protocol generation

The five schemas in this directory define the wire protocol. Use
`make proto-go` when a Go-facing schema changes, and include the updated
Go bindings in the same change. `make proto-check` compares the checked-in
bindings with an isolated regeneration and rejects obsolete generated files
in the binding directories. The generators use protobuf 3.12.4 and gogo
protobuf v1.3.2 built with Go 1.25.10. The project Docker build image pins the C++ gRPC generator
to the matching Jammy package.

CMake 3.20 or later generates C++ bindings under its build directory. Monitor, omnistorectl and
the Go SDK can build directly from the checked-in Go bindings:

```sh
make monitor omnistorectl sdk
make deps
make chunkserver
```
