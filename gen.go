package agents

// `make proto` and `make mocks` run buf and mockery with the binaries that
// `make install-tools-gen` places in .bin; tools/go.mod pins them.

//go:generate buf generate
//go:generate mockery
