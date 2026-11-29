default:
    @just --list

# Type check the library, the binary and every test target.
check:
    cargo check --tests

# Fail on clippy warnings in every target.
lint:
    cargo clippy --tests -- -D warnings

# Use nextest when it is installed, otherwise the built in test runner.
test:
    if command -v cargo-nextest >/dev/null 2>&1; then cargo nextest run; else cargo test --tests; fi

# Everything a change should pass before it lands.
all: check lint test
