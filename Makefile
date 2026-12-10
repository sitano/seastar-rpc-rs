CARGO ?= cargo

# C++ compiler for the Seastar examples. Override with e.g. `make seastar CXX=g++`.
CXX = clang++

# Interop tests, `bench`, `example` and `dhat` talk to the C++ server from examples/seastar.
SEASTAR_RPC_ADDR ?= 127.0.0.1:10000
SEASTAR_DIR := examples/seastar
# Seastar build mode: release, debug, dev, sanitize or fuzz. Each mode builds
# into its own directory against ~/Projects/seastar/build/<mode> by default.
SEASTAR_MODE ?= debug
SEASTAR_MODES := release debug dev sanitize fuzz
SEASTAR_BUILD := $(SEASTAR_DIR)/build/$(SEASTAR_MODE)

.DEFAULT_GOAL := help
.PHONY: help all build release test test-interop test-interop-server bench fmt fmt-check lint check doc \
	example examples server-examples dhat rust-server seastar seastar-server clean clean-seastar ci \
	$(addprefix seastar-,$(SEASTAR_MODES))

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "} {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

all: fmt-check lint test ## Format check, lint and test

build: ## Build the library, examples and tests
	$(CARGO) build --all-targets

release: ## Build in release mode
	$(CARGO) build --release --all-targets

test: ## Run unit and fake-server tests
	$(CARGO) test

test-interop: ## Run interop tests against the C++ server at SEASTAR_RPC_ADDR
	SEASTAR_RPC_ADDR=$(SEASTAR_RPC_ADDR) $(CARGO) test --test interop -- --ignored

test-interop-server: ## Run the C++ client against the Rust server (needs make seastar)
	SEASTAR_RPC_CLIENT=$(SEASTAR_BUILD)/rpc_client $(CARGO) test --test interop_server -- --ignored

bench: ## Run Rust and C++ client benchmarks against the Rust server and the C++ server at SEASTAR_RPC_ADDR
	SEASTAR_RPC_ADDR=$(SEASTAR_RPC_ADDR) $(CARGO) bench --bench call --bench stream --bench cpp_client

fmt: ## Format the code
	$(CARGO) fmt --all

fmt-check: ## Check formatting
	$(CARGO) fmt --all -- --check

lint: ## Run clippy on all targets and features, warnings are errors
	$(CARGO) clippy --all-targets --all-features -- -D warnings

check: ## Type-check all targets
	$(CARGO) check --all-targets --all-features

doc: ## Build the docs
	$(CARGO) doc --no-deps

example: ## Run the client example, e.g. make example ARGS="2 3 4"
	$(CARGO) run --example client -- --server $(SEASTAR_RPC_ADDR) $(ARGS)

examples: ## Run the calls, concurrent, batches, raw, streaming and serde examples against the C++ server
	for e in client_calls client_concurrent client_batches client_raw client_streaming; do $(CARGO) run --release --example $$e -- $(SEASTAR_RPC_ADDR) || exit 1; done
	$(CARGO) run --release --example client_serde -- --server $(SEASTAR_RPC_ADDR)

server-examples: ## Run the server examples, each with its own server and client in one process
	for e in server_calls server_streaming server_raw server_negotiation; do $(CARGO) run --release --example $$e || exit 1; done

rust-server: ## Run the Rust server with the C++ verb table on SEASTAR_RPC_ADDR
	$(CARGO) run --release --example server -- $(SEASTAR_RPC_ADDR)

dhat: ## Run the client example with heap profiling (writes dhat-heap.json)
	RUSTFLAGS="$$RUSTFLAGS --cfg dhat_heap" $(CARGO) run --example client -- --server $(SEASTAR_RPC_ADDR) $(ARGS)

seastar: ## Build the C++ Seastar server and client in SEASTAR_MODE (default debug), or use seastar-<mode>
	cmake -S $(SEASTAR_DIR) -B $(SEASTAR_BUILD) -G Ninja \
		-DCMAKE_CXX_COMPILER=$(CXX) -DSEASTAR_MODE=$(SEASTAR_MODE)
	cmake --build $(SEASTAR_BUILD)

# seastar-release, seastar-debug, ...: listed explicitly so no pattern rule shadows seastar-server.
$(addprefix seastar-,$(SEASTAR_MODES)):
	$(MAKE) seastar SEASTAR_MODE=$(@:seastar-%=%)

seastar-server: seastar ## Run the C++ Seastar server on the SEASTAR_RPC_ADDR port
	$(SEASTAR_BUILD)/rpc_server --compress true --port $(lastword $(subst :, ,$(SEASTAR_RPC_ADDR)))

ci: fmt-check lint test doc ## Everything CI should run

clean: ## Remove Rust build artifacts
	$(CARGO) clean
	rm -f dhat-heap.json

clean-seastar: ## Remove the C++ Seastar builds of all modes
	rm -rf $(SEASTAR_DIR)/build
