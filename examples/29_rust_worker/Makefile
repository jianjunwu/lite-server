BIN := rust_echo_worker
# The server default for backend: rust is bin/<model_name>, so the Cargo
# binary is deployed under the model name rather than its crate name.
DEPLOY := rust_echo
VERSION_DIR := model_repo/rust_echo/1
DEST := $(VERSION_DIR)/bin/$(DEPLOY)
TMP := $(VERSION_DIR)/bin/.$(DEPLOY).tmp

.PHONY: build run clean

build:
	cargo build --release
	mkdir -p $(VERSION_DIR)/bin
	cp target/release/$(BIN) $(TMP)
	mv -f $(TMP) $(DEST)

run: build
	lite-server serve --config server.yaml

clean:
	cargo clean
	rm -rf $(VERSION_DIR)/bin
