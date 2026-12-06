BIN := rust_echo_worker
VERSION_DIR := model_repo/rust_echo/1
DEST := $(VERSION_DIR)/bin/$(BIN)
TMP := $(VERSION_DIR)/bin/.$(BIN).tmp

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
