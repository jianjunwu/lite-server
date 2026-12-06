"""Tests for the generated Rust deploy helper (deploy.py).

The helper replaces the old ``cp target/release/<bin> model_repo/.../bin``
step: it copies the built executable under a content-addressed name (never
overwriting a file a running worker may still execute) and atomically
switches the config.yaml ``backend_executable`` line, which the server file
watcher turns into a model reload.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from lite_server.init.generator import ProjectGenerator

MODEL = "my_model"
HASH_NAME = re.compile(rf"^{MODEL}-[0-9a-f]{{12}}(\.exe)?$")


def _generate(tmp_path: Path) -> Path:
    gen = ProjectGenerator("rustproj", tmp_path, model_name=MODEL, template="rust")
    return gen.generate()


def _write_binary(root: Path, data: bytes, name: str = MODEL) -> Path:
    target = root / "target" / "release"
    target.mkdir(parents=True, exist_ok=True)
    binary = target / name
    binary.write_bytes(data)
    binary.chmod(0o755)
    return binary


def _run_deploy(root: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "deploy.py", *args],
        cwd=root,
        capture_output=True,
        text=True,
    )


def _version_dir(root: Path) -> Path:
    return root / "model_repo" / MODEL / "1"


def _config_backend_executable(root: Path) -> str:
    for line in (_version_dir(root) / "config.yaml").read_text().splitlines():
        if line.startswith("backend_executable:"):
            return line.split(":", 1)[1].strip()
    raise AssertionError("backend_executable line missing")


def _deployed_files(root: Path) -> list[Path]:
    bin_dir = _version_dir(root) / "bin"
    if not bin_dir.exists():
        return []
    return sorted(p for p in bin_dir.iterdir() if p.is_file())


class TestInitialDeploy:
    def test_copies_binary_and_switches_config(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1-bytes")

        result = _run_deploy(root)

        assert result.returncode == 0, result.stderr
        deployed = _deployed_files(root)
        assert len(deployed) == 1
        assert HASH_NAME.match(deployed[0].name), deployed[0].name
        assert deployed[0].read_bytes() == b"v1-bytes"
        assert _config_backend_executable(root) == f"bin/{deployed[0].name}"

    def test_other_config_lines_are_preserved(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")

        assert _run_deploy(root).returncode == 0

        text = (_version_dir(root) / "config.yaml").read_text()
        for line in ("backend: rust", "hot_reload: true"):
            assert line in text
        # The generated scaffold carries no worker manifest.
        assert "backend_manifest" not in text

    @pytest.mark.skipif(os.name == "nt", reason="POSIX executable bit")
    def test_deployed_binary_keeps_executable_bit(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")

        assert _run_deploy(root).returncode == 0

        assert os.access(_deployed_files(root)[0], os.X_OK)


class TestRebuild:
    def test_changed_bytes_create_a_new_file_without_overwriting(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")
        assert _run_deploy(root).returncode == 0
        first = _deployed_files(root)[0]

        _write_binary(root, b"v2-different")
        result = _run_deploy(root)

        assert result.returncode == 0, result.stderr
        deployed = _deployed_files(root)
        assert len(deployed) == 2
        # The old executable is untouched — a running worker may still use it.
        assert first.read_bytes() == b"v1"
        new = next(p for p in deployed if p != first)
        assert _config_backend_executable(root) == f"bin/{new.name}"
        assert new.read_bytes() == b"v2-different"

    def test_same_bytes_redeploy_is_idempotent(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")
        assert _run_deploy(root).returncode == 0
        config_before = (_version_dir(root) / "config.yaml").read_text()

        result = _run_deploy(root)

        assert result.returncode == 0, result.stderr
        assert "already active" in result.stdout
        assert len(_deployed_files(root)) == 1
        # No rewrite when nothing changed — a rewrite would trigger a
        # spurious watcher reload.
        assert (_version_dir(root) / "config.yaml").read_text() == config_before


class TestWindowsExe:
    def test_exe_suffix_is_preserved(self, tmp_path):
        root = _generate(tmp_path)
        # Cargo on Windows produces <bin>.exe; the default --binary path has
        # no suffix, so the helper must resolve and keep the .exe name.
        _write_binary(root, b"windows-bytes", name=f"{MODEL}.exe")

        result = _run_deploy(root)

        assert result.returncode == 0, result.stderr
        deployed = _deployed_files(root)
        assert len(deployed) == 1
        assert deployed[0].name.endswith(".exe")
        assert HASH_NAME.match(deployed[0].name), deployed[0].name
        assert _config_backend_executable(root) == f"bin/{deployed[0].name}"


class TestFailLoudly:
    def test_missing_binary_fails(self, tmp_path):
        root = _generate(tmp_path)

        result = _run_deploy(root)

        assert result.returncode != 0
        assert "not found" in result.stderr
        assert _deployed_files(root) == []

    def test_missing_config_fails(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")
        (_version_dir(root) / "config.yaml").unlink()

        result = _run_deploy(root)

        assert result.returncode != 0
        assert "config" in result.stderr

    def test_config_without_backend_executable_fails(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")
        config = _version_dir(root) / "config.yaml"
        config.write_text("backend: rust\nstream: false\n")

        result = _run_deploy(root)

        assert result.returncode != 0
        assert "backend_executable" in result.stderr

    def test_duplicate_backend_executable_lines_fail(self, tmp_path):
        root = _generate(tmp_path)
        _write_binary(root, b"v1")
        config = _version_dir(root) / "config.yaml"
        with config.open("a") as fh:
            fh.write(f"backend_executable: bin/{MODEL}\n")

        result = _run_deploy(root)

        assert result.returncode != 0
        assert "exactly one backend_executable" in result.stderr


class TestGeneratedProjectWiring:
    """The generated project routes `make build` through deploy.py."""

    def test_deploy_py_is_generated_and_compiles(self, tmp_path):
        root = _generate(tmp_path)
        deploy = root / "deploy.py"
        assert deploy.exists()
        compile(deploy.read_text(), str(deploy), "exec")

    def test_makefile_uses_deploy_helper_not_cp(self, tmp_path):
        root = _generate(tmp_path)
        text = (root / "Makefile").read_text()
        assert "deploy.py" in text
        assert "cp target/release" not in text

    def test_config_enables_config_scoped_hot_reload(self, tmp_path):
        """The config watcher reloads the model on the backend_executable
        switch; patterns are scoped to config.yaml so copying a binary into
        bin/ does not reload before the switch."""
        root = _generate(tmp_path)
        text = (_version_dir(root) / "config.yaml").read_text()
        assert "hot_reload: true" in text
        assert "hot_reload_patterns:" in text
        assert "- config.yaml" in text
