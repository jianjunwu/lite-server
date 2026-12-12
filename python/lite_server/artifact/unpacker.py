"""Artifact unpacker: validate and extract .lma files."""

from __future__ import annotations

import hashlib
import hmac
import json
import shutil
import zipfile
from pathlib import Path, PurePosixPath
from typing import Callable, Optional, Tuple

from lite_server import _json
from lite_server.artifact.manifest import Manifest
from lite_server.artifact.packer import _PUBLIC_FILE_NAMES, _validate_name


class ArtifactCorruptedError(ValueError):
    """Raised when artifact checksum validation fails."""


class SignatureInvalidError(ValueError):
    """Raised when signature verification fails."""


# The manifest is small by contract. Reading it through the same bounded
# stream as members keeps a crafted archive from materializing an
# arbitrarily large manifest before it can be rejected.
_MANIFEST_MAX_BYTES = 1024 * 1024
_CHUNK_SIZE = 65536


def _read_manifest_bytes(zf: zipfile.ZipFile) -> bytes:
    """Read manifest.json in fixed-size chunks, bounded by the cap."""
    chunks: list[bytes] = []
    total = 0
    with zf.open("manifest.json") as src:
        while chunk := src.read(_CHUNK_SIZE):
            total += len(chunk)
            if total > _MANIFEST_MAX_BYTES:
                raise ArtifactCorruptedError(
                    "manifest.json exceeds the "
                    f"{_MANIFEST_MAX_BYTES}-byte limit"
                )
            chunks.append(chunk)
    return b"".join(chunks)


def _hash_member(zf: zipfile.ZipFile, rel_path: str, entry) -> None:
    """Stream-hash one member and check it against the manifest.

    A small deflate zip bomb expands fully in RAM under ``zf.read()`` before
    any size cap can run, so the member is consumed in fixed-size chunks and
    never materialized whole. Checksum is compared before the declared size
    to keep the existing error precedence.
    """
    try:
        src = zf.open(rel_path)
    except KeyError:
        raise ArtifactCorruptedError(f"File missing in artifact: {rel_path}")
    digest = hashlib.sha256()
    written = 0
    with src:
        while chunk := src.read(_CHUNK_SIZE):
            written += len(chunk)
            digest.update(chunk)
    actual = digest.hexdigest()
    if actual != entry.sha256:
        raise ArtifactCorruptedError(
            f"Checksum mismatch for {rel_path}: "
            f"expected {entry.sha256[:16]}..., got {actual[:16]}..."
        )
    # Declared size is a separate (unhashed) field: verify it against the
    # bytes actually shipped.
    if written != entry.size:
        raise ArtifactCorruptedError(
            f"Size mismatch for {rel_path}: manifest declares "
            f"{entry.size} bytes, archive holds {written}"
        )


def _validate_manifest_layout(manifest: Manifest) -> None:
    """Reject manifest paths that do not match the artifact layout contract.

    The packer writes ``<version_dir>/<rel>`` for model files (version_dir is
    ``<version>`` or ``v<version>``) plus a few public files at the root. The
    server unpacks a .lma flat into its upload staging root and then moves
    every top-level directory into the model repository with swap semantics,
    so a v1 artifact that lists ``2/model.py`` would silently replace version
    2, and an arbitrary root file would overwrite a model-root file. Manifest
    paths are attacker-controlled, so confine each one to the declared
    version directory or the root-file whitelist before any bytes are read.
    """
    allowed_dirs = {manifest.version, f"v{manifest.version}"}
    for rel_path in manifest.files:
        rel = PurePosixPath(rel_path)
        if (rel.is_absolute() or not rel_path or "\\" in rel_path
                or any(part in ("", ".", "..") for part in rel.parts)):
            raise ArtifactCorruptedError(f"Unsafe file path in manifest: {rel_path!r}")
        if len(rel.parts) == 1:
            if rel.parts[0] not in _PUBLIC_FILE_NAMES:
                raise ArtifactCorruptedError(
                    "Artifact file path outside the declared version layout: "
                    f"{rel_path!r} is not a root public file"
                )
        elif rel.parts[0] not in allowed_dirs:
            raise ArtifactCorruptedError(
                "Artifact file path outside the declared version layout: "
                f"{rel_path!r} is not under '{manifest.version}' "
                f"or 'v{manifest.version}'"
            )


def _safe_out_path(extract_dir: Path, rel_path: str) -> Path:
    """Resolve a manifest-declared relative path inside extract_dir.

    The manifest ships inside the artifact, so its file paths are
    attacker-controlled input: reject anything that could escape the
    target directory (absolute paths, ``..`` components, backslashes).
    """
    rel = PurePosixPath(rel_path)
    if (rel.is_absolute() or not rel_path or "\\" in rel_path
            or any(part in ("", ".", "..") for part in rel.parts)):
        raise ArtifactCorruptedError(f"Unsafe file path in manifest: {rel_path!r}")
    out_path = extract_dir / rel_path
    resolved_dir = extract_dir.resolve()
    if not out_path.resolve().is_relative_to(resolved_dir):
        raise ArtifactCorruptedError(f"Unsafe file path in manifest: {rel_path!r}")
    return out_path


def _copy_verified(src, dst, declared_size: int, rel_path: str) -> int:
    """Stream `src` into `dst`, requiring exactly `declared_size` bytes.

    `size` and `sha256` are INDEPENDENT manifest fields. An attacker builds
    an artifact whose manifest under-declares `size` (say 1 byte for a
    10 GiB member) while `sha256` is computed over the real payload — the
    checksum pass in :meth:`ModelUnpacker.validate` says nothing about the
    declared size, so the server's unpacked-size cap (derived from those
    declarations) is bypassed unless the declaration is checked against
    reality. The copy therefore aborts as soon as more bytes than declared
    arrive (the write stays bounded by the declaration) and rejects a
    short stream too.

    Returns the number of bytes written.
    """
    written = 0
    while chunk := src.read(65536):
        written += len(chunk)
        if written > declared_size:
            raise ArtifactCorruptedError(
                f"Size mismatch for {rel_path}: manifest declares "
                f"{declared_size} bytes, archive holds more"
            )
        dst.write(chunk)
    if written != declared_size:
        raise ArtifactCorruptedError(
            f"Size mismatch for {rel_path}: manifest declares "
            f"{declared_size} bytes, archive holds {written}"
        )
    return written


def _verify_manifest_signature(manifest_raw: bytes, manifest: Manifest,
                               verify_key: bytes) -> None:
    """Verify the HMAC over the manifest, failing closed.

    A configured verification key accepts only a *valid* signature. Skipping
    an unsigned manifest would let anyone downgrade a signed-artifact policy
    to no check by deleting the `signature` field."""
    if not manifest.signature:
        raise SignatureInvalidError("Artifact is not signed")
    manifest_dict = _json.loads(manifest_raw)
    manifest_dict.pop("signature", None)
    canonical = json.dumps(manifest_dict, sort_keys=True, separators=(",", ":"))
    expected = hmac.new(verify_key, canonical.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, manifest.signature):
        raise SignatureInvalidError("Artifact signature verification failed")


class ModelUnpacker:
    """Unpack and validate a .lma artifact."""

    def __init__(self, artifact_path: Path | str):
        self.artifact_path = Path(artifact_path)
        self.manifest: Optional[Manifest] = None

    def validate(self, verify_key: Optional[bytes] = None) -> Manifest:
        """Validate manifest, file checksums, and optional signature.

        Returns the parsed Manifest on success.
        Raises ArtifactCorruptedError or SignatureInvalidError on failure.
        """
        if not self.artifact_path.exists():
            raise FileNotFoundError(f"Artifact not found: {self.artifact_path}")

        with zipfile.ZipFile(self.artifact_path, "r") as zf:
            manifest_raw = _read_manifest_bytes(zf).decode("utf-8")
            manifest = Manifest.from_dict(_json.loads(manifest_raw))
            self.manifest = manifest

            # Confine every declared path to the artifact's version layout
            # before hashing or extracting anything.
            _validate_manifest_layout(manifest)

            # Verify file checksums in a streaming pass.
            for rel_path, entry in manifest.files.items():
                _hash_member(zf, rel_path, entry)

            # Verify signature (recompute HMAC over manifest without signature field)
            if verify_key is not None:
                _verify_manifest_signature(manifest_raw, manifest, verify_key)

        return manifest

    def unpack(
        self,
        target_dir: Path | str,
        filter_func: Optional[Callable] = None,
        prepend_name: bool = True,
    ) -> Path:
        """Extract artifact contents to target_dir.

        Args:
            target_dir: Destination directory.
            filter_func: Optional callable(zipinfo) -> bool to filter extracted files.
            prepend_name: If True, prepend manifest.name as top-level directory.

        Returns:
            Path to the extracted model directory.
        """
        target_dir = Path(target_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

        # `_ensure_manifest()` validates checksums and the layout; re-check
        # here so a caller that cached a manifest elsewhere is still bound by
        # the layout contract before anything is written.
        manifest = self._ensure_manifest()
        _validate_manifest_layout(manifest)

        if prepend_name:
            # manifest.name becomes a directory component: reject anything
            # that is not a plain identifier (path traversal guard).
            target_dir = target_dir / _validate_name(manifest.name)
            target_dir.mkdir(parents=True, exist_ok=True)

        with zipfile.ZipFile(self.artifact_path, "r") as zf:
            if filter_func:
                for info in zf.infolist():
                    if filter_func(info):
                        zf.extract(info, target_dir)
            else:
                # Extract exactly what the manifest declares. `extractall()`
                # would also write members the manifest never listed — bytes
                # that `validate()` therefore neither hashed nor signed, so
                # appending an entry to an otherwise-valid (even signed)
                # artifact smuggles a file past both gates. The server shells
                # out to this for repository auto-unpack and for untrusted
                # uploads, and the worker puts the model dir on `sys.path`, so
                # an unlisted `1/json.py` shadows a stdlib import and runs.
                for rel_path, entry in manifest.files.items():
                    out_path = _safe_out_path(target_dir, rel_path)
                    out_path.parent.mkdir(parents=True, exist_ok=True)
                    with zf.open(rel_path) as src, open(out_path, "wb") as dst:
                        _copy_verified(src, dst, entry.size, rel_path)
                # The manifest ships as part of the artifact and the server
                # reads it back after unpacking (model version, declared
                # files). It cannot list itself in `files`, so it is written
                # explicitly — the bytes `validate()` verified the checksums
                # and signature against.
                manifest_out = target_dir / "manifest.json"
                with zf.open("manifest.json") as src, open(manifest_out, "wb") as dst:
                    shutil.copyfileobj(src, dst)

        return target_dir

    def unpack_and_validate(
        self,
        target_dir: Path | str,
        verify_key: Optional[bytes] = None,
        prepend_name: bool = True,
    ) -> Tuple[Manifest, Path]:
        """Extract and validate checksums in a single pass.

        Streams each file from the zip, computes SHA256 on the fly,
        validates against the manifest, and writes to disk — all in one
        read of the zip archive.

        Args:
            target_dir: Destination directory.
            verify_key: Optional HMAC key for signature verification.
            prepend_name: If True, prepend manifest.name as top-level directory.

        Returns:
            Tuple of (validated Manifest, path to extracted model directory).

        Raises:
            ArtifactCorruptedError: If a file is missing or checksum mismatches.
            SignatureInvalidError: If signature verification fails.
        """
        target_dir = Path(target_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

        if not self.artifact_path.exists():
            raise FileNotFoundError(f"Artifact not found: {self.artifact_path}")

        with zipfile.ZipFile(self.artifact_path, "r") as zf:
            manifest_raw = _read_manifest_bytes(zf).decode("utf-8")
            manifest = Manifest.from_dict(_json.loads(manifest_raw))
            self.manifest = manifest

            _validate_manifest_layout(manifest)

            # Signature first: nothing may be written for an artifact whose
            # manifest does not authenticate, and an unsigned manifest is not
            # acceptable when a verification key is configured.
            if verify_key is not None:
                _verify_manifest_signature(manifest_raw, manifest, verify_key)

            if prepend_name:
                extract_dir = target_dir / _validate_name(manifest.name)
            else:
                extract_dir = target_dir
            extract_dir.mkdir(parents=True, exist_ok=True)

            for rel_path, entry in manifest.files.items():
                try:
                    info = zf.getinfo(rel_path)
                except KeyError:
                    raise ArtifactCorruptedError(f"File missing in artifact: {rel_path}")

                # Single pass: stream-read, hash, and write. The declared
                # size bounds the write: a member that ships more bytes than
                # the manifest declares is aborted before the excess is
                # written (see `_copy_verified`).
                h = hashlib.sha256()
                written = 0
                out_path = _safe_out_path(extract_dir, rel_path)
                out_path.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(info) as src, open(out_path, "wb") as dst:
                    while chunk := src.read(65536):
                        written += len(chunk)
                        if written > entry.size:
                            raise ArtifactCorruptedError(
                                f"Size mismatch for {rel_path}: manifest declares "
                                f"{entry.size} bytes, archive holds more"
                            )
                        h.update(chunk)
                        dst.write(chunk)

                actual = h.hexdigest()
                if actual != entry.sha256:
                    raise ArtifactCorruptedError(
                        f"Checksum mismatch for {rel_path}: "
                        f"expected {entry.sha256[:16]}..., got {actual[:16]}..."
                    )
                # Declared size is a separate (unhashed) field: verify it
                # against the bytes actually shipped (see `_copy_verified`).
                if written != entry.size:
                    raise ArtifactCorruptedError(
                        f"Size mismatch for {rel_path}: manifest declares "
                        f"{entry.size} bytes, archive holds {written}"
                    )

        return manifest, extract_dir

    def _ensure_manifest(self) -> Manifest:
        """Return cached manifest, loading it from the artifact if needed."""
        if self.manifest is None:
            self.validate()
        return self.manifest  # type: ignore[return-value]
