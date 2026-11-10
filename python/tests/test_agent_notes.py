"""Regression tests for the Agent Notes gate.

The gate is dev tooling, but its failure modes are what keeps the decision
records trustworthy: wrong lifecycle, missing alternatives, and resealed
archives must all fail loudly.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
VERIFIER = REPO_ROOT / "tools" / "verify_agent_notes.py"
GENERATOR = REPO_ROOT / "tools" / "new_agent_note.py"

PROPOSED = """# Agent Note: Test proposal

Status: proposed

## Problem

The problem.

## Proposal

The proposal.

## Alternatives considered

**Do nothing.** Rejected because the problem remains.

## Acceptance criteria

The verifier passes.

## Risks

Low.
"""

IMPLEMENTED = """# Agent Note: Test decision

Status: implemented

## Problem

The problem.

## Decision

The decision.

## Alternatives considered

**Do nothing.** Rejected because the problem remains.

## Consequences

The cost.
"""

REJECTED = """# Agent Note: Test rejection

Status: rejected — the premise was falsified

## Problem

The problem.

## Proposal

The proposal.

## Alternatives considered

**Do nothing.** Chosen.
"""

ARCHIVED = """# Agent Note: Archived test

Status: implemented
Archived: 2026-01-02

## Problem

The problem.

## Decision

The decision.

## Alternatives considered

**Do nothing.** Rejected.

## Consequences

The cost.
"""

EMPTY_MANIFEST = '{\n  "version": 1,\n  "files": {}\n}\n'


def scaffold(tmp_path: Path) -> Path:
    root = tmp_path / ".agents" / "notes"
    (root / "archived").mkdir(parents=True)
    (root / "archived" / "AGENTS.md").write_text("# Archived\n", encoding="utf-8")
    (root / "archived" / "manifest.json").write_text(
        EMPTY_MANIFEST, encoding="utf-8"
    )
    return root


def write_note(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def run_verifier(
    root: Path, *args: str, extra_env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("AGENT_NOTES_ARCHIVE_BASE_REF", None)
    if extra_env is not None:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, str(VERIFIER), "--root", str(root), *args],
        capture_output=True,
        text=True,
        env=env,
    )


def test_valid_proposed_note_passes(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "proposed/architecture/2026-01-01-test-proposal.md", PROPOSED)

    result = run_verifier(root)

    assert result.returncode == 0, result.stderr


def test_status_must_match_lifecycle_folder(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "proposed/architecture/2026-01-01-test.md", IMPLEMENTED)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "status grammar" in result.stderr


def test_unknown_class_folder_fails(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "proposed/unknown/2026-01-01-test.md", PROPOSED)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "unknown class folder" in result.stderr


def test_filename_must_be_dated_and_hyphenated(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "proposed/architecture/test.md", PROPOSED)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "filename must be yyyy-mm-dd-topic.md" in result.stderr


def test_alternatives_considered_is_mandatory(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    without_alternatives = PROPOSED.replace(
        "## Alternatives considered\n\n"
        "**Do nothing.** Rejected because the problem remains.\n\n",
        "",
    )
    write_note(
        root, "proposed/architecture/2026-01-01-test.md", without_alternatives
    )

    result = run_verifier(root)

    assert result.returncode == 1
    assert "missing the required `## Alternatives considered` section" in result.stderr


def test_implemented_note_rejects_proposal_heading(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    with_proposal = IMPLEMENTED.replace(
        "## Consequences", "## Proposal\n\nAn old plan.\n\n## Consequences"
    )
    write_note(root, "implemented/architecture/2026-01-01-test.md", with_proposal)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "proposal-era heading" in result.stderr


def test_first_section_must_be_problem(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    no_problem = PROPOSED.replace("## Problem\n\nThe problem.\n\n", "")
    write_note(root, "proposed/architecture/2026-01-01-test.md", no_problem)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "the first section must be `## Problem`" in result.stderr


def test_central_index_is_forbidden(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "INDEX.md", "# Index\n")

    result = run_verifier(root)

    assert result.returncode == 1
    assert "INDEX.md" in result.stderr


def test_rejected_note_requires_a_reason(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    without_reason = REJECTED.replace(
        "Status: rejected — the premise was falsified", "Status: rejected"
    )
    write_note(root, "rejected/architecture/2026-01-01-test.md", without_reason)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "status grammar" in result.stderr


def test_archived_note_must_be_sealed(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "archived/architecture/2026-01-01-archived-test.md", ARCHIVED)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "artifact is not sealed" in result.stderr


def test_seal_archive_extends_manifest_and_then_passes(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(root, "archived/architecture/2026-01-01-archived-test.md", ARCHIVED)

    sealed = run_verifier(root, "--seal-archive")
    assert sealed.returncode == 0, sealed.stderr

    manifest = json.loads((root / "archived" / "manifest.json").read_text())
    assert manifest["version"] == 1
    assert "architecture/2026-01-01-archived-test.md" in manifest["files"]

    verified = run_verifier(root)
    assert verified.returncode == 0, verified.stderr


def test_sealed_archive_cannot_be_modified(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    path = write_note(
        root, "archived/architecture/2026-01-01-archived-test.md", ARCHIVED
    )
    assert run_verifier(root, "--seal-archive").returncode == 0

    path.write_text(ARCHIVED + "\nEdited after sealing.\n", encoding="utf-8")

    verified = run_verifier(root)
    assert verified.returncode == 1
    assert "sealed artifact changed" in verified.stderr

    resealed = run_verifier(root, "--seal-archive")
    assert resealed.returncode == 1
    assert "sealed artifact changed" in resealed.stderr


def test_archived_note_requires_archive_date_line(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    without_date = ARCHIVED.replace("Archived: 2026-01-02\n", "")
    write_note(root, "archived/architecture/2026-01-01-archived-test.md", without_date)

    result = run_verifier(root, "--seal-archive")

    assert result.returncode == 1
    assert "line 4 must be `Archived: yyyy-mm-dd`" in result.stderr


def test_broken_relative_link_fails(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    note = PROPOSED.replace(
        "The problem.", "See [missing](missing.md)."
    )
    write_note(root, "proposed/architecture/2026-01-01-test.md", note)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "broken relative link: missing.md" in result.stderr
    assert "2026-01-01-test.md:" in result.stderr


def test_link_forms_that_must_not_fail(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    (tmp_path / "target.md").write_text("target\n", encoding="utf-8")
    note = PROPOSED.replace(
        "The problem.",
        "Links: [ok](../../../../target.md), "
        "[frag](../../../../target.md#section), "
        "[query](../../../../target.md?x=1), "
        "[anchor](#problem), "
        "[external](https://example.com), "
        "[mail](mailto:test@example.com).\n\n"
        "`[inline](missing-inline.md)`\n\n"
        "```\n[fenced](missing-fenced.md)\n```\n\n"
        "![image](missing-image.png)\n\n"
        "Ref: [target]\n\n[target]: ../../../../target.md",
    )
    write_note(root, "proposed/architecture/2026-01-01-test.md", note)

    result = run_verifier(root)

    assert result.returncode == 0, result.stderr


def test_link_into_archive_passes_when_target_exists(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    write_note(
        root, "archived/architecture/2026-01-01-archived-test.md", ARCHIVED
    )
    assert run_verifier(root, "--seal-archive").returncode == 0
    note = PROPOSED.replace(
        "The problem.",
        "See [old](../../archived/architecture/2026-01-01-archived-test.md).",
    )
    write_note(root, "proposed/architecture/2026-01-01-test.md", note)

    result = run_verifier(root)

    assert result.returncode == 0, result.stderr


def test_broken_reference_definition_fails(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    note = PROPOSED + "\n[missing]: ../../../../missing.md\n"
    write_note(root, "proposed/architecture/2026-01-01-test.md", note)

    result = run_verifier(root)

    assert result.returncode == 1
    assert "broken relative link: ../../../../missing.md" in result.stderr


def test_ci_baseline_prevents_resealing_an_archived_note(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    note = write_note(
        root, "archived/architecture/2026-01-01-archived-test.md", ARCHIVED
    )
    assert run_verifier(root, "--seal-archive").returncode == 0
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "-A"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(tmp_path),
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-q",
            "-m",
            "base",
        ],
        check=True,
    )
    base = subprocess.run(
        ["git", "-C", str(tmp_path), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    # Simulate a PR that rewrites a frozen note and updates its manifest hash.
    note.write_text(ARCHIVED.replace("The problem.", "Rewritten."), encoding="utf-8")
    digest = "sha256:" + hashlib.sha256(note.read_bytes()).hexdigest()
    (root / "archived" / "manifest.json").write_text(
        json.dumps(
            {
                "version": 1,
                "files": {"architecture/2026-01-01-archived-test.md": digest},
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    result = run_verifier(
        root, extra_env={"AGENT_NOTES_ARCHIVE_BASE_REF": base}
    )

    assert result.returncode == 1
    assert "sealed artifact was resealed" in result.stderr


def test_generator_creates_a_valid_note(tmp_path: Path) -> None:
    root = scaffold(tmp_path)
    for name in ("TEMPLATE.proposed.md", "TEMPLATE.implemented.md"):
        (root / name).write_text(
            (REPO_ROOT / ".agents" / "notes" / name).read_text(encoding="utf-8"),
            encoding="utf-8",
        )

    result = subprocess.run(
        [
            sys.executable,
            str(GENERATOR),
            "proposed",
            "architecture",
            "my-topic",
            "--date",
            "2026-01-01",
            "--root",
            str(root),
        ],
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    note = root / "proposed" / "architecture" / "2026-01-01-my-topic.md"
    assert note.is_file()
    assert run_verifier(root).returncode == 0
