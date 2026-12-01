"""The reference flow: one galata-fetch, pointed at galata-research's store, and nothing inherited."""

from __future__ import annotations

import pytest

from flows import _runner, reference
from flows.reference import update_the_reference


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = tmp_path / "reference"
    path.mkdir()
    monkeypatch.setattr(reference, "REFERENCE", path)
    # The deployment's own contact file is never read by a test.
    monkeypatch.setattr(reference, "CONTACT_FILE", tmp_path / "no-contact.toml")
    return path


def the_update_is_asked_with_the_store_named(tools, config, store):
    tools.exits("galata-fetch", 0)
    update_the_reference(str(config))
    [call] = tools.calls("galata-fetch")
    assert call["argv"] == ["update"]
    env = {k: v for k, v in call["env"].items() if k not in {"PWD", "SHLVL", "_", "OLDPWD"}}
    assert env == {"GALATA_CONFIG": str(config.resolve()), "PATH": "/usr/bin:/bin", "RUST_LOG": "info", "NO_COLOR": "1",
                   "GALATA_REFERENCE": str(store.resolve())}  # fmt: skip


def no_contact_reaches_the_fetch(tools, config, store, monkeypatch):
    monkeypatch.setenv("GALATA_CONTACT", "someone@example.com")
    tools.exits("galata-fetch", 0)
    update_the_reference(str(config))
    [call] = tools.calls("galata-fetch")
    assert "GALATA_CONTACT" not in call["env"]


def a_failed_day_fails_the_run(tools, config, store):
    tools.exits("galata-fetch", 1)
    with pytest.raises(_runner.Broken, match="galata-fetch exited 1"):
        update_the_reference(str(config))


def a_missing_store_is_refused_before_any_fetch(tools, config, tmp_path, monkeypatch):
    monkeypatch.setattr(reference, "REFERENCE", tmp_path / "nowhere")
    tools.exits("galata-fetch", 0)
    with pytest.raises(_runner.Broken, match="no reference store"):
        update_the_reference(str(config))
    assert tools.calls("galata-fetch") == []


def the_reference_flow_never_holds_the_record():
    assert "galata-record" not in (update_the_reference.options.get("resources") or {})


# ---- the operator's contact (add-jump-risk-signal, design D7) -------------------------------------


@pytest.fixture
def contact_file(tmp_path, monkeypatch):
    path = tmp_path / "reference.local.toml"
    monkeypatch.setattr(reference, "CONTACT_FILE", path)
    return path


def no_file_runs_without_a_contact(tools, config, store, contact_file):
    tools.exits("galata-fetch", 0)
    update_the_reference(str(config))
    [call] = tools.calls("galata-fetch")
    assert "GALATA_CONTACT" not in call["env"]


def the_files_contact_reaches_the_fetch_alone(tools, config, store, contact_file):
    contact_file.write_text('contact = "ops@example.org"\n')
    tools.exits("galata-fetch", 0)
    update_the_reference(str(config))
    [call] = tools.calls("galata-fetch")
    assert call["env"]["GALATA_CONTACT"] == "ops@example.org"
    assert call["env"]["GALATA_REFERENCE"] == str(store.resolve())


def no_returned_or_raised_line_holds_the_contact(tools, config, store, contact_file):
    contact_file.write_text('contact = "ops@example.org"\n')
    tools.exits("galata-fetch", 0, output="asked bls.gov as ops@example.org\n549 events from 7 pages")
    said = update_the_reference(str(config))
    assert "ops@example.org" not in said and "549 events" in said
    tools.exits("galata-fetch", 1, output="bls.gov refused galata-research (contact: ops@example.org)\nday 2026-11-30 failed")
    with pytest.raises(_runner.Broken) as raised:
        update_the_reference(str(config))
    assert "ops@example.org" not in str(raised.value) and "2026-11-30 failed" in str(raised.value)


def an_empty_contact_is_none(contact_file):
    contact_file.write_text('contact = "  "\n')
    assert reference.contact() is None
    contact_file.write_text("other = 1\n")
    assert reference.contact() is None


def the_contact_file_is_untracked():
    import subprocess

    probe = subprocess.run(["git", "check-ignore", "-q", "var/reference.local.toml"], cwd=_runner.REPO)
    assert probe.returncode == 0
