"""Behavioural tests for cache-disk swaps."""

from __future__ import annotations

import shutil
import time
from pathlib import Path

import pytest

from app.cache import CacheManager, Conflict
from tests.conftest import wait_until


def layer_state(manager, digest):
    return next(l for l in manager.state()["layers"] if l["digest"] == digest)


def order_state(manager, order_id):
    return next(o for o in manager.state()["orders"] if o["id"] == order_id)


def image_state(manager, name):
    return next(i for i in manager.state()["images"] if i["name"] == name)


def slide_state(manager):
    return manager.state()["disk"]["current"]


def wait_slide(manager, statuses=("done", "failed"), timeout=15.0):
    return wait_until(
        lambda: slide_state(manager) and slide_state(manager)["status"] in statuses,
        timeout=timeout,
    )


def test_swap_copies_every_complete_layer_and_makes_old_removable(build):
    manager, catalog = build(
        {"base": (5000, 1), "web": (3000, 2)},
        {"app": ["base", "web"]},
        quota=100_000,
    )
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    old_dir, new_dir = manager.old_disk_dir, manager.new_disk_dir

    result = manager.start_disk_swap()
    assert result["status"] in ("copying", "switching")
    wait_slide(manager)
    slide = slide_state(manager)
    assert slide["status"] == "done"
    disk = manager.state()["disk"]
    assert disk["active"] == "new"
    assert disk["layers_dir"] == str(new_dir / "layers")
    assert disk["removable_dir"] == str(old_dir)

    # Every complete layer exists byte-for-byte on the replacement disk, and
    # the cache still reports the image as complete.
    for spec in catalog.layers.values():
        on_new = new_dir / "layers" / f"{spec.hex}.layer"
        assert on_new.is_file()
        assert on_new.read_bytes() == spec.source.read_bytes()
    assert image_state(manager, "app")["complete"] is True
    assert manager.state()["complete_images"] == ["app"]
    # The old disk is still intact; it is only removable once switched.
    assert (old_dir / "layers" / f"{catalog.layers['base'].hex}.layer").is_file()


def test_swap_with_paused_layer_keeps_progress_and_finishes_on_new_disk(build):
    manager, catalog = build(
        {"base": (200_000, 1), "web": (100_000, 2)},
        {"app": ["base", "web"]},
        quota=10_000_000,
        chunk=1000,
        delay_ms=2,
    )
    base = catalog.layers["base"]
    manager.request_pull("app")
    manager.pause_layer(base.digest, after_bytes=40_000)
    wait_until(lambda: layer_state(manager, base.digest)["state"] == "paused")
    wait_until(lambda: layer_state(manager, catalog.layers["web"].digest)["state"] == "complete")
    paused_bytes = layer_state(manager, base.digest)["bytes_done"]
    assert 0 < paused_bytes < base.size_bytes

    manager.start_disk_swap()
    wait_slide(manager)
    assert slide_state(manager)["status"] == "done"
    # The paused copy was not restarted or truncated by the swap.
    paused = layer_state(manager, base.digest)
    assert paused["state"] == "paused"
    assert paused["bytes_done"] == paused_bytes
    # Its temp partial still lives on the working volume.
    assert (manager.tmp_dir / f"{base.hex}.part").is_file()
    # Already-complete layers are available on the replacement disk.
    assert (manager.new_disk_dir / "layers" / f"{catalog.layers['web'].hex}.layer").is_file()

    manager.resume_layer(base.digest)
    wait_until(lambda: image_state(manager, "app")["complete"])
    # The layer that finished after the swap landed only on the new disk.
    new_file = manager.new_disk_dir / "layers" / f"{base.hex}.layer"
    old_file = manager.old_disk_dir / "layers" / f"{base.hex}.layer"
    assert new_file.is_file()
    assert not old_file.exists()
    assert manager.state()["disk"]["active"] == "new"


def test_after_swap_restart_with_old_disk_removed_restores_cache(build):
    manager, catalog = build(
        {"base": (4000, 1), "web": (4000, 2)},
        {"app": ["base", "web"], "small": ["base"]},
        quota=100_000,
    )
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    manager.set_retained("app", True)

    manager.start_disk_swap()
    wait_slide(manager)
    assert slide_state(manager)["status"] == "done"

    # The operator physically detaches the old disk and restarts the process.
    shutil.rmtree(manager.old_disk_dir)
    reopened = CacheManager(catalog, manager.settings)
    state = reopened.state()
    assert state["disk"]["active"] == "new"
    assert "app" in state["complete_images"]
    assert image_state(reopened, "app")["complete"] is True
    assert image_state(reopened, "app")["retained"] is True
    # A new pull of a layer that needs no bytes also works after the restart.
    reopened.request_pull("small")
    wait_until(lambda: image_state(reopened, "small")["complete"])


def test_swap_failure_during_copy_keeps_old_disk_and_orders(build, monkeypatch):
    manager, catalog = build(
        {"base": (200_000, 1), "web": (200_000, 2)},
        {"app": ["base", "web"], "next": ["web"]},
        quota=10_000_000,
        chunk=2000,
        delay_ms=2,
    )
    manager.request_pull("app")
    manager.pause_layer(catalog.layers["base"].digest)
    wait_until(lambda: layer_state(manager, catalog.layers["base"].digest)["state"] == "paused")
    wait_until(lambda: layer_state(manager, catalog.layers["web"].digest)["state"] == "complete")
    old_dir = manager.old_disk_dir
    # A second in-flight order reuses the already complete layer.
    manager.request_pull("next")
    wait_until(lambda: order_state(manager, "P-0002")["status"] == "ready")
    old_files = sorted(p.name for p in (old_dir / "layers").glob("*.layer"))

    import app.cache as cache_mod

    def broken_copy(src, dst, *args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(cache_mod.shutil, "copyfile", broken_copy)
    manager.start_disk_swap()
    wait_slide(manager)
    slide = slide_state(manager)
    assert slide["status"] == "failed"
    assert "失败" in slide["error"]
    # Old disk is still active and untouched; the cache is still usable.
    disk = manager.state()["disk"]
    assert disk["active"] == "old"
    assert disk["removable_dir"] is None
    assert sorted(p.name for p in (old_dir / "layers").glob("*.layer")) == old_files
    assert layer_state(manager, catalog.layers["web"].digest)["state"] == "complete"
    # In-flight orders are still there and can proceed after release.
    order_id = manager.state()["orders"][0]["id"]
    assert order_state(manager, order_id)["status"] == "pulling"
    monkeypatch.undo()
    manager.resume_layer(catalog.layers["base"].digest)
    wait_until(lambda: order_state(manager, order_id)["status"] == "ready")
    # And new pulls are accepted again, still on the old disk.
    manager.request_pull("next")
    wait_until(lambda: order_state(manager, "P-0003")["status"] == "ready")
    assert manager.state()["disk"]["active"] == "old"


def test_switch_persist_failure_keeps_old_disk_active(build, monkeypatch):
    manager, catalog = build(
        {"base": (4000, 1)}, {"app": ["base"]}, quota=100_000
    )
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])

    real_save = manager._save_disk_state_locked
    calls = {"n": 0}

    def flaky_save():
        calls["n"] += 1
        # Let the start-of-swap record and the pre-switch record persist, then
        # fail exactly when committing the new active disk.
        if calls["n"] >= 3:
            raise OSError("control volume busy")
        return real_save()

    monkeypatch.setattr(manager, "_save_disk_state_locked", flaky_save)
    manager.start_disk_swap()
    wait_slide(manager)
    slide = slide_state(manager)
    assert slide["status"] == "failed"
    assert "切换" in slide["error"]
    assert manager.state()["disk"]["active"] == "old"
    assert image_state(manager, "app")["complete"] is True
    # The persisted control state still points at the old disk.
    reopened = CacheManager(catalog, manager.settings)
    assert reopened.state()["disk"]["active"] == "old"


def test_swap_with_running_copy_parks_it_between_chunks(build, monkeypatch):
    manager, catalog = build(
        {"big": (400_000, 9), "base": (500_000, 1)},
        {"pre": ["big"], "app": ["base"]},
        quota=10_000_000, chunk=500, delay_ms=5,
    )
    # One complete layer gives the swap real work to do.
    manager.request_pull("pre")
    wait_until(lambda: image_state(manager, "pre")["complete"])
    manager.request_pull("app")
    wait_until(lambda: layer_state(manager, catalog.layers["base"].digest)["bytes_done"] > 0)

    import threading

    import app.cache as cache_mod

    entered = threading.Event()
    release = threading.Event()
    real_copy = shutil.copyfile
    observed = {}

    def slow_copy(src, dst, *args, **kwargs):
        if Path(src).name.startswith(catalog.layers["big"].hex):
            entered.set()
            release.wait(timeout=10)
        return real_copy(src, dst, *args, **kwargs)

    monkeypatch.setattr(cache_mod.shutil, "copyfile", slow_copy)
    manager.start_disk_swap()
    assert entered.wait(timeout=10)
    job = manager._layers[catalog.layers["base"].digest].job
    # The running copy is parked on the working volume; the swap is moving
    # files and the copy's byte count does not advance.
    assert job.parked.is_set()
    parked_bytes = job.bytes_done
    assert parked_bytes > 0
    # While the swap moves files the parked copy performs no writes at all.
    time.sleep(0.15)
    assert job.parked.is_set()
    assert job.bytes_done == parked_bytes
    release.set()
    wait_slide(manager)
    assert slide_state(manager)["status"] == "done"
    # The copy never rewound: it continues from the parked byte offset (it may
    # already have written the next chunk by the time the swap reports done)
    # and publishes on the replacement disk without a manual resume.
    assert job.bytes_done is None or job.bytes_done >= parked_bytes
    wait_until(lambda: image_state(manager, "app")["complete"])
    assert (manager.new_disk_dir / "layers" / f"{catalog.layers['base'].hex}.layer").is_file()
    assert not (manager.old_disk_dir / "layers" / f"{catalog.layers['base'].hex}.layer").exists()


def test_second_swap_is_refused(build):
    manager, catalog = build({"base": (100, 1)}, {"app": ["base"]}, quota=10_000)
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    manager.start_disk_swap()
    wait_slide(manager)
    with pytest.raises(Conflict):
        manager.start_disk_swap()
    assert manager.state()["disk"]["can_swap"] is False


def test_pulls_paused_during_swap_but_orders_visible(build, monkeypatch):
    manager, catalog = build(
        {"big": (400_000, 9), "base": (300_000, 1)},
        {"pre": ["big"], "app": ["base"]},
        quota=10_000_000, chunk=1000, delay_ms=3,
    )
    manager.request_pull("pre")
    wait_until(lambda: image_state(manager, "pre")["complete"])
    manager.request_pull("app")
    manager.pause_layer(catalog.layers["base"].digest)
    wait_until(lambda: layer_state(manager, catalog.layers["base"].digest)["state"] == "paused")

    import threading

    import app.cache as cache_mod

    entered = threading.Event()
    release = threading.Event()
    real_copy = shutil.copyfile

    def slow_copy(src, dst, *args, **kwargs):
        if Path(src).name.startswith(catalog.layers["big"].hex):
            entered.set()
            release.wait(timeout=10)
        return real_copy(src, dst, *args, **kwargs)

    monkeypatch.setattr(cache_mod.shutil, "copyfile", slow_copy)
    manager.start_disk_swap()
    assert entered.wait(timeout=10)
    # While the swap runs, orders remain queryable and new pulls are refused.
    state = manager.state()
    assert len(state["orders"]) == 2
    assert state["disk"]["accepting_pulls"] is False
    with pytest.raises(Conflict):
        manager.request_pull("app")
    release.set()
    wait_slide(manager)
    assert manager.state()["disk"]["accepting_pulls"] is True


def test_swap_waits_for_finalizing_layer_then_moves_it(build):
    """A layer already committed to verification finishes on the old disk and
    is still migrated, so it cannot be lost by the switch."""
    import threading

    manager, catalog = build(
        {"base": (60_000, 1)}, {"app": ["base"]},
        quota=1_000_000, chunk=60_000, delay_ms=0,
    )
    entered = threading.Event()
    release = threading.Event()
    from app import cache as cache_mod

    original = cache_mod.hashlib.sha256

    class SlowHash:
        def __init__(self):
            self._inner = original()

        def update(self, data):
            self._inner.update(data)

        def hexdigest(self):
            entered.set()
            release.wait(timeout=10)
            return self._inner.hexdigest()

    real_sha = cache_mod.hashlib.sha256
    cache_mod.hashlib.sha256 = lambda: SlowHash()
    try:
        manager.request_pull("app")
        assert entered.wait(timeout=10)
        manager.start_disk_swap()
        # The swap must not switch while this copy is still finalizing.
        import time

        time.sleep(0.3)
        assert slide_state(manager)["status"] == "copying"
        assert manager.state()["disk"]["active"] == "old"
    finally:
        release.set()
        cache_mod.hashlib.sha256 = real_sha
    wait_slide(manager)
    assert slide_state(manager)["status"] == "done"
    assert image_state(manager, "app")["complete"] is True
    assert (manager.new_disk_dir / "layers" / f"{catalog.layers['base'].hex}.layer").is_file()


def test_retain_and_pull_during_swap_lifecycle(build, monkeypatch):
    """Retain is unaffected by a swap, and swaps are refused once switched."""
    manager, catalog = build(
        {"base": (4000, 1)}, {"app": ["base"]}, quota=100_000
    )
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    manager.set_retained("app", True)
    manager.start_disk_swap()
    wait_slide(manager)
    assert slide_state(manager)["status"] == "done"
    assert image_state(manager, "app")["retained"] is True
    # After the switch the old mount is removable; there is no third disk.
    with pytest.raises(Conflict):
        manager.start_disk_swap()
    # Retain can still be toggled on the new disk.
    manager.set_retained("app", False)
    assert image_state(manager, "app")["retained"] is False


def test_publish_crosses_filesystem_boundary(build, monkeypatch):
    """Temp partials are on the work volume, final layers on a cache disk.

    Docker mounts those as separate filesystems, so publishing must survive a
    rename that raises EXDEV.
    """
    import errno
    import os as os_mod

    manager, catalog = build(
        {"base": (50_000, 1)}, {"app": ["base"]}, quota=1_000_000, chunk=4096
    )
    real_replace = os_mod.replace

    def replace_with_exdev(src, dst):
        if str(src).endswith(".part"):
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        return real_replace(src, dst)

    monkeypatch.setattr(os_mod, "replace", replace_with_exdev)
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    final = manager.layers_dir / f"{catalog.layers['base'].hex}.layer"
    assert final.read_bytes() == catalog.layers["base"].source.read_bytes()
    assert not list(manager.tmp_dir.glob("*.part"))
    assert not list(manager.layers_dir.glob("*.incoming"))


def test_restart_mid_swap_without_persisted_switch_keeps_old_disk(build, tmp_path):
    manager, catalog = build({"base": (4000, 1)}, {"app": ["base"]}, quota=100_000)
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    # Hand-write control state as if the process died while copying.
    control = manager.data_dir / "cache_disk.json"
    control.write_text(
        '{"active": "old", "slides": [{"id": "M0001", "status": "copying",'
        ' "from_dir": "%s", "to_dir": "%s", "started_at": "2026-01-01T00:00:00+00:00",'
        ' "layers_total": 0, "layers_copied": 0}]}'
        % (manager.old_disk_dir, manager.new_disk_dir),
        encoding="utf-8",
    )
    # A stale half-copied file on the replacement must not be trusted.
    (manager.new_disk_dir / "layers").mkdir(parents=True, exist_ok=True)
    stale = manager.new_disk_dir / "layers" / f"{catalog.layers['base'].hex}.layer"
    stale.write_bytes(b"junk")

    reopened = CacheManager(catalog, manager.settings)
    disk = reopened.state()["disk"]
    assert disk["active"] == "old"
    assert disk["removable_dir"] is None
    assert disk["last_result"]["status"] == "failed"
    assert image_state(reopened, "app")["complete"] is True
    # A fresh swap now works and replaces the stale file with verified bytes.
    reopened.start_disk_swap()
    wait_slide(reopened)
    assert slide_state(reopened)["status"] == "done"
    assert stale.read_bytes() == catalog.layers["base"].source.read_bytes()


def test_restart_mid_swap_after_persisted_switch_reports_done(build):
    manager, catalog = build({"base": (4000, 1)}, {"app": ["base"]}, quota=100_000)
    manager.request_pull("app")
    wait_until(lambda: image_state(manager, "app")["complete"])
    manager.start_disk_swap()
    wait_slide(manager)
    # Simulate dying between persisting the new active disk and the final
    # status write: the record says "copying" but the active disk is new.
    control = manager.data_dir / "cache_disk.json"
    control.write_text(
        '{"active": "new", "slides": [{"id": "M0001", "status": "copying",'
        ' "from_dir": "%s", "to_dir": "%s", "started_at": "2026-01-01T00:00:00+00:00",'
        ' "layers_total": 1, "layers_copied": 1}]}'
        % (manager.old_disk_dir, manager.new_disk_dir),
        encoding="utf-8",
    )
    reopened = CacheManager(catalog, manager.settings)
    disk = reopened.state()["disk"]
    assert disk["active"] == "new"
    assert disk["last_result"]["status"] == "done"
    assert disk["removable_dir"] is not None
    assert image_state(reopened, "app")["complete"] is True
