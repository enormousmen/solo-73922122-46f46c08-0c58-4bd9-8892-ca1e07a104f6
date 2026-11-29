"""In-memory/on-disk layer cache with reservation-based quota accounting.

Design notes
------------
* A *layer* is identified by its digest.  It is stored once on disk no matter
  how many images or in-flight pulls reference it.
* An accepted pull reserves the full size of every layer of the image that is
  not already on disk and not already reserved by another pull.  Reservations
  are therefore counted **once per digest**.
* ``accounted = complete layers + active reservations``.  A pull is accepted
  only if ``accounted + new reservations <= quota``.
* If that does not fit, complete layers that are not used by any retained
  image, any active pull, or the incoming pull may be reclaimed.  Reclaim is
  planned first; if it is sufficient the layers are removed, otherwise the
  pull is rejected and the cache is left untouched.
* Every active pull holds a reference on each layer it still needs.  A layer
  copy is cancelled only when its last reference disappears.  Space is
  released only after the partial temp file has been deleted.

Cache disk migration
--------------------
Complete layers live on the *active cache disk*.  The working volume
(``data_dir``) only keeps temp partials, ``pins.json`` and a small control
file (``cache_disk.json``) naming the active disk.  Two independent mounts
model the old disk and the empty replacement, with complete layers in each
mount's ``layers/`` directory.

A migration copies every complete layer from the old mount to the replacement
mount, verifies sizes, and only then persists the switch.  While it runs new
pulls are refused, but existing orders stay visible and paused layers keep
their partial temp files.  A paused layer's partial is on the working volume,
so it survives the swap; releasing it later resumes from the same byte offset
and the finished layer is published on the replacement disk.  Any failure
before the switch is persisted leaves the old disk active and the cache
intact.  Only a successful switch makes the old mount safe to unmount.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import shutil
import threading
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .catalog import Catalog, ImageSpec, LayerSpec
from .config import Settings


class CacheError(Exception):
    """Base class for cache errors surfaced to the API."""


class NotFound(CacheError):
    pass


class Conflict(CacheError):
    pass


class PullRejected(CacheError):
    def __init__(
        self,
        message: str,
        *,
        required_bytes: int = 0,
        free_bytes: int = 0,
        reclaimable_bytes: int = 0,
        quota_bytes: int | None = None,
    ) -> None:
        super().__init__(message)
        self.details = {
            "required_bytes": required_bytes,
            "free_bytes": free_bytes,
            "reclaimable_bytes": reclaimable_bytes,
            "quota_bytes": quota_bytes,
            "shortfall_bytes": max(0, required_bytes - free_bytes - reclaimable_bytes),
        }


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Order:
    id: str
    image: str
    status: str  # pulling | ready | cancelled | failed
    created_at: str
    layer_digests: tuple[str, ...] = ()
    finished_at: str | None = None
    error: str | None = None

    @property
    def active(self) -> bool:
        return self.status == "pulling"


class LayerJob:
    """One background copy of one layer."""

    def __init__(self, spec: LayerSpec, temp_path: Path, final_path: Path) -> None:
        self.spec = spec
        self.temp_path = temp_path
        self.final_path = final_path
        self.state = "copying"  # copying | paused | finalizing
        self.bytes_done = 0
        self.stop_requested = False
        self.paused = False
        self.pause_requested = False
        self.pause_after: int | None = None
        self.auto_pause_done = False
        # Set once the copy commits to verification + rename.  After this the
        # job can no longer be aborted, so accounting cannot diverge from disk.
        self.finalizing = False
        self.stop_event = threading.Event()
        # Released while a disk migration is running so a paused copy can be
        # handed control cleanly; the copy thread waits on it between chunks.
        self.lease = threading.Event()
        self.lease.set()
        # Set while the copy thread is parked waiting for a resume.  A disk
        # swap waits for every live job to be parked (or finished) before it
        # moves files, so no layer can complete during the switch.
        self.parked = threading.Event()
        self.paused_by_slide = False
        # Never clear while the thread runs: lets shutdown wait for threads.
        self.finished = threading.Event()
        self.done = threading.Event()
        self.hasher = hashlib.sha256()
        self.error: str | None = None
        self.thread: threading.Thread | None = None

    @property
    def digest(self) -> str:
        return self.spec.digest


@dataclass
class Slide:
    """One cache-disk swap: old mount -> empty replacement mount."""

    id: str
    status: str  # copying | switching | done | failed
    from_dir: Path
    to_dir: Path
    started_at: str
    finished_at: str | None = None
    bytes_total: int = 0
    bytes_copied: int = 0
    layers_total: int = 0
    layers_copied: int = 0
    waiting_layers: int = 0
    error: str | None = None

    @property
    def active(self) -> bool:
        return self.status in ("copying", "switching")


@dataclass
class LayerRuntime:
    spec: LayerSpec
    complete: bool = False
    job: LayerJob | None = None


class CacheManager:
    def __init__(self, catalog: Catalog, settings: Settings) -> None:
        self.catalog = catalog
        self.settings = settings
        self.data_dir = Path(settings.data_dir)
        self.layers_dir = self.data_dir / "layers"  # unset until disk resolved
        self.tmp_dir = self.data_dir / "tmp"
        self.pins_file = self.data_dir / "pins.json"
        # Control state for the cache disk lives on the working volume so a
        # swapped-out disk can be physically removed without losing the record.
        self.disk_state_file = self.data_dir / "cache_disk.json"
        self.old_disk_dir = Path(
            settings.old_disk_dir
            if settings.old_disk_dir is not None
            else self.data_dir / "cache-old"
        )
        self.new_disk_dir = Path(
            settings.new_disk_dir
            if settings.new_disk_dir is not None
            else self.data_dir / "cache-new"
        )

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._layers: dict[str, LayerRuntime] = {
            digest: LayerRuntime(spec) for digest, spec in catalog.layers_by_digest.items()
        }
        # Reverse index: digest -> catalog images that use it.
        self._images_by_digest: dict[str, set[str]] = {}
        for image in catalog.images.values():
            for digest in self._image_layer_digests(image):
                self._images_by_digest.setdefault(digest, set()).add(image.name)
        self._orders: dict[str, Order] = {}
        self._order_seq = 0
        self._refs: dict[str, set[str]] = {}
        self._pins: set[str] = set()
        self._activity: deque[dict[str, str]] = deque(maxlen=100)

        self._active_role = "old"
        self._slides: deque[Slide] = deque(maxlen=20)
        self._slide_seq = 0
        self._slide: Slide | None = None
        self._slide_thread: threading.Thread | None = None
        self._shutting_down = False
        self._accepting_pulls = True

        for directory in (self.data_dir, self.tmp_dir, self.old_disk_dir, self.new_disk_dir):
            directory.mkdir(parents=True, exist_ok=True)
        self._load_disk_state()
        self._resolve_layers_dir()
        self._load_pins()
        self._recover()

    # ------------------------------------------------------------------
    # cache disk resolution
    # ------------------------------------------------------------------
    def _disk_dir(self, role: str) -> Path:
        return self.old_disk_dir if role == "old" else self.new_disk_dir

    def _resolve_layers_dir(self) -> None:
        """Pick the directory complete layers are read from and written to.

        The control record is authoritative: after a swap the new disk may be
        present while the old one has been removed, so falling back based on
        what happens to exist would silently resurrect an unswapped cache.
        """
        self.layers_dir = self._disk_dir(self._active_role) / "layers"
        self.layers_dir.mkdir(parents=True, exist_ok=True)

    def _load_disk_state(self) -> None:
        try:
            raw = json.loads(self.disk_state_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if not isinstance(raw, dict):
            return
        role = raw.get("active")
        if role not in ("old", "new"):
            return
        self._active_role = role
        slides = raw.get("slides")
        if isinstance(slides, list):
            for item in slides[-20:]:
                slide = self._slide_from_dict(item)
                if slide is not None:
                    self._slides.append(slide)
                    try:
                        num = int(slide.id.lstrip("M"))
                        self._slide_seq = max(self._slide_seq, num)
                    except ValueError:
                        pass
        if role == "new" and self._slides:
            self._log_locked(
                "info", f"载入换盘控制状态：当前使用替换盘（{self.new_disk_dir}）"
            )

    def _save_disk_state_locked(self) -> None:
        payload = {
            "active": self._active_role,
            "slides": [self._slide_to_dict(slide) for slide in self._slides],
        }
        tmp = self.disk_state_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, self.disk_state_file)

    @staticmethod
    def _slide_to_dict(slide: Slide) -> dict[str, Any]:
        return {
            "id": slide.id,
            "status": slide.status,
            "from_dir": str(slide.from_dir),
            "to_dir": str(slide.to_dir),
            "started_at": slide.started_at,
            "finished_at": slide.finished_at,
            "bytes_total": slide.bytes_total,
            "bytes_copied": slide.bytes_copied,
            "layers_total": slide.layers_total,
            "layers_copied": slide.layers_copied,
            "waiting_layers": slide.waiting_layers,
            "error": slide.error,
        }

    @staticmethod
    def _slide_from_dict(item: Any) -> Slide | None:
        if not isinstance(item, dict):
            return None
        try:
            return Slide(
                id=str(item["id"]),
                status=str(item["status"]),
                from_dir=Path(str(item["from_dir"])),
                to_dir=Path(str(item["to_dir"])),
                started_at=str(item.get("started_at") or ""),
                finished_at=item.get("finished_at"),
                bytes_total=int(item.get("bytes_total") or 0),
                bytes_copied=int(item.get("bytes_copied") or 0),
                layers_total=int(item.get("layers_total") or 0),
                layers_copied=int(item.get("layers_copied") or 0),
                waiting_layers=int(item.get("waiting_layers") or 0),
                error=item.get("error"),
            )
        except (KeyError, TypeError, ValueError):
            return None

    # ------------------------------------------------------------------
    # startup / persistence
    # ------------------------------------------------------------------
    def _load_pins(self) -> None:
        try:
            raw = json.loads(self.pins_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        names = raw.get("images") if isinstance(raw, dict) else None
        if isinstance(names, list):
            self._pins = {str(name) for name in names if name in self.catalog.images}

    def _save_pins_locked(self) -> None:
        payload = json.dumps({"images": sorted(self._pins)}, indent=2)
        tmp = self.pins_file.with_suffix(".json.tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, self.pins_file)

    def _recover(self) -> None:
        """Drop half-finished temp files and detect complete layers on disk."""
        for leftover in self.tmp_dir.glob("*.part"):
            try:
                leftover.unlink()
            except OSError:
                pass
        # A process killed while publishing a layer may leave its staging copy
        # on the cache disk; it was never verified/published, so drop it.
        for leftover in self.layers_dir.glob("*.incoming"):
            try:
                leftover.unlink()
            except OSError:
                pass
        restored = 0
        for digest, rt in self._layers.items():
            path = self._final_path(digest)
            if not path.exists():
                continue
            if path.stat().st_size == rt.spec.size_bytes:
                rt.complete = True
                restored += 1
            else:
                # A file with an unexpected size cannot be trusted.
                try:
                    path.unlink()
                except OSError:
                    pass
        if restored:
            self._log_locked("info", f"启动恢复：磁盘上已有 {restored} 个完整层")
        # A migration that was cut short by a restart either never switched, in
        # which case the old disk is still active and the swap failed, or it
        # had already persisted the switch, in which case the replacement is
        # authoritative and the swap did complete.
        interrupted = [slide for slide in self._slides if slide.active]
        for slide in interrupted:
            slide.finished_at = _utcnow()
            if self._active_role == "new":
                slide.status = "done"
                slide.error = None
            else:
                slide.status = "failed"
                slide.error = "进程重启，换盘未完成，仍使用原盘"
        self._prune_incomplete_active_disk_locked()
        if interrupted:
            try:
                self._save_disk_state_locked()
            except OSError:
                pass

    # ------------------------------------------------------------------
    # paths / small helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _final_path_for(directory: Path, digest: str) -> Path:
        return directory / f"{digest.split(':', 1)[1]}.layer"

    def _final_path(self, digest: str) -> Path:
        return self._final_path_for(self.layers_dir, digest)

    def _temp_path(self, digest: str) -> Path:
        return self.tmp_dir / f"{digest.split(':', 1)[1]}.part"

    def _log_locked(self, level: str, message: str) -> None:
        self._activity.appendleft(
            {"time": _utcnow(), "level": level, "message": message}
        )

    def _order_id_locked(self) -> str:
        self._order_seq += 1
        return f"P-{self._order_seq:04d}"

    def _image_layer_digests(self, image: ImageSpec) -> tuple[str, ...]:
        return tuple(self.catalog.layers[layer_id].digest for layer_id in image.layer_ids)

    def _image_complete_locked(self, image: ImageSpec) -> bool:
        return all(self._layers[d].complete for d in self._image_layer_digests(image))

    # ------------------------------------------------------------------
    # accounting
    # ------------------------------------------------------------------
    def _accounted_locked(self) -> int:
        return sum(
            rt.spec.size_bytes
            for rt in self._layers.values()
            if rt.complete or rt.job is not None
        )

    def _protected_digests_locked(self) -> set[str]:
        protected: set[str] = set()
        for name in self._pins:
            image = self.catalog.images.get(name)
            if image is not None:
                protected.update(self._image_layer_digests(image))
        for order in self._orders.values():
            if order.status == "pulling":
                protected.update(order.layer_digests)
        return protected

    # ------------------------------------------------------------------
    # public read side
    # ------------------------------------------------------------------
    def state(self) -> dict[str, Any]:
        with self._lock:
            quota = self.settings.quota_bytes
            accounted = self._accounted_locked()
            complete_bytes = sum(
                rt.spec.size_bytes for rt in self._layers.values() if rt.complete
            )
            temp_bytes = sum(
                rt.job.bytes_done
                for rt in self._layers.values()
                if rt.job is not None and not rt.complete
            )
            reserved = sum(
                rt.spec.size_bytes
                for rt in self._layers.values()
                if rt.job is not None and not rt.complete
            )
            free = max(0, quota - accounted) if quota is not None else None
            percent = (
                min(100.0, accounted / quota * 100.0) if quota else None
            )

            images = [
                self._image_state_locked(self.catalog.images[name])
                for name in self.catalog.image_order
            ]
            layers = [
                self._layer_state_locked(rt) for rt in self._layers.values()
            ]
            orders = self._orders_state_locked()
            complete_images = [img["name"] for img in images if img["complete"]]

            return {
                "generated_at": _utcnow(),
                "quota": {
                    "bytes": quota,
                    "accounted_bytes": accounted,
                    "complete_bytes": complete_bytes,
                    "reserved_bytes": reserved,
                    "temp_bytes": temp_bytes,
                    "actual_disk_bytes": complete_bytes + temp_bytes,
                    "free_bytes": free,
                    "percent_used": percent,
                },
                "config": {
                    "chunk_bytes": self.settings.chunk_bytes,
                    "delay_ms": self.settings.delay_ms,
                    "data_dir": str(self.data_dir),
                },
                "disk": self._disk_state_locked(),
                "totals": {
                    "images": len(images),
                    "complete_images": len(complete_images),
                    "layers": len(layers),
                    "complete_layers": sum(1 for layer in layers if layer["state"] == "complete"),
                    "in_progress_layers": sum(
                        1 for layer in layers if layer["state"] in ("copying", "paused", "finalizing")
                    ),
                    "active_orders": sum(1 for order in orders if order["status"] == "pulling"),
                },
                "complete_images": complete_images,
                "images": images,
                "layers": layers,
                "orders": orders,
                "activity": list(self._activity),
            }

    def _layer_state_locked(self, rt: LayerRuntime) -> dict[str, Any]:
        if rt.complete:
            state = "complete"
            bytes_done = rt.spec.size_bytes
        elif rt.job is not None:
            state = "paused" if rt.job.paused else rt.job.state
            bytes_done = rt.job.bytes_done
        else:
            state = "absent"
            bytes_done = 0
        return {
            "id": rt.spec.id,
            "digest": rt.spec.digest,
            "short_digest": rt.spec.digest.split(":", 1)[1][:12],
            "size_bytes": rt.spec.size_bytes,
            "description": rt.spec.description,
            "source": rt.spec.source.name,
            "state": state,
            "bytes_done": bytes_done,
            "temp_bytes": 0 if rt.complete or rt.job is None else bytes_done,
            "reserved_bytes": (
                rt.spec.size_bytes if rt.job is not None and not rt.complete else 0
            ),
            # How many catalog images use this layer, and how many in-flight
            # orders currently hold a reference to it.
            "used_by_images": len(self._images_by_digest[rt.spec.digest]),
            "references": len(self._refs.get(rt.spec.digest, ())),
            "progress": (
                1.0
                if rt.complete
                else (bytes_done / rt.spec.size_bytes if rt.job else 0.0)
            ),
        }

    def _image_state_locked(self, image: ImageSpec) -> dict[str, Any]:
        digests = self._image_layer_digests(image)
        layers: list[dict[str, Any]] = []
        done_bytes = 0
        complete_layers = 0
        total_bytes = 0
        for layer_id in image.layer_ids:
            spec = self.catalog.layers[layer_id]
            rt = self._layers[spec.digest]
            layer_state = self._layer_state_locked(rt)
            layers.append(layer_state)
            total_bytes += spec.size_bytes
            if rt.complete:
                complete_layers += 1
                done_bytes += spec.size_bytes
            elif rt.job is not None:
                done_bytes += min(rt.job.bytes_done, spec.size_bytes)
        active = [
            order.id
            for order in self._orders.values()
            if order.image == image.name and order.status == "pulling"
        ]
        return {
            "name": image.name,
            "description": image.description,
            "layer_ids": list(image.layer_ids),
            "layer_digests": list(digests),
            "layers": layers,
            "total_bytes": total_bytes,
            "unique_bytes": sum(
                self._layers[digest].spec.size_bytes for digest in set(digests)
            ),
            "complete": complete_layers == len(image.layer_ids),
            "retained": image.name in self._pins,
            "active_orders": active,
            "progress": {
                "complete_layers": complete_layers,
                "total_layers": len(image.layer_ids),
                "bytes_done": done_bytes,
                "bytes_total": total_bytes,
                "percent": (done_bytes / total_bytes * 100.0) if total_bytes else 0.0,
            },
        }

    def _order_state_locked(self, order: Order) -> dict[str, Any]:
        total = 0
        done = 0
        complete_layers = 0
        for digest in order.layer_digests:
            rt = self._layers[digest]
            total += rt.spec.size_bytes
            if rt.complete:
                complete_layers += 1
                done += rt.spec.size_bytes
            elif rt.job is not None:
                done += min(rt.job.bytes_done, rt.spec.size_bytes)
        return {
            "id": order.id,
            "image": order.image,
            "status": order.status,
            "created_at": order.created_at,
            "finished_at": order.finished_at,
            "error": order.error,
            "progress": {
                "complete_layers": complete_layers,
                "total_layers": len(order.layer_digests),
                "bytes_done": done,
                "bytes_total": total,
                "percent": (done / total * 100.0) if total else 0.0,
            },
        }

    def _orders_state_locked(self) -> list[dict[str, Any]]:
        orders = [self._order_state_locked(o) for o in self._orders.values()]
        orders.sort(key=lambda o: o["id"], reverse=True)

        def rank(order: dict[str, Any]) -> int:
            return {"pulling": 0, "ready": 1, "failed": 2, "cancelled": 3}.get(
                order["status"], 4
            )

        orders.sort(key=rank)
        return orders[: self.settings.max_orders]

    # ------------------------------------------------------------------
    # cache disk swap
    # ------------------------------------------------------------------
    def _new_slide_locked(self) -> Slide:
        self._slide_seq += 1
        slide = Slide(
            id=f"M{self._slide_seq:04d}",
            status="copying",
            from_dir=self.old_disk_dir,
            to_dir=self.new_disk_dir,
            started_at=_utcnow(),
        )
        self._slides.appendleft(slide)
        self._slide = slide
        self._save_disk_state_locked()
        return slide

    def start_disk_swap(self) -> dict[str, Any]:
        """Copy complete layers to the replacement disk, then activate it.

        Returns the new slide immediately; the swap parks any running copies
        between chunks, so a paused layer simply keeps its partial progress
        while complete layers move to the replacement disk.
        """
        with self._lock:
            if self._slide is not None and self._slide.active:
                raise Conflict(f"换盘 {self._slide.id} 正在进行中")
            if self._active_role != "old":
                raise Conflict("当前已在替换盘上，没有旧盘可换")
            slide = self._new_slide_locked()
            layers = [rt for rt in self._layers.values() if rt.complete]
            slide.layers_total = len(layers)
            slide.bytes_total = sum(rt.spec.size_bytes for rt in layers)
            self._accepting_pulls = False
            self._log_locked(
                "info",
                f"{slide.id} 开始换盘：{len(layers)} 个完整层，"
                f"{slide.bytes_total} 字节，迁往替换盘",
            )
            thread = threading.Thread(
                target=self._slide_worker,
                args=(slide,),
                name=f"swap-{slide.id}",
                daemon=True,
            )
            self._slide_thread = thread
            thread.start()
            return self._slide_state_locked(slide)

    def _slide_state_locked(self, slide: Slide) -> dict[str, Any]:
        return {
            "id": slide.id,
            "status": slide.status,
            "from_dir": str(slide.from_dir),
            "to_dir": str(slide.to_dir),
            "started_at": slide.started_at,
            "finished_at": slide.finished_at,
            "bytes_total": slide.bytes_total,
            "bytes_copied": slide.bytes_copied,
            "layers_total": slide.layers_total,
            "layers_copied": slide.layers_copied,
            "waiting_layers": slide.waiting_layers,
            "error": slide.error,
            "percent": (
                slide.bytes_copied / slide.bytes_total * 100.0
                if slide.bytes_total
                else (100.0 if slide.status in ("done",) else 0.0)
            ),
        }

    def _disk_state_locked(self) -> dict[str, Any]:
        last_done = next(
            (slide for slide in self._slides if slide.status == "done"), None
        )
        # While a swap runs ``current`` is that live slide.  After it ends, keep
        # showing the most recent result so the page reports the swap outcome.
        current = self._slide if self._slide is not None else (
            self._slides[0] if self._slides else None
        )
        active_dir = self._disk_dir(self._active_role)
        other_dir = self._disk_dir("new" if self._active_role == "old" else "old")
        return {
            "active": self._active_role,
            "active_dir": str(active_dir),
            "layers_dir": str(self.layers_dir),
            "old_dir": str(self.old_disk_dir),
            "new_dir": str(self.new_disk_dir),
            "other_dir": str(other_dir),
            # The old mount can only be detached once a swap switched away
            # from it; until then it is the live cache.
            "removable_dir": (
                str(self._disk_dir("old")) if last_done is not None else None
            ),
            "can_swap": self._active_role == "old"
            and not (self._slide is not None and self._slide.active),
            "accepting_pulls": self._accepting_pulls,
            "current": (
                self._slide_state_locked(current) if current is not None else None
            ),
            "last_result": (
                self._slide_state_locked(self._slides[0])
                if self._slides
                else None
            ),
            "history": [
                self._slide_state_locked(slide) for slide in list(self._slides)[:8]
            ],
        }

    def _wait_quiescent_locked(self, slide: Slide, jobs: list[LayerJob]) -> bool:
        """Wait until every live copy is parked or has stopped.

        Every job in ``jobs`` gets its lease revoked.  A paused layer is
        already parked (its partial temp file holds the byte progress and a
        swap must not restart or truncate it); a running copy parks between
        chunks.  A copy that already committed to verification cannot be
        paused, so the swap waits for it to publish on the old disk first;
        that layer is then treated as complete and copied like any other.
        """
        warned = False
        while True:
            if self._shutting_down or slide.status == "failed":
                return False
            live = [job for job in jobs if not job.finished.is_set()]
            if not live:
                return True
            for job in live:
                if job.finalizing:
                    # Too late to park: it will finish on the old disk.
                    if not warned:
                        warned = True
                        self._log_locked(
                            "warn",
                            f"{slide.id} 等待一个正在校验收尾的层完成后再迁移",
                        )
                    continue
                job.lease.clear()
                if job.paused and not job.paused_by_slide:
                    job.paused_by_slide = True
                if not job.paused and not warned:
                    warned = True
                    self._log_locked(
                        "warn",
                        f"{slide.id} 有层未暂停，等待当前块写入后暂缓，再校验并切换",
                    )
            if all(
                job.parked.is_set() and not job.finalizing for job in live
            ):
                return True
            self._cond.wait(timeout=0.5)

    def _hold_jobs_locked(self, jobs: list[LayerJob]) -> None:
        if not jobs:
            return
        self._log_locked("info", f"换盘期间暂缓接收新拉取，已暂缓 {len(jobs)} 个未完成复制")
        for job in jobs:
            job.lease.clear()

    def _release_jobs_locked(self, jobs: list[LayerJob]) -> None:
        if not jobs:
            return
        for job in jobs:
            if job.paused_by_slide:
                job.paused_by_slide = False
                job.parked.clear()
            job.lease.set()
        self._cond.notify_all()

    def _copy_layers_to(
        self, source: Path, dest: Path, slide: Slide
    ) -> str | None:
        """Copy all complete layer files from source mount to dest mount.

        Returns ``None`` on success or an error message.  A layer that vanishes
        from the old disk before it was copied means the source is not intact;
        that aborts without touching the control record.
        """
        copied = 0
        source_layers = source / "layers"
        dest_layers = dest / "layers"
        dest_layers.mkdir(parents=True, exist_ok=True)
        for rt in list(self._layers.values()):
            if not rt.complete:
                continue
            if self._shutting_down:
                return "进程停止，换盘未完成"
            src = self._final_path_for(source_layers, rt.spec.digest)
            dst = self._final_path_for(dest_layers, rt.spec.digest)
            size = rt.spec.size_bytes
            # Layer names are content-addressed digests, so a same-size copy on
            # the replacement (from an earlier attempt at this swap) holds the
            # same bytes and does not need to be rewritten.
            if not self._file_matches(dst, size):
                if not self._file_matches(src, size):
                    return f"旧盘缺少完整层 {rt.spec.digest.split(':', 1)[1][:12]}"
                try:
                    shutil.copyfile(src, dst)
                    with open(dst, "rb+") as fh:
                        os.fsync(fh.fileno())
                except OSError as exc:
                    return f"复制层 {rt.spec.digest.split(':', 1)[1][:12]} 失败：{exc}"
                if not self._file_matches(dst, size):
                    return f"层 {rt.spec.digest.split(':', 1)[1][:12]} 复制后大小不符"
            copied += 1
            with self._lock:
                slide.bytes_copied += size
                slide.layers_copied = copied
                self._cond.notify_all()
        return None

    @staticmethod
    def _file_matches(path: Path, size: int) -> bool:
        try:
            return path.is_file() and path.stat().st_size == size
        except OSError:
            return False

    def _verify_replacement(self, dest: Path) -> str | None:
        for rt in self._layers.values():
            if not rt.complete:
                continue
            path = self._final_path_for(dest / "layers", rt.spec.digest)
            if not self._file_matches(path, rt.spec.size_bytes):
                return f"替换盘缺少完整层 {rt.spec.digest.split(':', 1)[1][:12]}"
        return None

    def _slide_worker(self, slide: Slide) -> None:
        try:
            with self._lock:
                jobs = [
                    rt.job
                    for rt in self._layers.values()
                    if rt.job is not None and not rt.complete
                ]
                slide.waiting_layers = len(jobs)
                if not self._wait_quiescent_locked(slide, jobs):
                    slide.status = "failed"
                    slide.error = "换盘在等待复制暂停时被中断，仍使用原盘"
                    slide.finished_at = _utcnow()
                    self._release_jobs_locked(jobs)
                    self._accepting_pulls = True
                    self._slide = None
                    try:
                        self._save_disk_state_locked()
                    except OSError:
                        pass
                    self._cond.notify_all()
                    return
                self._hold_jobs_locked(jobs)
                self._accepting_pulls = False

            error = self._copy_layers_to(slide.from_dir, slide.to_dir, slide)
            if error is None:
                error = self._verify_replacement(slide.to_dir)

            with self._lock:
                if error is None:
                    slide.status = "switching"
                    self._save_disk_state_locked()
                    self._active_role = "new"
                    self._resolve_layers_dir()
                    try:
                        self._save_disk_state_locked()
                        switched = True
                    except OSError as exc:
                        self._active_role = "old"
                        self._resolve_layers_dir()
                        try:
                            self._save_disk_state_locked()
                        except OSError:
                            pass
                        switched = False
                        error = f"切换控制状态写入失败：{exc}"
                    if switched:
                        # Copies paused through the swap must publish on the
                        # replacement disk once they are released.
                        for rt in self._layers.values():
                            if rt.job is not None and not rt.complete:
                                rt.job.final_path = self._final_path(rt.spec.digest)
                else:
                    switched = False

                if error is not None or not switched:
                    slide.status = "failed"
                    slide.error = error or "切换失败，仍使用原盘"
                    slide.finished_at = _utcnow()
                    self._release_jobs_locked(jobs)
                    self._accepting_pulls = True
                    self._slide = None
                    try:
                        self._save_disk_state_locked()
                    except OSError:
                        pass
                    self._log_locked(
                        "error",
                        f"{slide.id} 换盘失败，继续使用旧盘：{slide.error}",
                    )
                    self._cond.notify_all()
                    return

                # The replacement is active.
                slide.status = "done"
                slide.finished_at = _utcnow()
                slide.bytes_copied = slide.bytes_total
                slide.layers_copied = slide.layers_total
                try:
                    self._save_disk_state_locked()
                except OSError:
                    pass
                self._log_locked(
                    "info",
                    f"{slide.id} 换盘完成：{slide.layers_total} 个完整层已在替换盘可用，"
                    f"旧盘 {slide.from_dir} 可以卸载",
                )
                self._release_jobs_locked(jobs)
                self._accepting_pulls = True
                self._slide = None
                self._cond.notify_all()
        except Exception as exc:  # noqa: BLE001 - surfaced as slide failure
            with self._lock:
                if self._slide is slide:
                    slide.status = "failed"
                    slide.error = f"换盘异常：{exc}"
                    slide.finished_at = _utcnow()
                    self._release_jobs_locked(
                        [rt.job for rt in self._layers.values() if rt.job is not None]
                    )
                    self._accepting_pulls = True
                    self._slide = None
                    try:
                        self._save_disk_state_locked()
                    except OSError:
                        pass
                    self._cond.notify_all()
                self._log_locked("error", f"{slide.id} 换盘异常：{exc}")

    def _prune_incomplete_active_disk_locked(self) -> None:
        """Remove replacement-disk leftovers from before a restart.

        Only called when the old disk is still active: the replacement mount is
        defined as empty, so any layer file there was left by an earlier swap
        attempt that never switched.  Removing it keeps the next attempt from
        trusting a stale file whose bytes may not match the catalog.  Only
        files present before this process started are removed; files copied by
        the current process are never touched.
        """
        if self._active_role != "old":
            return
        new_layers = self.new_disk_dir / "layers"
        try:
            stale = sorted(new_layers.glob("*.layer"))
        except OSError:
            return
        for path in stale:
            try:
                path.unlink()
            except OSError:
                pass

    def shutdown(self, timeout: float = 5.0) -> None:
        with self._lock:
            self._shutting_down = True
            jobs = [
                rt.job for rt in self._layers.values() if rt.job is not None
            ]
            for job in jobs:
                self._request_stop_locked(job)
                job.paused = False
                job.lease.set()
            self._cond.notify_all()
            slide_thread = self._slide_thread
        for job in jobs:
            job.finished.wait(timeout=timeout)
        if slide_thread is not None:
            slide_thread.join(timeout=timeout)

    # ------------------------------------------------------------------
    # pull lifecycle
    # ------------------------------------------------------------------
    def request_pull(self, image_name: str) -> dict[str, Any]:
        with self._lock:
            image = self.catalog.images.get(image_name)
            if image is None:
                raise NotFound(f"未知镜像：{image_name}")
            if not self._accepting_pulls:
                raise Conflict("换盘进行中，暂缓接收新的拉取")
            digests = self._image_layer_digests(image)

            additional = sum(
                self._layers[d].spec.size_bytes
                for d in digests
                if not self._layers[d].complete and self._layers[d].job is None
            )
            quota = self.settings.quota_bytes
            if quota is not None:
                accounted = self._accounted_locked()
                shortfall = accounted + additional - quota
                if shortfall > 0:
                    protected = self._protected_digests_locked() | set(digests)
                    candidates = [
                        rt
                        for digest, rt in self._layers.items()
                        if rt.complete and digest not in protected
                    ]
                    reclaimable = sum(rt.spec.size_bytes for rt in candidates)
                    if reclaimable < shortfall:
                        raise PullRejected(
                            "磁盘配额不足，且可回收层不足；已拒绝拉取并保留原缓存",
                            required_bytes=additional,
                            free_bytes=max(0, quota - accounted),
                            reclaimable_bytes=reclaimable,
                            quota_bytes=quota,
                        )
                    # Plan was sufficient: now actually reclaim, largest first.
                    reclaimed = 0
                    for rt in sorted(
                        candidates, key=lambda r: (-r.spec.size_bytes, r.spec.digest)
                    ):
                        if reclaimed >= shortfall:
                            break
                        self._evict_locked(rt)
                        reclaimed += rt.spec.size_bytes

            order = Order(
                id=self._order_id_locked(),
                image=image_name,
                status="pulling",
                created_at=_utcnow(),
                layer_digests=digests,
            )
            self._orders[order.id] = order

            for digest in digests:
                rt = self._layers[digest]
                if not rt.complete and rt.job is None:
                    self._start_job_locked(rt)
                if rt.job is not None:
                    self._refs.setdefault(digest, set()).add(order.id)

            self._log_locked("info", f"{order.id} 受理镜拉取 {image_name}")
            self._check_orders_ready_locked()
            self._prune_orders_locked()
            return self._order_state_locked(order)

    def cancel_order(self, order_id: str) -> dict[str, Any]:
        jobs_to_wait: list[LayerJob] = []
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                raise NotFound(f"未知工单：{order_id}")
            if order.status != "pulling":
                raise Conflict(f"工单 {order_id} 状态为 {order.status}，不能取消")
            order.status = "cancelled"
            order.finished_at = _utcnow()
            for digest in order.layer_digests:
                refs = self._refs.get(digest)
                if refs is not None:
                    refs.discard(order_id)
                rt = self._layers[digest]
                if (
                    rt.job is not None
                    and not rt.complete
                    and not rt.job.finalizing
                    and not self._refs.get(digest)
                ):
                    self._request_stop_locked(rt.job)
                    jobs_to_wait.append(rt.job)
                elif rt.job is not None and rt.job.finalizing:
                    # Too late to abort: the layer will be published as
                    # complete, and the reservation is released naturally.
                    self._log_locked(
                        "info",
                        f"层 {digest.split(':', 1)[1][:12]} 正在校验收尾，取消后仍将完成",
                    )
            self._log_locked("info", f"{order_id} 已取消")
            self._cond.notify_all()
        for job in jobs_to_wait:
            job.done.wait(timeout=10)
        with self._lock:
            return self._order_state_locked(order)

    def pause_layer(self, digest: str, after_bytes: int | None = None) -> dict[str, Any]:
        with self._lock:
            rt = self._layers.get(digest)
            if rt is None:
                raise NotFound(f"未知层：{digest}")
            if rt.job is None or rt.complete:
                raise Conflict("该层当前没有正在进行的复制")
            job = rt.job
            if after_bytes is not None and after_bytes > 0:
                job.pause_after = job.bytes_done + after_bytes
                job.auto_pause_done = False
                job.paused = False
                job.pause_requested = False
                if job.state == "paused":
                    job.state = "copying"
                self._log_locked(
                    "info",
                    f"层 {digest.split(':', 1)[1][:12]} 将在再写入 {after_bytes} 字节后暂停",
                )
            else:
                job.pause_requested = True
                self._log_locked(
                    "info", f"层 {digest.split(':', 1)[1][:12]} 请求暂停"
                )
            self._cond.notify_all()
            return self._layer_state_locked(rt)

    def resume_layer(self, digest: str) -> dict[str, Any]:
        with self._lock:
            rt = self._layers.get(digest)
            if rt is None:
                raise NotFound(f"未知层：{digest}")
            if rt.job is None or rt.complete:
                raise Conflict("该层当前没有暂停中的复制")
            job = rt.job
            job.paused = False
            job.pause_requested = False
            job.pause_after = None
            job.auto_pause_done = False
            if job.state == "paused":
                job.state = "copying"
            self._log_locked("info", f"层 {digest.split(':', 1)[1][:12]} 已放行")
            self._cond.notify_all()
            return self._layer_state_locked(rt)

    # ------------------------------------------------------------------
    # retention
    # ------------------------------------------------------------------
    def set_retained(self, image_name: str, retain: bool) -> dict[str, Any]:
        with self._lock:
            image = self.catalog.images.get(image_name)
            if image is None:
                raise NotFound(f"未知镜像：{image_name}")
            if retain and not self._image_complete_locked(image):
                raise Conflict("只能保留已齐备的镜像")
            if retain:
                self._pins.add(image_name)
            else:
                self._pins.discard(image_name)
            self._save_pins_locked()
            self._log_locked(
                "info", f"镜像 {image_name} {'设为保留' if retain else '取消保留'}"
            )
            return self._image_state_locked(image)

    # ------------------------------------------------------------------
    # internals (called with lock held)
    # ------------------------------------------------------------------
    def _start_job_locked(self, rt: LayerRuntime) -> LayerJob:
        digest = rt.spec.digest
        job = LayerJob(
            spec=rt.spec,
            temp_path=self._temp_path(digest),
            final_path=self._final_path(digest),
        )
        rt.job = job
        thread = threading.Thread(
            target=self._copy_worker,
            args=(job,),
            name=f"copy-{digest.split(':', 1)[1][:8]}",
            daemon=True,
        )
        job.thread = thread
        thread.start()
        return job

    @staticmethod
    def _request_stop_locked(job: LayerJob) -> None:
        job.stop_requested = True
        job.stop_event.set()

    def _evict_locked(self, rt: LayerRuntime) -> None:
        path = self._final_path(rt.spec.digest)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        rt.complete = False
        self._log_locked(
            "warn",
            f"回收层 {rt.spec.digest.split(':', 1)[1][:12]}（{rt.spec.size_bytes} B）",
        )

    def _release_refs_locked(self, order: Order) -> None:
        for digest in order.layer_digests:
            refs = self._refs.get(digest)
            if refs is not None:
                refs.discard(order.id)
                if not refs:
                    self._refs.pop(digest, None)

    def _check_orders_ready_locked(self) -> None:
        for order in self._orders.values():
            if order.status != "pulling":
                continue
            if all(self._layers[d].complete for d in order.layer_digests):
                order.status = "ready"
                order.finished_at = _utcnow()
                self._release_refs_locked(order)
                self._log_locked("info", f"{order.id} 镜像 {order.image} 已齐备")

    def _fail_order_locked(self, order: Order, message: str) -> None:
        order.status = "failed"
        order.finished_at = _utcnow()
        order.error = message
        self._release_refs_locked(order)
        for digest in order.layer_digests:
            rt = self._layers[digest]
            if rt.job is not None and not self._refs.get(digest):
                self._request_stop_locked(rt.job)
        self._log_locked("error", f"{order.id} 失败：{message}")

    def _fail_orders_for_digest_locked(self, digest: str, message: str) -> None:
        for order in list(self._orders.values()):
            if order.status == "pulling" and digest in order.layer_digests:
                self._fail_order_locked(order, message)

    def _prune_orders_locked(self) -> None:
        finished = [
            o for o in self._orders.values() if o.status != "pulling"
        ]
        if len(finished) <= self.settings.max_orders:
            return
        finished.sort(key=lambda o: o.id)
        drop = len(finished) - self.settings.max_orders
        for order in finished[:drop]:
            self._orders.pop(order.id, None)

    def _publish_locked(self, job: LayerJob) -> None:
        """Move a verified temp partial onto the active cache disk.

        The temp partial lives on the working volume while the final layer
        lives on a cache-disk mount, so the rename crosses a filesystem
        boundary.  ``os.replace`` would fail with EXDEV there; stage the bytes
        next to the final file first and rename within that filesystem.
        """
        with self._lock:
            final = job.final_path
        try:
            os.replace(job.temp_path, final)
            return
        except OSError as exc:
            if exc.errno not in (errno.EXDEV, errno.EPERM):
                raise
        staging = final.with_name(final.name + ".incoming")
        try:
            shutil.copyfile(job.temp_path, staging)
            with open(staging, "rb+") as fh:
                os.fsync(fh.fileno())
            os.replace(staging, final)
        finally:
            # Only remove staging on failure; on success the rename consumed it.
            if staging.exists():
                try:
                    staging.unlink()
                except OSError:
                    pass
        try:
            os.unlink(job.temp_path)
        except OSError:
            pass

    # ------------------------------------------------------------------
    # background copy
    # ------------------------------------------------------------------
    def _maybe_pause_locked(self, job: LayerJob) -> bool:
        if job.paused:
            # Marked parked before releasing the lock: from this point the
            # copy thread performs no writes, so a disk swap may move files.
            job.parked.set()
            self._cond.wait()
            job.parked.clear()
            return True
        if job.pause_requested:
            job.pause_requested = False
            job.paused = True
            job.state = "paused"
            self._log_locked(
                "info", f"层 {job.spec.digest.split(':', 1)[1][:12]} 已暂停"
            )
            return True
        if (
            job.pause_after is not None
            and not job.auto_pause_done
            and job.bytes_done >= job.pause_after
        ):
            job.auto_pause_done = True
            job.paused = True
            job.state = "paused"
            self._log_locked(
                "info",
                f"层 {job.spec.digest.split(':', 1)[1][:12]} 写入 {job.bytes_done} 字节后暂停",
            )
            return True
        return False

    def _copy_worker(self, job: LayerJob) -> None:
        rt = self._layers[job.spec.digest]
        success = False
        error: str | None = None
        try:
            with open(job.spec.source, "rb") as src, open(job.temp_path, "wb") as dst:
                while True:
                    with self._lock:
                        while not job.lease.is_set() and not job.stop_requested:
                            job.parked.set()
                            self._cond.notify_all()
                            self._cond.wait(timeout=0.5)
                        job.parked.clear()
                        if job.stop_requested:
                            break
                        if self._maybe_pause_locked(job):
                            # Parked while paused: a swap can move files now.
                            job.parked.set()
                            continue
                    chunk = src.read(self.settings.chunk_bytes)
                    if not chunk:
                        break
                    dst.write(chunk)
                    dst.flush()
                    job.hasher.update(chunk)
                    with self._lock:
                        job.bytes_done += len(chunk)
                    if self.settings.delay_ms:
                        if job.stop_event.wait(self.settings.delay_ms / 1000.0):
                            break
                dst.flush()
                os.fsync(dst.fileno())

            with self._lock:
                # Finalization is the point of no return: once we commit to
                # verifying and renaming, cancellation can no longer abort the
                # copy (otherwise a complete layer could exist on disk while
                # its reservation was released).  This flag is read again under
                # the lock below before publishing the complete file.
                if job.stop_requested:
                    finalize = False
                else:
                    job.state = "finalizing"
                    job.finalizing = True
                    finalize = True

            if finalize:
                if job.hasher.hexdigest() != job.spec.hex:
                    error = "内容摘要校验失败"
                else:
                    self._publish_locked(job)
                    success = True
        except Exception as exc:  # noqa: BLE001 - surfaced through order state
            error = f"复制失败：{exc}"

        if success:
            with self._lock:
                rt.complete = True
                rt.job = None
                job.state = "complete"
                job.parked.clear()
                self._refs.pop(job.spec.digest, None)
                self._log_locked(
                    "info",
                    f"层 {job.spec.digest.split(':', 1)[1][:12]} 复制完成",
                )
                self._check_orders_ready_locked()
                self._cond.notify_all()
            job.finished.set()
            job.done.set()
            return

        # Failure / cancellation: the temp file must be gone before the
        # reservation is released.
        try:
            os.unlink(job.temp_path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
        with self._lock:
            rt.job = None
            stopped = job.stop_requested
            job.state = "aborted" if stopped else "failed"
            job.error = error
            if error and not stopped:
                self._fail_orders_for_digest_locked(
                    job.spec.digest,
                    f"层 {job.spec.digest.split(':', 1)[1][:12]} {error}",
                )
            elif stopped:
                self._log_locked(
                    "info",
                    f"层 {job.spec.digest.split(':', 1)[1][:12]} 已停写并清理临时文件",
                )
            job.parked.clear()
            self._cond.notify_all()
        job.finished.set()
        job.done.set()
