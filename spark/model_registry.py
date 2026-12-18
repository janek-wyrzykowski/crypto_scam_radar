"""Versioned Model Registry enabling Batch-to-Speed model handoff (local & HDFS).

Batch training jobs serialize models with ``joblib`` alongside a structured
``metadata.json`` (feature definitions, hyperparameters, evaluation metrics,
decision threshold) and atomically update ``latest.json``. Speed-layer and
correlation jobs load the promoted artifact via ``load_latest_model()``.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from typing import Any, Callable, Mapping

import joblib


DEFAULT_REGISTRY_URI = "hdfs://localhost:9000/models"
LOGGER = logging.getLogger(__name__)


def _is_hdfs_uri(uri: str) -> bool:
    return uri.startswith("hdfs://")


def _strip_file_scheme(uri: str) -> Path:
    if uri.startswith("file://"):
        return Path(uri[len("file://") :])
    return Path(uri)


def _hdfs_cmd(hdfs_bin: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [hdfs_bin, "dfs", *args],
        check=True,
        capture_output=True,
        text=True,
    )


def _resolve_metric(metadata: Mapping[str, Any], metric_key: str) -> float | None:
    """Resolve a numeric metric from ``metadata`` (supports dotted paths and ``metrics``)."""
    current: Any = metadata
    for part in metric_key.split("."):
        if isinstance(current, Mapping) and part in current:
            current = current[part]
        else:
            current = None
            break
    if current is None and "." not in metric_key:
        metrics_block = metadata.get("metrics")
        if isinstance(metrics_block, Mapping) and metric_key in metrics_block:
            current = metrics_block[metric_key]
    if isinstance(current, (int, float)) and not isinstance(current, bool):
        return float(current)
    return None


class ModelRegistry:
    """Persist and load versioned ML model artifacts on local disk or HDFS."""

    def __init__(
        self,
        base_uri: str = DEFAULT_REGISTRY_URI,
        hdfs_bin: str = "/opt/bigdata/hadoop/bin/hdfs",
    ) -> None:
        if not base_uri.strip():
            raise ValueError("Model registry base_uri must not be empty")
        self._base_uri = base_uri.rstrip("/")
        self._hdfs_bin = hdfs_bin

    @property
    def base_uri(self) -> str:
        return self._base_uri

    def _evaluate_promotion_gate(
        self,
        model_name: str,
        metadata: Mapping[str, Any],
        promote: bool,
        metric_key: str | None,
        min_score: float | None,
        require_improvement: bool,
        force: bool,
    ) -> tuple[bool, str]:
        """Decide whether ``latest.json`` should advance to this candidate version."""
        if not promote:
            return False, "promote_disabled"
        if force:
            return True, "forced_promotion"
        if min_score is None and not require_improvement:
            return True, "promoted"
        if not metric_key:
            raise ValueError(
                "metric_key is required when min_score or require_improvement is enabled"
            )

        candidate_score = _resolve_metric(metadata, metric_key)
        if candidate_score is None:
            return False, f"rejected_missing_metric:{metric_key}"
        if min_score is not None and candidate_score < min_score:
            return (
                False,
                f"rejected_below_min_score:{metric_key}={candidate_score:.4f}<{min_score:.4f}",
            )

        if require_improvement:
            current_meta = self.get_latest_metadata(model_name)
            if current_meta is not None:
                current_score = _resolve_metric(current_meta, metric_key)
                if current_score is not None and candidate_score < current_score:
                    return (
                        False,
                        f"rejected_regression:{metric_key}={candidate_score:.4f}<{current_score:.4f}",
                    )
        return True, f"passed_quality_gate:{metric_key}={candidate_score:.4f}"

    def save_model(
        self,
        model_name: str,
        model_obj: Any,
        metadata: Mapping[str, Any],
        version: str | None = None,
        promote: bool = True,
        metric_key: str | None = None,
        min_score: float | None = None,
        require_improvement: bool = False,
        force: bool = False,
    ) -> dict[str, Any]:
        """Serialize a trained model + metadata and optionally promote ``latest``.

        The artifact is always archived under ``<model_name>/<version>/``.
        When ``min_score`` or ``require_improvement`` is configured (and
        ``force=False``), ``latest.json`` is updated only if the candidate passes
        the quality gate.
        """
        clean_name = model_name.strip()
        if not clean_name or "/" in clean_name:
            raise ValueError(f"Invalid model_name: {model_name!r}")

        should_promote, promotion_reason = self._evaluate_promotion_gate(
            model_name=clean_name,
            metadata=metadata,
            promote=promote,
            metric_key=metric_key,
            min_score=min_score,
            require_improvement=require_improvement,
            force=force,
        )

        ver = version or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        saved_at = datetime.now(timezone.utc).isoformat()
        enriched_meta = {
            **dict(metadata),
            "model_name": clean_name,
            "version": ver,
            "saved_at_utc": saved_at,
            "artifact_file": "model.joblib",
            "promoted": should_promote,
            "promotion_reason": promotion_reason,
        }
        pointer = {
            "model_name": clean_name,
            "version": ver,
            "updated_at_utc": saved_at,
        }

        if _is_hdfs_uri(self._base_uri):
            self._save_to_hdfs(
                clean_name, ver, model_obj, enriched_meta, pointer, should_promote
            )
        else:
            self._save_to_local(
                clean_name, ver, model_obj, enriched_meta, pointer, should_promote
            )

        return enriched_meta

    def get_latest_pointer(self, model_name: str) -> dict[str, Any] | None:
        """Read ``latest.json`` without downloading the serialized model binary."""
        clean_name = model_name.strip()
        if not clean_name:
            raise ValueError("model_name must not be empty")
        if _is_hdfs_uri(self._base_uri):
            hdfs_pointer = f"{self._base_uri}/{clean_name}/latest.json"
            with tempfile.TemporaryDirectory() as tmpdir:
                pointer_local = Path(tmpdir) / "latest.json"
                try:
                    _hdfs_cmd(self._hdfs_bin, "-get", hdfs_pointer, str(pointer_local))
                except subprocess.CalledProcessError:
                    return None
                return json.loads(pointer_local.read_text(encoding="utf-8"))

        pointer_path = _strip_file_scheme(self._base_uri) / clean_name / "latest.json"
        if not pointer_path.exists():
            return None
        return json.loads(pointer_path.read_text(encoding="utf-8"))

    def get_latest_metadata(self, model_name: str) -> dict[str, Any] | None:
        """Read ``metadata.json`` for the currently promoted model, if any."""
        pointer = self.get_latest_pointer(model_name)
        if pointer is None:
            return None
        clean_name = model_name.strip()
        ver = pointer["version"]
        if _is_hdfs_uri(self._base_uri):
            hdfs_meta = f"{self._base_uri}/{clean_name}/{ver}/metadata.json"
            with tempfile.TemporaryDirectory() as tmpdir:
                meta_local = Path(tmpdir) / "metadata.json"
                try:
                    _hdfs_cmd(self._hdfs_bin, "-get", hdfs_meta, str(meta_local))
                except subprocess.CalledProcessError:
                    return None
                return json.loads(meta_local.read_text(encoding="utf-8"))

        meta_path = (
            _strip_file_scheme(self._base_uri) / clean_name / ver / "metadata.json"
        )
        if not meta_path.exists():
            return None
        return json.loads(meta_path.read_text(encoding="utf-8"))

    def _save_to_local(
        self,
        model_name: str,
        version: str,
        model_obj: Any,
        metadata: Mapping[str, Any],
        pointer: Mapping[str, Any],
        promote: bool,
    ) -> None:
        root = _strip_file_scheme(self._base_uri) / model_name
        ver_dir = root / version
        ver_dir.mkdir(parents=True, exist_ok=True)
        joblib.dump(model_obj, ver_dir / "model.joblib")
        (ver_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        if promote:
            tmp_pointer = root / ".latest.json.tmp"
            tmp_pointer.write_text(
                json.dumps(pointer, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            tmp_pointer.replace(root / "latest.json")

    def _save_to_hdfs(
        self,
        model_name: str,
        version: str,
        model_obj: Any,
        metadata: Mapping[str, Any],
        pointer: Mapping[str, Any],
        promote: bool,
    ) -> None:
        hdfs_model_root = f"{self._base_uri}/{model_name}"
        hdfs_ver_dir = f"{hdfs_model_root}/{version}"
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            model_file = tmp / "model.joblib"
            meta_file = tmp / "metadata.json"
            pointer_file = tmp / "latest.json"
            joblib.dump(model_obj, model_file)
            meta_file.write_text(
                json.dumps(metadata, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            _hdfs_cmd(self._hdfs_bin, "-mkdir", "-p", hdfs_ver_dir)
            _hdfs_cmd(self._hdfs_bin, "-put", "-f", str(model_file), f"{hdfs_ver_dir}/model.joblib")
            _hdfs_cmd(self._hdfs_bin, "-put", "-f", str(meta_file), f"{hdfs_ver_dir}/metadata.json")
            if promote:
                pointer_file.write_text(
                    json.dumps(pointer, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                _hdfs_cmd(self._hdfs_bin, "-put", "-f", str(pointer_file), f"{hdfs_model_root}/latest.json")

    def load_latest_model(self, model_name: str) -> tuple[Any, dict[str, Any]]:
        """Load the promoted ``latest`` version of ``model_name`` and its metadata."""
        clean_name = model_name.strip()
        if not clean_name:
            raise ValueError("model_name must not be empty")

        if _is_hdfs_uri(self._base_uri):
            return self._load_from_hdfs(clean_name)
        return self._load_from_local(clean_name)

    def _load_from_local(self, model_name: str) -> tuple[Any, dict[str, Any]]:
        root = _strip_file_scheme(self._base_uri) / model_name
        pointer_path = root / "latest.json"
        if not pointer_path.exists():
            raise FileNotFoundError(
                f"No promoted model pointer found at {pointer_path}"
            )
        pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
        ver_dir = root / pointer["version"]
        metadata = json.loads((ver_dir / "metadata.json").read_text(encoding="utf-8"))
        model_obj = joblib.load(ver_dir / metadata.get("artifact_file", "model.joblib"))
        return model_obj, metadata

    def _load_from_hdfs(self, model_name: str) -> tuple[Any, dict[str, Any]]:
        hdfs_model_root = f"{self._base_uri}/{model_name}"
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            pointer_local = tmp / "latest.json"
            _hdfs_cmd(self._hdfs_bin, "-get", f"{hdfs_model_root}/latest.json", str(pointer_local))
            pointer = json.loads(pointer_local.read_text(encoding="utf-8"))
            hdfs_ver_dir = f"{hdfs_model_root}/{pointer['version']}"

            meta_local = tmp / "metadata.json"
            model_local = tmp / "model.joblib"
            _hdfs_cmd(self._hdfs_bin, "-get", f"{hdfs_ver_dir}/metadata.json", str(meta_local))
            metadata = json.loads(meta_local.read_text(encoding="utf-8"))
            artifact_name = metadata.get("artifact_file", "model.joblib")
            _hdfs_cmd(self._hdfs_bin, "-get", f"{hdfs_ver_dir}/{artifact_name}", str(model_local))
            model_obj = joblib.load(model_local)
            return model_obj, metadata

    def list_versions(self, model_name: str) -> list[str]:
        """List available saved versions for ``model_name`` in sorted order."""
        clean_name = model_name.strip()
        if _is_hdfs_uri(self._base_uri):
            hdfs_model_root = f"{self._base_uri}/{clean_name}"
            proc = _hdfs_cmd(self._hdfs_bin, "-ls", hdfs_model_root)
            versions = []
            for line in proc.stdout.splitlines():
                parts = line.split()
                if parts and parts[0].startswith("d"):
                    versions.append(Path(parts[-1]).name)
            return sorted(versions)

        root = _strip_file_scheme(self._base_uri) / clean_name
        if not root.exists():
            return []
        return sorted(p.name for p in root.iterdir() if p.is_dir())

    def delete_local_model(self, model_name: str) -> None:
        """Helper for test cleanup on local registries."""
        if _is_hdfs_uri(self._base_uri):
            raise RuntimeError("Refusing to delete HDFS model registry entries")
        root = _strip_file_scheme(self._base_uri) / model_name
        if root.exists():
            shutil.rmtree(root)


class HotReloadingModelHandle:
    """Thread-safe/micro-batch-friendly model cache with periodic hot-reload.

    Checks ``latest.json`` at most once every ``refresh_interval_seconds`` and
    downloads a new ``model.joblib`` only when the promoted version changes.
    On transient HDFS/IO errors during refresh, logs a warning and falls back
    to the previously loaded model so Speed-Layer micro-batches never crash.
    """

    def __init__(
        self,
        registry: ModelRegistry,
        model_name: str,
        refresh_interval_seconds: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if refresh_interval_seconds < 0:
            raise ValueError("refresh_interval_seconds must be >= 0")
        self._registry = registry
        self._model_name = model_name
        self._refresh_interval_seconds = float(refresh_interval_seconds)
        self._clock = clock
        self._model, self._metadata = self._registry.load_latest_model(model_name)
        self._version: str = str(self._metadata.get("version", ""))
        self._last_checked: float = self._clock()
        self._reload_count: int = 0

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def version(self) -> str:
        return self._version

    @property
    def metadata(self) -> dict[str, Any]:
        return dict(self._metadata)

    @property
    def reload_count(self) -> int:
        return self._reload_count

    def get(self, force_check: bool = False) -> tuple[Any, dict[str, Any]]:
        """Return ``(model, metadata)``, hot-reloading if a newer version is promoted."""
        now = self._clock()
        due = force_check or (now - self._last_checked >= self._refresh_interval_seconds)
        if due:
            self._last_checked = now
            try:
                pointer = self._registry.get_latest_pointer(self._model_name)
                if pointer and str(pointer.get("version", "")) != self._version:
                    new_model, new_meta = self._registry.load_latest_model(
                        self._model_name
                    )
                    self._model = new_model
                    self._metadata = new_meta
                    self._version = str(new_meta.get("version", ""))
                    self._reload_count += 1
                    LOGGER.info(
                        "Hot-reloaded model %s to version %s",
                        self._model_name,
                        self._version,
                    )
            except Exception as exc:  # pragma: no cover - defensive fallback
                LOGGER.warning(
                    "Model refresh failed for %s (keeping version %s): %s",
                    self._model_name,
                    self._version,
                    exc,
                )
        return self._model, self._metadata
