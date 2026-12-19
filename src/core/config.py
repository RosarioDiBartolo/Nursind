from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import ConfigurationError
from .paths import PipelinePaths, build_pipeline_paths


@dataclass(frozen=True, slots=True)
class PipelineConfig:
    config_path: Path
    repository_root: Path
    name: str
    output_dir_stem: Path
    drive_root_id: str
    steps: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def base_output_dir(self) -> Path:
        return self.output_dir_stem

    @property
    def paths(self) -> PipelinePaths:
        return build_pipeline_paths(
            repository_root=self.repository_root,
            output_dir_stem=self.output_dir_stem,
        )

    def step(self, name: str) -> dict[str, Any]:
        value = self.steps.get(name, {})
        if not isinstance(value, dict):
            raise ConfigurationError(f"steps.{name} must be a JSON object")
        return dict(value)


def find_repository_root(start: str | Path | None = None) -> Path:
    current = Path(start or __file__).resolve()
    if current.is_file():
        current = current.parent
    for candidate in (current, *current.parents):
        if (candidate / ".git").exists():
            return candidate
    raise ConfigurationError(f"Unable to locate repository root from {current}")


def _optional_text(value: Any) -> str:
    return str(value or "").strip()


def _resolve_pipeline_name(
    pipeline: dict[str, Any],
    drive: dict[str, Any],
    *,
    fallback: str,
) -> str:
    configured_name = _optional_text(pipeline.get("name"))
    if configured_name:
        return configured_name

    drive_folder_name = (
        _optional_text(drive.get("folder_name"))
        or _optional_text(drive.get("name"))
        or _optional_text(drive.get("root_name"))
    )
    if drive_folder_name:
        return drive_folder_name

    return fallback


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    repository_root = find_repository_root()
    config_path = Path(path).expanduser()
    config_path = config_path.resolve()

    try:
        payload = json.loads(config_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigurationError(f"Pipeline config not found: {config_path}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigurationError(f"Invalid JSON in {config_path}: {exc}") from exc

    if not isinstance(payload, dict):
        raise ConfigurationError("Pipeline config must be a JSON object")
    pipeline = payload.get("pipeline", {})
    drive = payload.get("drive")
    steps = payload.get("steps", {})
    if not isinstance(pipeline, dict):
        raise ConfigurationError("pipeline must be a JSON object")
    if not isinstance(drive, dict):
        raise ConfigurationError("Missing drive configuration object")
    if not isinstance(steps, dict):
        raise ConfigurationError("steps must be a JSON object")

    root_id = _optional_text(drive.get("root_id"))
    if not root_id:
        raise ConfigurationError("drive.root_id is required")
    name = _resolve_pipeline_name(pipeline, drive, fallback=config_path.parent.name)

    base_output_dir = Path(
        _optional_text(pipeline.get("base_output_dir")) or "output"
    ).expanduser()
    output_dir_stem = base_output_dir
    if not output_dir_stem.is_absolute():
        output_dir_stem = config_path.parent / output_dir_stem

    return PipelineConfig(
        config_path=config_path,
        repository_root=repository_root,
        name=name,
        output_dir_stem=output_dir_stem.resolve(),
        drive_root_id=root_id,
        steps={str(key): dict(value) for key, value in steps.items() if isinstance(value, dict)},
    )


def merge_steps(base: dict, overrides: dict) -> dict:
    """Recursive overlay; lists and scalars replace rather than concatenate."""
    from copy import deepcopy
    result = deepcopy(base)
    for key, value in overrides.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge_steps(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _step_settings(value, label):
    if not isinstance(value, dict) or any(not isinstance(v, dict) for v in value.values()):
        raise ConfigurationError(f'{label} must contain step objects')
    return value


def load_lot_config(folder: str | Path) -> PipelineConfig:
    """Resolve identity from the lot manifest and settings from its owning block."""
    from core.run_manifest import CONFIG, read_lot, read_manifest, relative_path
    from core.drive.io_json import load_json
    lot = read_lot(folder)
    if lot.block is None:
        raise ConfigurationError(f'Blocco con manifest mancante per {lot.folder}')
    path = lot.block / CONFIG
    if not path.is_file():
        raise ConfigurationError(f'Configurazione blocco mancante: {path}')
    payload = load_json(str(path))
    if not isinstance(payload, dict) or set(payload) - {'$schema', 'steps', 'overrides'}:
        raise ConfigurationError(f'Configurazione blocco non valida: {path} (solo steps e overrides)')
    base = _step_settings(payload.get('steps', {}), 'steps')
    overrides = payload.get('overrides', {})
    if not isinstance(overrides, dict):
        raise ConfigurationError('overrides must be an object keyed by lot path')
    for key, settings in overrides.items():
        if relative_path(key).as_posix() != key:
            raise ConfigurationError(f'Percorso override non canonico: {key}')
        target = lot.block / relative_path(key)
        if target.resolve() != target or not read_manifest(target, 'lot'):
            raise ConfigurationError(f'Override riferito a un lotto non dichiarato: {key}')
        _step_settings(settings, f'overrides.{key}')
    return PipelineConfig(config_path=path, repository_root=find_repository_root(),
                          name=lot.manifest['name'], output_dir_stem=lot.artifacts,
                          drive_root_id=lot.manifest['drive_root_id'],
                          steps=merge_steps(base, overrides.get(lot.key, {})))
