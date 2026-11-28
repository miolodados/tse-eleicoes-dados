"""Sincroniza os metadados compilados (dataset-metadata.json) no Kaggle via kagglesdk.

Nota: `kagglehub.dataset_upload()` envia arquivos e cria versões, mas não aplica
campos de `dataset-metadata.json` (`title`, `subtitle`, `description`, `licenses`,
`isPrivate`, `keywords`, `collaborators`). Este script aplica esses metadados via
`KaggleClient().datasets.dataset_api_client.update_dataset_metadata()`.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from kagglesdk.datasets.types.dataset_api_service import (
    ApiGetDatasetMetadataRequest,
    ApiGetDatasetRequest,
)
from kagglesdk.datasets.types.dataset_types import (
    CollaboratorType,
    DatasetCollaborator,
    DatasetSettings,
    SettingsLicense,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_METADATA_PATH = REPO_ROOT / "configs" / "kaggle_metadata" / "dataset-metadata.json"


def _load_kaggle_env(env_path: Path | None = None) -> None:
    """Carrega `KAGGLE_API_TOKEN` de `.env` local apenas se ausente no ambiente."""
    if os.getenv("KAGGLE_API_TOKEN"):
        return
    candidate = env_path or (REPO_ROOT / ".env")
    if not candidate.exists():
        return
    for raw_line in candidate.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == "KAGGLE_API_TOKEN":
            token = value.strip().strip('"').strip("'")
            if token:
                os.environ["KAGGLE_API_TOKEN"] = token
            return


def build_dataset_settings(meta: dict[str, Any]) -> tuple[str, str, DatasetSettings]:
    """Constrói `(owner_slug, dataset_slug, DatasetSettings)` a partir do JSON compilado."""
    dataset_id = str(meta.get("id") or "").strip()
    if "/" not in dataset_id:
        raise ValueError(f"Campo 'id' inválido em dataset-metadata.json: {dataset_id!r}")
    owner_slug, dataset_slug = (part.strip() for part in dataset_id.split("/", 1))
    if not owner_slug or not dataset_slug:
        raise ValueError(f"Slug owner/dataset vazio em 'id': {dataset_id!r}")

    settings = DatasetSettings()
    settings.title = str(meta["title"])
    if meta.get("subtitle"):
        settings.subtitle = str(meta["subtitle"])
    if meta.get("description"):
        settings.description = str(meta["description"])
    settings.is_private = bool(meta.get("isPrivate", False))
    if meta.get("expectedUpdateFrequency"):
        settings.expected_update_frequency = str(meta["expectedUpdateFrequency"])
    if meta.get("keywords"):
        settings.keywords = [str(k) for k in meta["keywords"]]

    licenses: list[SettingsLicense] = []
    for lic in meta.get("licenses") or []:
        name = lic.get("name") if isinstance(lic, dict) else str(lic)
        if name:
            obj = SettingsLicense()
            obj.name = str(name)
            licenses.append(obj)
    if licenses:
        settings.licenses = licenses

    collaborators: list[DatasetCollaborator] = []
    for col in meta.get("collaborators") or []:
        if not isinstance(col, dict) or not col.get("username"):
            continue
        role_name = str(col.get("role") or "READER").strip().upper()
        role_enum = getattr(CollaboratorType, role_name, None)
        if role_enum is None:
            raise ValueError(f"Papel de colaborador inválido: {role_name!r}")
        c_obj = DatasetCollaborator()
        c_obj.username = str(col["username"])
        c_obj.role = role_enum
        collaborators.append(c_obj)
    if collaborators:
        settings.collaborators = collaborators

    return owner_slug, dataset_slug, settings


def build_metadata_payload(settings: DatasetSettings) -> dict[str, Any]:
    """Serializa `DatasetSettings` garantindo envio explícito de `isPrivate` (mesmo `False`)."""
    payload = settings.to_dict(ignore_defaults=True)
    payload["isPrivate"] = bool(settings.is_private)
    return payload


def sync_metadata(metadata_path: Path, *, dry_run: bool = False) -> dict[str, Any]:
    """Lê `metadata_path`, valida e aplica os metadados no Kaggle (exceto em `--dry-run`)."""
    meta = json.loads(metadata_path.read_text(encoding="utf-8"))
    owner_slug, dataset_slug, settings = build_dataset_settings(meta)
    payload_dict = build_metadata_payload(settings)

    if dry_run:
        return {
            "dry_run": True,
            "owner_slug": owner_slug,
            "dataset_slug": dataset_slug,
            "title": payload_dict.get("title"),
            "is_private": payload_dict.get("isPrivate"),
            "licenses": payload_dict.get("licenses"),
            "collaborators": payload_dict.get("collaborators"),
            "keywords": payload_dict.get("keywords"),
            "expected_update_frequency": payload_dict.get("expectedUpdateFrequency"),
            "description_chars": len(payload_dict.get("description") or ""),
        }

    _load_kaggle_env()
    from kagglesdk import KaggleClient
    from kagglesdk.datasets.types.dataset_api_service import ApiUpdateDatasetMetadataRequest

    with KaggleClient() as client:
        # Envia via sessão autenticada do KaggleClient mantendo `isPrivate: false` explícito,
        # pois `KaggleObject.to_dict()` omite booleanos `False` por padrão.
        http_client = client.datasets.dataset_api_client._client
        http_client._init_session()

        def _post_settings(cfg_payload: dict[str, Any]) -> dict[str, Any]:
            upd_req = ApiUpdateDatasetMetadataRequest()
            upd_req.owner_slug = owner_slug
            upd_req.dataset_slug = dataset_slug
            upd_req.settings = settings
            prepared = http_client._prepare_request(
                "datasets.DatasetApiService", "UpdateDatasetMetadata", upd_req
            )
            body_obj = json.loads(prepared.body)
            body_obj["settings"] = cfg_payload
            prepared.body = json.dumps(body_obj).encode("utf-8")
            if "Content-Length" in prepared.headers:
                prepared.headers["Content-Length"] = str(len(prepared.body))
            env_settings = http_client._session.merge_environment_settings(
                prepared.url, {}, None, None, None
            )
            resp = http_client._session.send(prepared, **env_settings)
            resp.raise_for_status()
            return resp.json() if resp.text.strip() else {}

        res_body = _post_settings(payload_dict)
        errors = res_body.get("errors") or []
        if errors and any("collaborator usernames" in str(e).lower() for e in errors):
            fallback_payload = dict(payload_dict)
            fallback_payload.pop("collaborators", None)
            res_body = _post_settings(fallback_payload)
            errors = res_body.get("errors") or []
        if errors:
            raise RuntimeError(f"Erro ao atualizar metadados no Kaggle: {errors}")

        ds_req = ApiGetDatasetRequest()
        ds_req.owner_slug = owner_slug
        ds_req.dataset_slug = dataset_slug
        ds = client.datasets.dataset_api_client.get_dataset(ds_req)

        m_req = ApiGetDatasetMetadataRequest()
        m_req.owner_slug = owner_slug
        m_req.dataset_slug = dataset_slug
        meta_resp = client.datasets.dataset_api_client.get_dataset_metadata(m_req)

    return {
        "dry_run": False,
        "ref": ds.ref,
        "version": ds.current_version_number,
        "total_bytes": ds.total_bytes,
        "is_private": ds.is_private,
        "title": meta_resp.info.title if meta_resp.info else ds.title,
        "licenses": [str(x.name) for x in (meta_resp.info.licenses or [])]
        if meta_resp.info
        else [],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Sincroniza metadados do dataset TSE 2026.")
    parser.add_argument(
        "--metadata",
        type=Path,
        default=DEFAULT_METADATA_PATH,
        help="Caminho para dataset-metadata.json compilado.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Apenas valida e resume DatasetSettings sem chamar a API do Kaggle.",
    )
    args = parser.parse_args()
    summary = sync_metadata(args.metadata, dry_run=args.dry_run)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
