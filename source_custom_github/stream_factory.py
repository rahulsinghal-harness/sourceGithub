import logging
from typing import Any, Dict, Iterable, List, Mapping, MutableMapping, Optional

import yaml

from source_github.streams import GithubStream

logger = logging.getLogger("airbyte")


def _build_json_schema(schema_def: dict) -> dict:
    schema = {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "additionalProperties": True,
        "properties": schema_def.get("properties", {}),
    }
    return schema


def _make_stream_class(stream_cfg: dict, connector_config: Mapping[str, Any]) -> type:
    """
    Dynamically build a GithubStream subclass from a single manifest entry.

    Supports two response shapes:
      - response_mode: "single_object"  →  wraps the whole JSON dict into one record
      - default (array)                 →  iterates over a JSON array (or extracts via response_key)
    """
    s_name: str = stream_cfg["name"]
    s_path: str = stream_cfg["path"].lstrip("/")
    s_pk = stream_cfg.get("primary_key", "id")
    s_response_mode: str = stream_cfg.get("response_mode", "array")
    s_wrap_key: Optional[str] = stream_cfg.get("response_wrap_key")
    s_response_key: Optional[str] = stream_cfg.get("response_key")
    s_max_pages: Optional[int] = stream_cfg.get("max_pages")
    s_schema: dict = _build_json_schema(stream_cfg.get("schema", {}))

    s_extra_params: Dict[str, str] = dict(stream_cfg.get("params", {}))
    for param_name, config_key in stream_cfg.get("params_from_config", {}).items():
        config_val = connector_config.get(config_key)
        if config_val is not None:
            s_extra_params[param_name] = str(config_val)

    class _Custom(GithubStream):
        primary_key = s_pk

        @property
        def name(self) -> str:  # type: ignore[override]
            return s_name

        def path(self, stream_slice: Mapping[str, Any] = None, **kwargs) -> str:
            p = s_path
            if stream_slice and "repository" in stream_slice:
                p = p.replace("{repository}", stream_slice["repository"])
            return p

        def request_params(
            self,
            stream_state: Mapping[str, Any],
            stream_slice: Mapping[str, Any] = None,
            next_page_token: Mapping[str, Any] = None,
        ) -> MutableMapping[str, Any]:
            params = super().request_params(stream_state, stream_slice, next_page_token)
            params.update(s_extra_params)
            return params

        def next_page_token(self, response) -> Optional[Mapping[str, Any]]:
            if s_max_pages is not None:
                page = super().next_page_token(response)
                if page and int(page.get("page", 0)) > s_max_pages:
                    return None
                return page
            return super().next_page_token(response)

        def parse_response(
            self,
            response,
            stream_state: Mapping[str, Any] = None,
            stream_slice: Mapping[str, Any] = None,
            next_page_token: Mapping[str, Any] = None,
        ) -> Iterable[Mapping]:
            data = response.json()

            if s_response_mode == "single_object" and isinstance(data, dict):
                record: MutableMapping[str, Any] = {}
                if s_wrap_key:
                    record[s_wrap_key] = data
                else:
                    record = dict(data)
                yield self.transform(record=record, stream_slice=stream_slice)
                return

            if s_response_key and isinstance(data, dict):
                data = data.get(s_response_key, [])

            if isinstance(data, list):
                for item in data:
                    yield self.transform(record=item, stream_slice=stream_slice)
            elif isinstance(data, dict):
                yield self.transform(record=data, stream_slice=stream_slice)

        def get_json_schema(self) -> Mapping[str, Any]:
            return s_schema

        def read_records(self, stream_slice: Mapping[str, Any] = None, **kwargs) -> Iterable[Mapping[str, Any]]:
            try:
                yield from super().read_records(stream_slice=stream_slice, **kwargs)
            except Exception as exc:
                repo = (stream_slice or {}).get("repository", "unknown")
                logger.warning("Stream '%s' skipped for repository '%s': %s", s_name, repo, exc)

    _Custom.__name__ = s_name.title().replace("_", "")
    _Custom.__qualname__ = _Custom.__name__
    return _Custom


def load_manifest(yaml_path: str) -> List[dict]:
    with open(yaml_path, "r") as fh:
        manifest = yaml.safe_load(fh)
    return manifest.get("streams", [])


def create_custom_streams(
    yaml_path: str,
    connector_config: Mapping[str, Any],
    **stream_kwargs,
) -> List[GithubStream]:
    """
    Parse manifest.yaml and return instantiated stream objects.

    stream_kwargs must match the GithubStream constructor:
        repositories, page_size_for_large_streams, authenticator, api_url,
        access_token_type, max_waiting_time
    """
    stream_defs = load_manifest(yaml_path)
    streams: List[GithubStream] = []
    for cfg in stream_defs:
        cls = _make_stream_class(cfg, connector_config)
        try:
            streams.append(cls(**stream_kwargs))
            logger.info("Loaded custom stream: %s", cfg["name"])
        except Exception as exc:
            logger.error("Failed to create custom stream '%s': %s", cfg["name"], exc)
    return streams
