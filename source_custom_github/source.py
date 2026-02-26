import logging
import os
from typing import Any, List, Mapping

from airbyte_cdk.sources.streams import Stream
from source_github.source import SourceGithub

from . import constants as custom_constants
from .stream_factory import create_custom_streams

logger = logging.getLogger("airbyte")

MANIFEST_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "manifest.yaml",
)


class CustomSourceGithub(SourceGithub):
    """
    Extends airbyte/source-github with additional streams defined in manifest.yaml.

    All 35+ base streams are preserved unchanged.  Custom streams inherit the
    same authentication, rate-limiting, pagination, and per-repository slicing.
    """

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        base_streams = super().streams(config)

        if not os.path.isfile(MANIFEST_PATH):
            logger.warning("manifest.yaml not found at %s — returning base streams only.", MANIFEST_PATH)
            return base_streams

        authenticator = self._get_authenticator(config)
        config = self._validate_and_transform_config(config)
        _, repositories, _ = self._get_org_repositories(config=config, authenticator=authenticator)

        page_size = config.get(
            "page_size_for_large_streams",
            custom_constants.DEFAULT_PAGE_SIZE_FOR_LARGE_STREAM,
        )
        access_token_type, _ = self.get_access_token(config)
        max_waiting_time = config.get("max_waiting_time", 10) * 60

        repository_args = {
            "authenticator": authenticator,
            "api_url": config.get("api_url", "https://api.github.com"),
            "repositories": repositories,
            "page_size_for_large_streams": page_size,
            "access_token_type": access_token_type,
            "max_waiting_time": max_waiting_time,
        }

        custom_streams = create_custom_streams(
            yaml_path=MANIFEST_PATH,
            connector_config=config,
            **repository_args,
        )

        logger.info(
            "Loaded %d custom stream(s): %s",
            len(custom_streams),
            [s.name for s in custom_streams],
        )

        return base_streams + custom_streams
