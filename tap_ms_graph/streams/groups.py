from typing import Dict, Iterator, List
from singer import get_logger
from tap_ms_graph.streams.abstracts import IncrementalStream

LOGGER = get_logger()


class Groups(IncrementalStream):
    tap_stream_id = "groups"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["createdDateTime"]
    data_key = "value"
    path = "groups"
    children = ["group_owner", "group_member"]
    headers = {"Accept": "application/json", "ConsistencyLevel": "eventual"}

    def update_params(self, **kwargs) -> None:
        super().update_params(**kwargs)
        self.params["$count"] = "true"
