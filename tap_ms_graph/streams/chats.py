from typing import Dict, Iterator, List
from singer import get_logger
from tap_ms_graph.streams.abstracts import FullTableStream

LOGGER = get_logger()


class Chats(FullTableStream):
    tap_stream_id = "chats"
    key_properties = ["id"]
    replication_method = "FULL_TABLE"
    replication_keys = []
    data_key = "value"
    path = "chats"
    children = ["chat_messages"]

    def update_params(self, **kwargs) -> None:
        super().update_params(**kwargs)
        self.params["$top"] = min(self.page_size, 50)
