from datetime import timedelta
from typing import Dict, Iterator, List
from singer import get_logger
from singer.utils import strftime, strptime_to_utc
from tap_ms_graph.streams.abstracts import IncrementalStream

LOGGER = get_logger()


class ChatMessages(IncrementalStream):
    tap_stream_id = "chat_messages"
    key_properties = ["id", "chat_id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["lastModifiedDateTime"]
    data_key = "value"
    path = "chats/{chat_id}/messages"
    parent = "chats"

    def update_params(self, **kwargs) -> None:
        bookmark = strptime_to_utc(kwargs["updated_since"]) - timedelta(seconds=1)
        super().update_params(**kwargs)
        self.params["$filter"] = f"lastModifiedDateTime gt {strftime(bookmark)}"
        self.params["$orderby"] = "lastModifiedDateTime desc"
        self.params["$top"] = min(self.page_size, 50)

    def get_url_endpoint(self, parent_obj: Dict = None) -> str:
        """Constructs the API endpoint URL for fetching chat messages for a given chat."""
        if not parent_obj or 'id' not in parent_obj:
            raise ValueError("parent_obj must be provided with an 'id' key.")
        return f"{self.client.base_url}/{self.path.format(chat_id = parent_obj['id'])}"

    def modify_object(self, record: Dict, parent_record: Dict = None) -> Dict:
        """
        Modify the record before writing to the stream
        """
        if parent_record:
            record["chat_id"] = parent_record.get("id")
        return record
