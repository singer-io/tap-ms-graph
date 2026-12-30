from singer import get_logger
from tap_ms_graph.streams.abstracts import IncrementalStream

LOGGER = get_logger()


class Applications(IncrementalStream):
    tap_stream_id = "applications"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["createdDateTime"]
    data_key = "value"
    path = "applications"
