from typing import Dict, Iterator, List
from singer import get_logger
from tap_ms_graph.streams.abstracts import IncrementalStream

LOGGER = get_logger()


class AuditLogsSignins(IncrementalStream):
    tap_stream_id = "audit_logs_signins"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["createdDateTime"]
    data_key = "value"
    path = "auditLogs/signIns"
