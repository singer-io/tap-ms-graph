from typing import Dict, Iterator, List
from singer import get_logger
from tap_ms_graph.streams.groups import Groups

LOGGER = get_logger()


class Teams(Groups):
    tap_stream_id = "teams"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["createdDateTime"]
    data_key = "value"
    children = []
    path = "groups"

    def update_params(self, **kwargs) -> None:
        super().update_params(**kwargs)
        team_filter = "resourceProvisioningOptions/Any(x:x eq 'Team')"
        if "$filter" in self.params:
            team_filter = f"{team_filter} and {self.params['$filter']}"
        self.params["$filter"] = team_filter
