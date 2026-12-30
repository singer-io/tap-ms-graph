from abc import ABC, abstractmethod
from typing import Any, Dict, Tuple, Iterator, List
from singer import (
    Transformer,
    get_bookmark,
    get_logger,
    metrics,
    write_bookmark,
    write_record,
    write_schema,
    metadata
)
from singer.utils import strftime, strptime_to_utc
from tap_ms_graph.exceptions import MsGraphNotFoundError

LOGGER = get_logger()


class BaseStream(ABC):
    """
    A Base Class providing structure and boilerplate for generic streams
    and required attributes for any kind of stream
    ~~~
    Provides:
     - Basic Attributes (stream_name,replication_method,key_properties)
     - Helper methods for catalog generation
     - `sync` and `get_records` method for performing sync
    """

    url_endpoint = ""
    path = ""
    next_page_key = "@odata.nextLink"
    headers = {'Accept': 'application/json'}
    children = []
    parent = ""
    data_key = ""
    parent_bookmark_key = ""
    http_method = "GET"
    supports_top = True

    def __init__(self, client=None, catalog=None) -> None:
        self.client = client
        self.catalog = catalog
        self.schema = catalog.schema.to_dict()
        self.metadata = metadata.to_map(catalog.metadata)
        self.child_to_sync = []
        self.params = {}
        self.data_payload = dict()
        self.page_size = self.client.config.get("page_size", 999)

    @property
    @abstractmethod
    def tap_stream_id(self) -> str:
        """Unique identifier for the stream.

        This is allowed to be different from the name of the stream, in
        order to allow for sources that have duplicate stream names.
        """

    @property
    @abstractmethod
    def replication_method(self) -> str:
        """Defines the sync mode of a stream."""

    @property
    @abstractmethod
    def replication_keys(self) -> List:
        """Defines the replication key for incremental sync mode of a
        stream."""

    @property
    @abstractmethod
    def key_properties(self) -> Tuple[str, str]:
        """List of key properties for stream."""

    def is_selected(self):
        return metadata.get(self.metadata, (), "selected")

    @classmethod
    def check_access(cls, client, parent_record: Dict = None) -> None:
        """Makes a lightweight API call ($top=1) to verify that the credentials
        have read access to this stream's endpoint.

        Child streams (those with a non-empty ``parent`` attribute) depend on a
        parent object ID that is only available at sync time, so their access is
        governed by their parent stream's permissions and they are skipped here.

        Raises:
            MsGraphForbiddenError: if the API returns 403 Forbidden, or a 400
                that indicates a licensing / feature restriction (e.g. "Tenant
                does not have a SPO license.").
        """
        if cls.parent and parent_record is None:
            # Child streams are controlled by the parent stream's permissions.
            # Without a sample parent record we cannot build the child URL, so
            # skip the check here; the caller is responsible for supplying a
            # parent_record when it wants to probe child stream access.
            return

        from collections import defaultdict
        from tap_ms_graph.exceptions import MsGraphForbiddenError, MsGraphUnauthorizedError, MsGraphBadRequestError

        if cls.parent:
            # Substitute every {placeholder} in the path with the parent's id
            # regardless of the placeholder name (user_id, group_id, etc.).
            url_path = cls.path.lstrip('/').format_map(defaultdict(lambda: parent_record['id']))
            endpoint = f"{client.base_url}/{url_path}"
        else:
            endpoint = f"{client.base_url}/{cls.path}"

        params = {"$top": "1"} if cls.supports_top else {}
        client.get(endpoint, params, cls.headers)

    @abstractmethod
    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """
        Performs a replication sync for the stream.
        ~~~
        Args:
         - state (dict): represents the state file for the tap.
         - transformer (object): A Object of the singer.transformer class.
         - parent_obj (dict): The parent object for the stream.

        Returns:
         - bool: The return value. True for success, False otherwise.

        Docs:
         - https://github.com/singer-io/getting-started/blob/master/docs/SYNC_MODE.md
        """


    def get_records(self) -> Iterator:
        """Interacts with api client interaction and pagination."""
        next_page = 1
        params = self.params
        while next_page:
            try:
                response = self.client.get(
                    self.url_endpoint, params, self.headers, self.path
                )
            except MsGraphNotFoundError:
                LOGGER.warning(
                    "Resource not found for stream '%s' (endpoint: %s); skipping.",
                    self.tap_stream_id,
                    self.url_endpoint,
                )
                return
            raw_records = response.get(self.data_key, [])
            next_page = response.get(self.next_page_key)
            if next_page:
                # The nextLink URL already contains all query params (e.g. $top,
                # $skiptoken), so passing params again would duplicate them.
                self.url_endpoint = next_page
                params = {}
            yield from raw_records

    def write_schema(self) -> None:
        """
        Write a schema message.
        """
        try:
            write_schema(self.tap_stream_id, self.schema, self.key_properties)
        except OSError as err:
            LOGGER.error(
                "OS Error while writing schema for: {}".format(self.tap_stream_id)
            )
            raise err

    def update_params(self, **kwargs) -> None:
        """
        Update params for the stream
        """
        self.params.update({
            "$top": self.page_size
            })
        self.params.update(kwargs)

    def modify_object(self, record: Dict, parent_record: Dict = None) -> Dict:
        """
        Modify the record before writing to the stream
        """
        return record

    def get_url_endpoint(self, parent_obj: Dict = None) -> str:
        """
        Get the URL endpoint for the stream
        """
        return self.url_endpoint or f"{self.client.base_url}/{self.path}"

    def update_data_payload(self, parent_obj: Dict = None, **kwargs) -> Dict:
        """
        Constructs the JSON body payload for the API request.
        """
        self.data_payload.update(kwargs)


class IncrementalStream(BaseStream):
    """Base Class for Incremental Stream."""

    def update_params(self, **kwargs) -> None:
        bookmark = strftime(strptime_to_utc(kwargs.pop("updated_since")))
        include_all_parents = kwargs.pop("include_all_parents", False)
        super().update_params(**kwargs)
        if not include_all_parents:
            self.params["$filter"] = f"{self.replication_keys[0]} ge {bookmark}"

    def get_bookmark(self, state: dict, stream: str, key: Any = None) -> str:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        return get_bookmark(
            state,
            stream,
            key or self.replication_keys[0],
            self.client.config["start_date"],
        )

    def write_bookmark(self, state: dict, stream: str, key: Any = None, value: Any = None) -> Dict:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        if not (key or self.replication_keys):
            return state

        current_bookmark = get_bookmark(state, stream, key or self.replication_keys[0], self.client.config["start_date"])
        value = max(current_bookmark, value, key=strptime_to_utc)
        return write_bookmark(
            state, stream, key or self.replication_keys[0], value
        )


    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """Implementation for `type: Incremental` stream."""
        bookmark_key = self.replication_keys[0]
        if self.parent and parent_obj:
            bookmark_key = f"{bookmark_key}:{parent_obj['id']}"
        bookmark_date = self.get_bookmark(state, self.tap_stream_id, key=bookmark_key)
        bookmark_timestamp = strptime_to_utc(bookmark_date)
        current_max_bookmark_date = bookmark_date
        self.params = {}
        self.update_params(
            updated_since=bookmark_date, include_all_parents=bool(self.child_to_sync)
        )
        self.url_endpoint = self.get_url_endpoint(parent_obj)

        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in self.get_records():
                record = self.modify_object(record, parent_obj)
                transformed_record = transformer.transform(
                    record, self.schema, self.metadata
                )

                record_date = transformed_record.get(self.replication_keys[0])
                if record_date is None:
                    raise ValueError(
                        f"Missing {self.replication_keys[0]} for stream "
                        f"'{self.tap_stream_id}', record '{record.get('id')}'"
                    )
                record_timestamp = strptime_to_utc(record_date)
                if record_timestamp >= bookmark_timestamp:
                    if self.is_selected():
                        write_record(self.tap_stream_id, transformed_record)
                        counter.increment()

                    current_max_bookmark_date = max(
                        current_max_bookmark_date, record_date, key=strptime_to_utc
                    )

                for child in self.child_to_sync:
                    child.sync(state=state, transformer=transformer, parent_obj=record)

            state = self.write_bookmark(
                state, self.tap_stream_id, key=bookmark_key, value=current_max_bookmark_date
            )
            return counter.value


class FullTableStream(BaseStream):
    """Base Class for FullTable Stream."""

    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_obj: Dict = None,
    ) -> Dict:
        """Abstract implementation for `type: Fulltable` stream."""
        self.url_endpoint = self.get_url_endpoint(parent_obj)
        self.update_data_payload(parent_obj=parent_obj)
        self.update_params()
        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in self.get_records():
                record = self.modify_object(record, parent_obj)
                transformed_record = transformer.transform(
                    record, self.schema, self.metadata
                )
                if self.is_selected():
                    write_record(self.tap_stream_id, transformed_record)
                    counter.increment()

                for child in self.child_to_sync:
                    child.sync(state=state, transformer=transformer, parent_obj=record)

            return counter.value

