"""Stream type classes for tap-hubspot."""
from abc import ABC
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Set
import copy

from hotglue_singer_sdk.exceptions import InvalidStreamSortException
from hotglue_singer_sdk.helpers.jsonpath import extract_jsonpath
from hotglue_singer_sdk.exceptions import FatalAPIError
from hotglue_etl_exceptions import InvalidCredentialsError
import singer
import logging

import requests
from backports.cached_property import cached_property
from hotglue_singer_sdk import typing as th
from pendulum import parse

from tap_hubspot_beta.client_base import hubspotStreamSchema
from tap_hubspot_beta.client_v1 import hubspotV1Stream, hubspotV1SplitUrlStream, hubspotV1PagingStream
from tap_hubspot_beta.client_v4 import hubspotV4Stream, association_schema
from tap_hubspot_beta.client_v2 import hubspotV2Stream
from tap_hubspot_beta.client_v3 import hubspotHistoryV3Stream, hubspotV3SearchStream, hubspotV3Stream, hubspotV3SingleSearchStream, AssociationsV3ParentStream
from tap_hubspot_beta.utils import ids_from_config, ids_from_filter_clause
import pytz
from urllib.parse import urlencode, quote
import json
from itertools import groupby

from hotglue_singer_sdk.helpers._state import (
    finalize_state_progress_markers,
    log_sort_error
)
import calendar


def _parse_end_date(config) -> Optional[datetime]:
    end_date = config.get("end_date")
    return parse(end_date) if end_date else None


def _normalize_timestamp(value) -> Optional[datetime]:
    """Make record timestamps timezone-aware for comparison."""
    if value is None:
        return None
    if isinstance(value, datetime):
        # The base client's millisecond fallback returns naive UTC datetimes.
        return value if value.tzinfo is not None else value.replace(tzinfo=pytz.UTC)
    if isinstance(value, str) and not value.isdigit():
        return parse(value)
    return datetime.fromtimestamp(int(value) / 1000, tz=pytz.UTC)


class AccountStream(hubspotV1Stream):
    """Account Stream"""

    name = "account"
    path = "integrations/v1/me"
    records_jsonpath = "$"
    primary_keys = ["portalId"]

    schema = th.PropertiesList(
        th.Property("portalId", th.IntegerType),
        th.Property("timeZone", th.StringType),
        th.Property("accountType", th.StringType),
        th.Property("currency", th.StringType),
        th.Property("utcOffset", th.StringType),
        th.Property("utcOffsetMilliseconds", th.IntegerType),
    ).to_dict()


class DispositionsStream(hubspotV1Stream):
    """Dispositions Stream"""

    name = "dispositions"
    path = "calling/v1/dispositions"
    records_jsonpath = "$.[*]"
    primary_keys = ["id"]

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("label", th.StringType),
        th.Property("deleted", th.BooleanType)
    ).to_dict()


class EngagementStream(hubspotV1Stream):
    """Engagement Stream"""

    name = "engagements"
    path = "engagements/v1/engagements/paged"
    records_jsonpath = "$.results[*]"
    primary_keys = ["id"]
    replication_key = None
    page_size = 250
    properties_url = "properties/v2/engagements/properties"

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),
        th.Property("portalId", th.IntegerType),
        th.Property("active", th.BooleanType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("lastUpdated", th.DateTimeType),
        th.Property("createdBy", th.IntegerType),
        th.Property("modifiedBy", th.IntegerType),
        th.Property("ownerId", th.IntegerType),
        th.Property("type", th.StringType),
        th.Property("uid", th.StringType),
        th.Property("timestamp", th.DateTimeType),
        th.Property("source", th.StringType),
        th.Property("allAccessibleTeamIds", th.ArrayType(th.IntegerType)),
        th.Property("queueMembershipIds", th.ArrayType(th.IntegerType)),
        th.Property("bodyPreview", th.StringType),
        th.Property("bodyPreviewIsTruncated", th.BooleanType),
        th.Property("bodyPreviewHtml", th.StringType),
        th.Property("gdprDeleted", th.BooleanType),
        th.Property("contactIds", th.ArrayType(th.IntegerType)),
        th.Property("companyIds", th.ArrayType(th.IntegerType)),
        th.Property("dealIds", th.ArrayType(th.IntegerType)),
        th.Property("ownerIds", th.ArrayType(th.IntegerType)),
        th.Property("workflowIds", th.ArrayType(th.IntegerType)),
        th.Property("ticketIds", th.ArrayType(th.IntegerType)),
        th.Property("contentIds", th.ArrayType(th.IntegerType)),
        th.Property("quoteIds", th.ArrayType(th.IntegerType)),
        th.Property("status", th.StringType),
        th.Property("forObjectType", th.StringType),
        th.Property("subject", th.StringType),
        th.Property("taskType", th.StringType),
        th.Property("reminders", th.ArrayType(th.IntegerType)),
        th.Property("sendDefaultReminder", th.BooleanType),
        th.Property("priority", th.StringType),
        th.Property("isAllDay", th.BooleanType),
        th.Property("body", th.StringType),
        th.Property("disposition", th.StringType),
        th.Property("toNumber", th.StringType),
        th.Property("fromNumber", th.StringType),
        th.Property("durationMilliseconds", th.IntegerType),
        th.Property("recordingUrl", th.StringType),
        th.Property("title", th.StringType),
        th.Property("completionDate", th.DateTimeType),
        th.Property("from", th.CustomType({"type": ["object", "string"]})),
        th.Property("to", th.CustomType({"type": ["array", "string"]})),
        th.Property("cc", th.CustomType({"type": ["array", "string"]})),
        th.Property("bcc", th.CustomType({"type": ["array", "string"]})),
        th.Property("sender", th.CustomType({"type": ["object", "string"]})),
        th.Property("text", th.StringType),
        th.Property("html", th.StringType),
        th.Property("trackerKey", th.StringType),
        th.Property("messageId", th.StringType),
        th.Property("threadId", th.StringType),
        th.Property("emailSendEventId", th.CustomType({"type": ["object", "string"]})),
        th.Property("loggedFrom", th.StringType),
        th.Property("validationSkipped", th.CustomType({"type": ["array", "string"]})),
        th.Property("postSendStatus", th.StringType),
        th.Property("mediaProcessingStatus", th.StringType),
        th.Property("attachedVideoOpened", th.BooleanType),
        th.Property("attachedVideoWatched", th.BooleanType),
        th.Property("pendingInlineImageIds", th.CustomType({"type": ["array", "string"]}))
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        flaten_row = {}
        for group in ["engagement", "associations", "metadata"]:
            flaten_row.update(row[group])
        row = super().post_process(flaten_row, context)
        # force threadId to be a string and keep one typing
        if row.get("threadId"):
            row["threadId"] = str(row.get("threadId"))
        return row


class ContactsStream(hubspotV1SplitUrlStream):
    """Contacts Stream"""

    name = "contacts"
    path = "contacts/v1/lists/all/contacts/all"
    records_jsonpath = "$.contacts[*]"
    primary_keys = ["vid"]
    replication_key = None
    additional_params = dict(showListMemberships=True)
    properties_url = "properties/v1/contacts/properties"
    merge_pk = "vid"
    write_as_contacts_v3 = False

    base_properties = [
        th.Property("vid", th.IntegerType),
        th.Property("addedAt", th.DateTimeType),
        th.Property("portal-id", th.IntegerType),
        th.Property("list-memberships", th.CustomType({"type": ["array", "string"]})),
        th.Property("subscriber_email", th.StringType)
    ]

    def parse_response(self, response):
        response_content = response.json()
        for record in extract_jsonpath(self.records_jsonpath, response_content):
            for identity_profile in record['identity-profiles']:
                    for identity in identity_profile["identities"]:
                        if identity['type'] == 'EMAIL':
                           record['subscriber_email'] = identity['value']
            yield record

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "contact_id": record["vid"],
            "contact_date": record.get("lastmodifieddate"),
            "subscriber_email": record.get("subscriber_email"),
            "row": record
        }

    def get_child_bookmark(self, child_stream, child_context):
        state_date = None
        if child_stream.tap_state.get("bookmarks"):
            if child_stream.tap_state["bookmarks"].get(child_stream.name):
                child_state = child_stream.tap_state["bookmarks"][child_stream.name]
                if child_state.get("partitions"):
                    for partition in child_state["partitions"]:
                        if partition.get("context"):
                            key = list(child_context.keys())[0]
                            if partition["context"].get(key) == child_context[key]:
                                if partition.get("replication_key_value"):
                                    return parse(partition["replication_key_value"])
            return None
        if state_date:
            return parse(state_date)
        return state_date

    def _sync_children(self, child_context: dict) -> None: # noqa: C901
        for child_stream in self.child_streams:
            if child_stream.selected or child_stream.has_selected_descendents:
                last_job = self.last_job
                if child_stream.get_replication_key_signpost(child_context):
                    current_job = child_stream.get_replication_key_signpost(child_context)
                else:
                    current_job = datetime.utcnow()
                child_state = self.get_child_bookmark(child_stream, {"contact_id": child_context.get("contact_id")})
                full_event_sync = self.config.get("full_event_sync")
                partial_event_sync_lookup = self.config.get("partial_event_sync_lookup")

                # Test conditions to sync or not the events
                if not last_job or not full_event_sync:
                    child_stream.sync_custom(context=child_context)
                    self.tap_state["bookmarks"]["last_job"] = dict(value=current_job.isoformat())
                elif (last_job and full_event_sync and ((current_job-last_job).total_hours() >= full_event_sync)) and current_job.weekday()>=5:
                    self.tap_state["bookmarks"]["last_job"] = dict(value=current_job.isoformat())
                    child_stream.sync_custom(context=child_context)
                elif child_state and partial_event_sync_lookup:
                    if child_context.get("contact_date"):
                        updated_date = parse(child_context.get("contact_date"))
                        child_state = max(updated_date, child_state)
                    if (current_job-child_state).total_hours() < partial_event_sync_lookup:
                        child_stream.sync_custom(context=child_context)
                elif not child_state:
                    if child_context.get("contact_date"):
                        context_date = parse(child_context.get("contact_date"))
                        if (current_job-context_date).total_hours() < partial_event_sync_lookup:
                            child_stream.sync_custom(context=child_context)

                # set replication date to the contact create date
                if child_stream.tap_state.get("bookmarks"):
                    if child_stream.tap_state["bookmarks"].get(child_stream.name):
                        child_state = child_stream.tap_state["bookmarks"][child_stream.name]
                        if child_state.get("partitions"):
                            child_part = next((p for p in child_state["partitions"] if p["context"].get("contact_id")==child_context.get("contact_id")), None)
                            if child_part and ("replication_key" not in child_part):
                                child_part["replication_key"] = child_stream.replication_key
                                child_part["replication_key_value"] = child_context["contact_date"]

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}
        params["count"] = self.page_size
        if next_page_token:
            params.update(next_page_token)
        params.update(self.additional_params)
        contacts_v3_name = self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")
        if self._tap.streams[contacts_v3_name].selected:
            self.selected_properties = self._tap.streams[contacts_v3_name].selected_properties
        params["property"] = self.selected_properties
        return params

class ContactSubscriptionStatusStream(hubspotV3Stream):
    name = 'contact_subscription_status'
    path = 'communication-preferences/v3/status/email/{subscriber_email}'
    records_jsonpath = "$.[*]"
    parent_stream_type = ContactsStream
    ignore_parent_replication_keys = True
    schema_writed = False
    bulk_child = False

    schema = th.PropertiesList(
        th.Property("recipient", th.StringType),
        th.Property("subscriptionStatuses", th.ArrayType(
            th.ObjectType(
                th.Property("id", th.StringType),
                th.Property("name", th.StringType),
                th.Property("description", th.StringType),
                th.Property("status", th.StringType),
                th.Property("sourceOfStatus", th.StringType),
                th.Property("preferenceGroupName", th.StringType),
                th.Property("legalBasis", th.StringType),
                th.Property("legalBasisExplanation", th.StringType),
            )
        ))
    ).to_dict()

    @property
    def parent(self):
        if self.config.get("use_incremental_contact_subscriptions", False):
            contacts_v3_name = self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")
            return contacts_v3_name
        return "contacts"

    def get_url(self, context: Optional[dict]) -> str:
        if context and context.get("subscriber_email"):
            encoded_email = quote(context["subscriber_email"], safe='')
            path = self.path.format(subscriber_email=encoded_email)
            return self.url_base + path

        return self.url_base + self.path

    def _sync_records(  # noqa C901  # too complex
        self, context: Optional[dict] = None
    ) -> None:
        record_count = 0
        current_context: Optional[dict]
        context_list: Optional[List[dict]]
        # get context_list from possible context formats
        if context is not None and "ids" in context:
            context_list = context["ids"]
        else:
            context_list = [context] if context is not None else self.partitions
        selected = self.selected

        for current_context in context_list or [{}]:
            # skip if subscriber_email is not present
            if current_context.get("subscriber_email") is None:
                continue
            partition_record_count = 0
            current_context = current_context or None
            state = self.get_context_state(current_context)
            state_partition_context = self._get_state_partition_context(current_context)
            self._write_starting_replication_value(current_context)
            child_context: Optional[dict] = (
                None if current_context is None else copy.copy(current_context)
            )
            for record_result in self.get_records(current_context):
                if isinstance(record_result, tuple):
                    # Tuple items should be the record and the child context
                    record, child_context = record_result
                else:
                    record = record_result
                child_context = copy.copy(
                    self.get_child_context(record=record, context=child_context)
                )
                for key, val in (state_partition_context or {}).items():
                    # Add state context to records if not already present
                    if key not in record:
                        record[key] = val

                # Sync children, except when primary mapper filters out the record
                if self.stream_maps[0].get_filter_result(record):
                    self._sync_children(child_context)
                self._check_max_record_limit(record_count)
                if selected:
                    self._write_record_message(record)
                    try:
                        self._increment_stream_state(record, context=current_context)
                    except InvalidStreamSortException as ex:
                        log_sort_error(
                            log_fn=self.logger.error,
                            ex=ex,
                            record_count=record_count + 1,
                            partition_record_count=partition_record_count + 1,
                            current_context=current_context,
                            state_partition_context=state_partition_context,
                            stream_name=self.name,
                        )
                        raise ex

                record_count += 1
                partition_record_count += 1
            if current_context == state_partition_context:
                # Finalize per-partition state only if 1:1 with context
                self.finalize_state_progress_markers(state)
        if not context:
            # Finalize total stream only if we have the full full context.
            # Otherwise will be finalized by tap at end of sync.
            self.finalize_state_progress_markers(self.stream_state)
        self._write_record_count_log(record_count=record_count, context=context)

    schema_writed = False

    def sync_custom(self, context: Optional[dict] = None) -> None:
        msg = f"Beginning {self.replication_method.lower()} sync of '{self.name}'"
        if context:
            msg += f" with context: {context}"
        self.logger.info(f"{msg}...")
        # Use a replication signpost, if available
        signpost = self.get_replication_key_signpost(context)
        if signpost:
            self._write_replication_key_signpost(context, signpost)
        # Send a SCHEMA message to the downstream target:
        if not self.schema_writed:
            self._write_schema_message()
            self.schema_writed = True
        # Sync the records themselves:
        self._sync_records(context)


class ContactEventsStream(hubspotV3Stream):
    """ContactEvents Stream"""

    name = "contact_events"
    path = "events/v3/events/"

    records_jsonpath = "$.results[*]"
    parent_stream_type = None
    primary_keys = ["id"]
    replication_key = "occurredAt"
    _selected_event_types: Optional[List[str]] = None
    _list_membership_contexts: Optional[List[dict]] = None

    schema = th.PropertiesList(
        th.Property("objectType", th.StringType),
        th.Property("objectId", th.StringType),
        th.Property("eventType", th.StringType),
        th.Property("occurredAt", th.DateTimeType),
        th.Property("id", th.StringType),
        th.Property("contact_id", th.IntegerType),
        th.Property("properties", th.CustomType({"type": ["object", "string"]})),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        row = super().post_process(row, context)
        contact_id = int(context.get("contact_id")) if context and context.get("contact_id") is not None else None
        if (
            contact_id is None
            and isinstance(row.get("objectType"), str)
            and row.get("objectType").lower() == "contact"
        ):
            contact_id = int(row.get("objectId"))
        row["contact_id"] = contact_id
        return row

    @property
    def partitions(self) -> List[dict]:
        if self._list_membership_contexts is not None:
            return self._list_membership_contexts

        selected_event_types = self._selected_event_types or []
        config_field_name = self._list_id_config_mapping.get(self.name)
        list_ids = self.config.get(config_field_name) if config_field_name else None

        if list_ids:
            contact_ids = self.fetch_list_memberships(list_ids)
            contexts = [{"contact_id": str(contact_id)} for contact_id in contact_ids]
            if selected_event_types:
                contexts = [
                    {**context, "event_type": event_type}
                    for context in contexts
                    for event_type in selected_event_types
                ]
            self._list_membership_contexts = contexts
            return self._list_membership_contexts

        if selected_event_types:
            self._list_membership_contexts = [
                {"event_type": event_type} for event_type in selected_event_types
            ]
            return self._list_membership_contexts

        self.logger.info(
            "No configured list ids found in '%s' for '%s'; using broad scope.",
            self.name,
            config_field_name or "contacts_list_ids",
        )
        available_event_types = self._fetch_event_type_options()
        if not available_event_types:
            raise ValueError(
                "Cannot sync 'contact_events' in broad scope without event types. "
                "Configure 'contacts_list_ids' or select explicit event_type filters."
            )
        self._list_membership_contexts = [
            {"event_type": event_type} for event_type in available_event_types
        ]
        return self._list_membership_contexts

    def setup_selected_filters(self) -> None:
        """Parse selected filters and cache selected event types for this stream."""
        if not self._selected_filters:
            return
        
        clause = self._selected_filters.get("clause_1", {})
        operator = clause.get("operator")

        if operator == "EQ":
            self._selected_event_types = [clause.get("value")]
        else: # operator == "IN":
            self._selected_event_types = clause.get("value", [])
        
        self.logger.info(
            "Contact events selected filters for stream '%s': %s",
            self.name,
            self._selected_event_types,
        )

    def _fetch_event_type_options(self) -> List[str]:
        """Fetch available event types from HubSpot for available-filters output."""
        prepared_request = self.build_prepared_request(
            "GET", f"{self.url_base}events/v3/events/event-types"
        )
        decorated_request = self.request_decorator(self._request)
        response = decorated_request(prepared_request, None)
        event_types = response.json().get("eventTypes", [])
        return sorted(event_types)
        

    def get_available_filters_metadata(self) -> Dict[str, Any]:
        event_type_options = self._fetch_event_type_options()
        return {
            "supported_operators": [],
            "supports_nesting_clauses": False,
            "filters": {
                "event_type": {
                    "label": "Event type",
                    "supported_operators": ["IN", "EQ"],
                    "target_field": "eventType",
                    "options": event_type_options,
                }
            },
        }

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        if context and context.get("contact_id"):
            params["objectType"] = "contact"
            params["objectId"] = context["contact_id"]
        if context and context.get("event_type"):
            params["eventType"] = context["event_type"]

        start_date = self.get_starting_timestamp(context)
        if start_date:
            params["occurredAfter"] = start_date.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        return params

    def parse_response(self, response: requests.Response):
        for record in super().parse_response(response):
            object_type = record.get("objectType")
            if isinstance(object_type, str) and object_type.lower() == "contact":
                yield record


class EmailEventsStream(hubspotV1Stream):
    """EmailEvents Stream"""

    name = "email_events"
    path = "email/public/v1/events"
    records_jsonpath = "$.events[*]"
    primary_keys = ["id", "created"]
    replication_key = "created"
    page_size = 250

    @property
    def additional_params(self):
        current_params = super().additional_params
        last_timestamp = self.get_starting_timestamp({})
        if last_timestamp:
            last_timestamp_unix_ms = int(last_timestamp.timestamp() * 1000)+1
            current_params["startTimestamp"] = last_timestamp_unix_ms # 1 week ago today

        return current_params

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("emailCampaignId", th.IntegerType),
        th.Property("hmid", th.StringType),
        th.Property("recipient", th.StringType),
        th.Property("type", th.StringType),
        th.Property("userAgent", th.StringType),
        th.Property("location", th.CustomType({"type": ["object", "string"]})),
        th.Property("browser", th.CustomType({"type": ["object", "string"]})),
        th.Property("portalId", th.IntegerType),
        th.Property("created", th.DateTimeType),
        th.Property("appName", th.StringType),
        th.Property("deviceType", th.StringType),
        th.Property("duration", th.IntegerType),
        th.Property("sentBy", th.CustomType({"type": ["object", "string"]})),
        th.Property("smtpId", th.StringType),
        th.Property("filteredEvent", th.BooleanType),
        th.Property("appId", th.IntegerType),
        th.Property("response", th.StringType),
        th.Property("attempt", th.IntegerType),
        th.Property("subject", th.StringType),
        th.Property("cc", th.CustomType({"type": ["array", "string"]})),
        th.Property("bcc", th.CustomType({"type": ["array", "string"]})),
        th.Property("replyTo", th.CustomType({"type": ["array", "string"]})),
        th.Property("from", th.StringType),
        th.Property("sourceId", th.StringType),
        th.Property("subscriptions", th.CustomType({"type": ["array", "string"]})),
        th.Property("portalSubscriptionStatus", th.StringType),
        th.Property("source", th.StringType),
        th.Property("dropReason", th.StringType),
        th.Property("url", th.StringType),
        th.Property("referer", th.StringType),
        th.Property("status", th.StringType),
        th.Property("category", th.StringType),
    ).to_dict()


class FormsStream(hubspotV3Stream):
    """
        Forms Stream
        The V3 is in beta and for now only support form types
        Hubspot, captured, flow, blog_comment
    """

    name = "forms"
    path = "marketing/v3/forms/"
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("name", th.StringType),
        th.Property("fieldGroups", th.CustomType({"type": ["array", "string"]})),
        th.Property("configuration", th.CustomType({"type": "object"})),
        th.Property("displayOptions", th.CustomType({"type": "object"})),
        th.Property("legalConsentOptions", th.CustomType({"type": "object"})),
        th.Property("formType", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("userId", th.IntegerType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "form_id": record["id"],
        }

    def get_available_filters_reference_data(
        self, fields_to_include: Set[str]
    ) -> List[Dict[str, Any]]:
        """Include form name alongside id for filter option labels."""
        fields = ["id", "name"]
        reference_data = super().get_available_filters_reference_data(fields)
        for record in reference_data:
            record["name (id)"] = f"{record['name']} ({record['id']})"
        return reference_data


class FormSubmissionsStream(hubspotV1PagingStream):
    """FormSubmissions Stream"""

    name = "form_submissions"
    records_jsonpath = "$.results[*]"
    parent_stream_type = FormsStream
    primary_keys = ["conversionId"]
    replication_key = "submittedAt"
    path = "/form-integrations/v1/submissions/forms/{form_id}"
    properties_url = "properties/v2/form_submissions/properties"
    page_size = 50
    persist_state_partitions = True
    _selected_form_ids: Optional[frozenset] = None

    schema = th.PropertiesList(
        th.Property("form_id", th.StringType),
        th.Property("conversionId", th.StringType),
        th.Property("pageUrl", th.StringType),
        th.Property("values", th.CustomType({"type": ["array", "string"]})),
        th.Property("submittedAt", th.DateTimeType),
    ).to_dict()

    def setup_selected_filters(self) -> None:
        """Parse selected filters and cache allowed form ids for this stream."""
        if not self._selected_filters:
            return

        self._selected_form_ids = ids_from_filter_clause(
            self._selected_filters.get("clause_1", {})
        )

        self.logger.info(
            "Form submissions selected filters for stream '%s': %s",
            self.name,
            sorted(self._selected_form_ids),
        )

    def get_available_filters_metadata(self) -> Dict[str, Any]:
        return {
            "supported_operators": [],
            "supports_nesting_clauses": False,
            "filters": {
                "form_id": {
                    "label": "Form",
                    "supported_operators": ["IN", "EQ"],
                    "target_field": "form_id",
                    "options": "reference_data.forms.name (id)",
                }
            },
        }

    def sync(self, context: Optional[dict] = None) -> None:
        """Skip child partitions that are not in the selected form_id filter."""
        if (
            self._selected_form_ids is not None
            and context
            and context.get("form_id") not in self._selected_form_ids
        ):
            return
        super().sync(context)

    def request_records(self, context: Optional[dict]) -> Iterable[dict]:
        """Keep submissions after the bookmark and through the inclusive end date."""
        bookmark = self.get_starting_timestamp(context)
        end_date = _parse_end_date(self.config)
        if bookmark and end_date and bookmark >= end_date:
            self.logger.info(
                "Skipping submissions for form %s because the starting timestamp %s "
                "is at or after end_date %s.",
                (context or {}).get("form_id"), bookmark, end_date,
            )
            return
        next_page_token: Any = None
        finished = False
        decorated_request = self.request_decorator(self._request)

        while not finished:
            prepared_request = self.prepare_request(
                context, next_page_token=next_page_token
            )
            resp = decorated_request(prepared_request, context)

            parsed_response = list(self.parse_response(resp))
            parsed_response = self.get_associations_data(parsed_response)

            for row in parsed_response:
                submitted_at = row.get(self.replication_key)
                if end_date and submitted_at is None:
                    continue
                if submitted_at is not None and (bookmark or end_date):
                    submitted_dt = _normalize_timestamp(submitted_at)
                    # Newest first: skip newer rows, but only stop at the bookmark.
                    if end_date and submitted_dt > end_date:
                        continue
                    if bookmark and submitted_dt <= bookmark:
                        return
                yield row

            previous_token = copy.deepcopy(next_page_token)
            next_page_token = self.get_next_page_token(
                response=resp, previous_token=previous_token
            )
            if next_page_token and next_page_token == previous_token:
                raise RuntimeError(
                    f"Loop detected in pagination. "
                    f"Pagination token {next_page_token} is identical to prior token."
                )
            finished = not next_page_token

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        row = super().post_process(row, context)
        row["form_id"] = context.get("form_id")
        return row


class OwnersStream(hubspotV3Stream):
    """Owners Stream"""

    name = "owners"
    path = "crm/v3/owners/"
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("email", th.StringType),
        th.Property("firstName", th.StringType),
        th.Property("lastName", th.StringType),
        th.Property("teams", th.CustomType({"type": ["array", "string"]})),
        th.Property("archived", th.BooleanType),
        th.Property("userId", th.IntegerType),
        th.Property("userIdIncludingInactive", th.IntegerType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("_hg_archived", th.BooleanType),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        row = super().post_process(row, context)
        row["_hg_archived"] = False
        return row

class ListsStream(hubspotV1Stream):
    """Lists Stream"""

    name = "lists"
    path = "contacts/v1/lists"
    records_jsonpath = "$.lists[*]"
    primary_keys = ["listId", "updatedAt"]
    replication_key = "updatedAt"
    page_size = 250

    schema = th.PropertiesList(
        th.Property("listId", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("authorId", th.IntegerType),
        th.Property("portalId", th.IntegerType),
        th.Property("internalListId", th.IntegerType),
        th.Property("dynamic", th.BooleanType),
        th.Property("listType", th.StringType),
        th.Property("metaData", th.CustomType({"type": ["object", "string"]})),
        th.Property("filters", th.CustomType({"type": ["array", "string"]})),
        th.Property("teamIds", th.CustomType({"type": ["array", "string"]})),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("deleteable", th.BooleanType),
        th.Property("archived", th.BooleanType),
    ).to_dict()

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        super().post_process(row, context)
        row["listId"] = int(row["listId"])
        return row


class DealsPipelinesStream(hubspotV3Stream):
    """Deal Pipelines Stream"""

    name = "deals_pipelines"
    path = "crm/pipelines/2026-09/deals"
    records_jsonpath = "$.results[*]"
    primary_keys = ["pipelineId"]
    replication_key = None
    page_size = 250

    schema = th.PropertiesList(
        th.Property("pipelineId", th.StringType),
        th.Property("id", th.StringType),
        th.Property("objectType", th.StringType),
        th.Property("label", th.StringType),
        th.Property("displayOrder", th.IntegerType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("active", th.BooleanType),
        th.Property("archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("stages", th.ArrayType(th.ObjectType(
            th.Property("stageId", th.StringType),
            th.Property("id", th.StringType),
            th.Property("label", th.StringType),
            th.Property("displayOrder", th.IntegerType),
            th.Property("metadata", th.CustomType({"type": "object"})),
            th.Property("createdAt", th.IntegerType),
            th.Property("updatedAt", th.IntegerType),
            th.Property("active", th.BooleanType),
            th.Property("archived", th.BooleanType),
            th.Property("archivedAt", th.DateTimeType),
            th.Property("writePermissions", th.StringType),
        ))),
    ).to_dict()

    @staticmethod
    def _to_epoch_ms(value):
        """Convert an ISO timestamp to epoch ms, the format the retired V1 API returned."""
        if not value:
            return None
        return round(parse(value).timestamp() * 1000)

    def add_v1_fields(self, row):
        """Fill in the V1 field names next to the new ones so existing syncs keep working."""
        row["pipelineId"] = row["id"]
        row["objectType"] = "DEAL"
        row["active"] = not row.get("archived", False)
        # V1 sent epoch ms; 0 (never set) becomes null in post_process like before
        row["createdAt"] = self._to_epoch_ms(row.get("createdAt"))
        row["updatedAt"] = self._to_epoch_ms(row.get("updatedAt"))
        for stage in row.get("stages") or []:
            stage["stageId"] = stage["id"]
            stage["active"] = not stage.get("archived", False)
            # customers already store stage dates as epoch ms
            stage["createdAt"] = self._to_epoch_ms(stage.get("createdAt"))
            stage["updatedAt"] = self._to_epoch_ms(stage.get("updatedAt"))
        return row

    def _fetch_pipeline_audit(self, url, headers):
        """Fetch pipeline audit history with centralized retry logic."""
        response = requests.get(url, headers=headers, timeout=self.timeout)
        self._check_daily_usage_quota(response)
        self.validate_response(response)
        return response

    def get_deleted_stages(self, row):
        if "stages" not in row:
            row["stages"] = []

        # get stages ids to not send dups
        row_stages = [stage["stageId"] for stage in row.get("stages")]
        # get audit history of each pipeline
        url = f"{self.url_base}crm/pipelines/2026-09/deals/{row['pipelineId']}/audit"
        headers = self.authenticator.auth_headers or {}
        stages_history = self.request_decorator(self._fetch_pipeline_audit)(url, headers)
        # join all stages from history
        stages_ = []
        for obj in stages_history.json().get("results", []):
            obj_stages = json.loads(obj.get("rawObject", "{}")).get("stages") or []
            stages_.extend(obj_stages)

        # drop stages with stageId null
        stages_ = [stage for stage in stages_ if stage.get("stageId")]

        # Sort data by stageId and by updatedAt (None values at the end)
        stages_.sort(
            key=lambda x: (
                x["stageId"],
                x["updatedAt"] if x["updatedAt"] is not None else float("-inf")  # Handle None in updatedAt
            ),
            reverse=True,
        )

        # Group by stageId and pick the first entry per group
        for stage_id, group in groupby(stages_, key=lambda x: x["stageId"]):
            # only add stages that are not in the response
            if stage_id in row_stages:
                continue
            # get stage with highest updatedAt value, if no updatedAt values it means the
            # stage was never updated after creation so we chose the one with updatedAt value null
            group = list(group)
            best = next((item for item in group if item["updatedAt"] is not None), None)
            if best is None:
                best = group[0]
            # change active value to false (to know it's a deleted stage) and add it to the row
            created_at = next(iter([stage.get("createdAt") for stage in group if stage.get("createdAt")]), None)
            row["stages"].append(
                {
                    "label": best.get("label"),
                    "displayOrder": best.get("displayOrder"),
                    "metadata": best.get("metadata"),
                    "stageId": best.get("stageId"),
                    "id": best.get("stageId"),
                    "createdAt": created_at,
                    "updatedAt": best.get("updatedAt"),
                    "active": False,
                    "archived": True,
                }
            )

        return row

    def post_process(self, row, context) -> dict:
        row = self.add_v1_fields(row)
        row = super().post_process(row, context)
        row = self.get_deleted_stages(row)
        return row


class ContactListsStream(hubspotStreamSchema):
    """Lists Stream"""

    name = "contact_list"
    parent_stream_type = None
    records_jsonpath = "$.lists[*]"
    primary_keys = ["id", "name"]
    replication_key = None
    path = "/contacts/v1/lists"

    def _request_records(self, params: dict) -> Iterable[dict]:
        """Request and return a page of records from the API."""
        try:
            records = list(super().request_records(params))
        except (FatalAPIError, InvalidCredentialsError):
            logging.info("Couldn't get schema for path: /contacts/v1/lists")
            return []

        return records

    @cached_property
    def schema(self) -> dict:
        """Dynamically detect the json schema for the stream.
        This is evaluated prior to any records being retrieved.
        """
        # Init request session
        self._requests_session = requests.Session()
        # Get the data from Hubspot
        try:
            records = self._request_records(dict())
        except (FatalAPIError, InvalidCredentialsError):
            self.logger.warning("Failed to run discover on dynamic stream ContactListsStream properties.")
            records = []

        properties = []
        property_names = set()
        name = "id"
        property_names.add(name)
        properties.append(th.Property(name, th.StringType))
        name = "name"
        property_names.add(name)
        properties.append(th.Property(name, th.StringType))
        # Loop through all records – some objects have different keys
        for record in records:
            # Add the new property to our list
            name = f"{record['listId']}"
            property_names.add(name)
            properties.append(th.Property(name, th.StringType))

        # Return the list as a JSON Schema dictionary object
        property_list = th.PropertiesList(*properties).to_dict()

        return property_list

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        selected_properties = self.selected_properties
        ignore = ["id", "name"]
        # Init request session
        self._requests_session = requests.Session()
        # Get the data from Hubspot
        records = list(self.request_records(dict()))
        for property in selected_properties:
            if property not in ignore:
                list_name = next(
                    r["name"] for r in records if str(r["listId"]) == property
                )
                yield {"id": property.strip(), "name": list_name}

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "list_id": record["id"],
        }


class ContactListData(hubspotV1Stream):
    """Lists Stream"""

    name = "contact_list_data"
    records_jsonpath = "$.contacts[*]"
    parent_stream_type = ContactListsStream
    primary_keys = ["vid", "listId"]
    replication_key = None
    path = "/contacts/v1/lists/{list_id}/contacts/all"
    properties_url = "properties/v1/contacts/properties"

    base_properties = [
        th.Property("vid", th.IntegerType),
        th.Property("addedAt", th.DateTimeType),
        th.Property("portal-id", th.IntegerType),
        th.Property("listId", th.IntegerType),
    ]

    def post_process(self, row: dict, context: Optional[dict]) -> dict:
        """As needed, append or transform raw data to match expected structure."""
        super().post_process(row, context)
        row["listId"] = int(context.get("list_id"))
        return row


class ObjectSearchV3(hubspotV3SearchStream):
    """Base Object Stream"""

    primary_keys = ["id"]
    replication_key = "updatedAt"

    @property
    def base_properties(self):
        standard_fields = [
            th.Property("id", th.StringType),
            th.Property("createdAt", th.DateTimeType),
            th.Property("updatedAt", th.DateTimeType),
            th.Property("archived", th.BooleanType),
            th.Property("_hg_archived", th.BooleanType),
            th.Property("archivedAt", th.DateTimeType),
        ]
        if self.use_list_filtering:
            standard_fields.append(th.Property("_hg_list_memberships", th.CustomType({"type": ["array", "string"]})))
        return standard_fields



class ContactsV3Stream(ObjectSearchV3):
    """Contacts Stream"""

    name = "contacts_v3"
    path = "crm/v3/objects/contacts/search"
    properties_url = "properties/v1/contacts/properties"
    bulk_child_size = 50 # max allowed in the API

    @property
    def use_contacts_stream(self):
        if not self.stream_state.get("replication_key_value"):
            return True

    @property
    def replication_key(self):
        if self.config.get("filter_contacts_created_at"):
            return "createdAt"
        return "updatedAt"

    @property
    def replication_key_filter(self):
        if self.config.get("filter_contacts_created_at"):
            return "createdate"
        return "lastmodifieddate"

    def apply_catalog(self, catalog) -> None:
        self._tap_input_catalog = catalog
        catalog_entry = catalog.get_stream(self.name)
        if catalog_entry:
            self.primary_keys = catalog_entry.key_properties
            if catalog_entry.replication_method:
                self.forced_replication_method = catalog_entry.replication_method

    def get_child_context(self, record: dict, context) -> dict:
        return {
            "id": record["id"],
            "subscriber_email": record.get("email"),
        }



class ContactsHistoryPropertiesStream(hubspotHistoryV3Stream):
    """Contacts History Properties Stream"""

    name = "contacts_history_properties"
    path = "crm/v3/objects/contacts/batch/read"
    properties_url = "properties/v1/contacts/properties"
    parent_stream_type = ContactsV3Stream
    primary_keys = ["id"]

    @property
    def parent(self):
        return self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("propertiesWithHistory", th.CustomType({"type": ["object", "string"]})),
    ]


class ArchivedStream(hubspotV3Stream):

    visible_in_catalog = False

    @cached_property
    def archive_end_date(self):
        return _parse_end_date(self.config)

    def post_process(self, row, context):
        canonical_id = row.pop("id", None)
        row = super().post_process(row, context)
        if canonical_id and not row.get("id"):
            # The non-canonical id is technically nullable
            # So we fallback to canonical id
            row["id"] = str(canonical_id)
        # add archived value to _hg_archived
        row["_hg_archived"] = True
        bookmark = self.get_starting_timestamp(context)
        if not bookmark and not self.archive_end_date:
            return row

        archived_at = _normalize_timestamp(row.get("archivedAt"))
        if archived_at is None:
            return None
        if self.archive_end_date and archived_at > self.archive_end_date:
            return None
        if bookmark and archived_at <= bookmark:
            return None
        return row
    
    def parse_response(self, response) -> Iterable[dict]:
        # if the stream has a list id config mapping, fetch the list memberships
        if self._list_id_config_mapping.get(self.name) and not self._tap.config.get("use_legacy_streams"):
            list_ids = self._tap.config.get(self._list_id_config_mapping[self.name])
            if list_ids:
                list_memberships = self.fetch_list_memberships(list_ids)
                for record in extract_jsonpath(self.records_jsonpath, input=response.json()):
                    pk = self.merge_pk if hasattr(self, "merge_pk") else "id"
                    if record[pk] in list_memberships or str(record[pk]) in list_memberships:
                        yield record
            else:
                yield from extract_jsonpath(self.records_jsonpath, input=response.json())
        else:
            yield from extract_jsonpath(self.records_jsonpath, input=response.json())


class CompaniesStream(ObjectSearchV3):
    """Companies Stream"""

    name = "companies"
    object_type = "companies"
    path = "crm/v3/objects/companies/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v1/companies/properties"


class ArchivedCompaniesStream(ArchivedStream):
    """Archived Companies Stream"""

    name = "companies_archived"
    replication_key = "archivedAt"
    path = "crm/v3/objects/companies?archived=true"
    properties_url = "properties/v1/companies/properties"
    primary_keys = ["id"]

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("_hg_archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType)
    ]

    @property
    def selected(self) -> bool:
        """Check if stream is selected.
        Returns:
            True if the stream is selected.
        """
        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("companies_archived"):
            return False

        try:
            # Make this stream auto-select if companies is selected
            self._tap.catalog["companies_archived"] = self._tap.catalog["companies"]
            # populate metadata to fetch all fields selected in companies
            self._metadata = self._tap.catalog["companies"].metadata
            return self.mask.get((), False) or self._tap.catalog["companies"].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.
        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the companies stream
            record_message.stream = "companies"
            singer.write_message(record_message)

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if len(urlencode(params)) > 3000:
            params["properties"] = "id,createdAt,updatedAt,archived,archivedAt"
        return params

class ArchivedContactsStream(ArchivedStream):
    """Archived Contacts Stream"""

    name = "contacts_v3_archived"
    replication_key = "archivedAt"
    path = "crm/v3/objects/contacts?archived=true"
    properties_url = "properties/v1/contacts/properties"
    primary_keys = ["id"]

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("_hg_archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("email", th.StringType),
    ]

    @property
    def selected(self) -> bool:
        """Check if stream is selected.
        Returns:
            True if the stream is selected.
        """
        # Archived contacts can't be fetched incrementally, so allow skipping the full fetch
        if self.config.get("ignore_archived_contacts"):
            return False

        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("contacts_v3_archived"):
            return False

        try:
            # Make this stream auto-select if companies is selected
            contacts_v3_name = self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")
            self._tap.catalog["contacts_v3_archived"] = self._tap.catalog[contacts_v3_name]
            # populate metadata to fetch all fields selected in contacts_v3
            self._metadata = self._tap.catalog[contacts_v3_name].metadata
            return self.mask.get((), False) or self._tap.catalog[contacts_v3_name].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.
        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the companies stream
            contacts_v3_name = self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")
            record_message.stream = contacts_v3_name
            singer.write_message(record_message)

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if len(urlencode(params)) > 3000:
            params["properties"] = "id,createdAt,updatedAt,archived,archivedAt,email"
        return params

class ArchivedProductsStream(ArchivedStream):
    """Archived Products Stream"""

    name = "products_archived"
    path = "crm/v3/objects/products?archived=true"
    replication_key = "archivedAt"
    properties_url = "properties/v2/products/properties"
    primary_keys = ["id"]

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("_hg_archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType)
    ]

    @property
    def selected(self) -> bool:
        """Check if stream is selected.
        Returns:
            True if the stream is selected.
        """
        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("products_archived"):
            return False

        try:
            # Make this stream auto-select if products is selected
            self._tap.catalog["products_archived"] = self._tap.catalog["products"]
            # populate metadata to fetch all fields selected in contacts_v3
            self._metadata = self._tap.catalog["products"].metadata
            return self.mask.get((), False) or self._tap.catalog["products"].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.
        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the products stream
            record_message.stream = "products"
            singer.write_message(record_message)

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if len(urlencode(params)) > 3000:
            params["properties"] = "id,createdAt,updatedAt,archived,archivedAt"
        return params

class TicketsStream(ObjectSearchV3):
    """Companies Stream"""

    name = "tickets"
    path = "crm/v3/objects/tickets/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/tickets/properties"

class DealsStream(ObjectSearchV3):
    """Deals Stream"""

    name = "deals"
    path = "crm/v3/objects/deals/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v1/deals/properties"
    bulk_child_size = 50 # max allowed in the API

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}

class ProjectsStream(ObjectSearchV3):
    name = "projects"
    path = "crm/v3/objects/projects/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/projects/properties"

class DealsHistoryPropertiesStream(hubspotHistoryV3Stream):
    """Deals Stream"""

    name = "deals_history_properties"
    path = "crm/v3/objects/deals/batch/read"
    properties_url = "properties/v1/deals/properties"
    parent_stream_type = DealsStream

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("propertiesWithHistory", th.CustomType({"type": ["object", "string"]})),
    ]


class DealsAssociationParent(hubspotV1Stream):
    name = "deals_association_parent"
    path = "deals/v1/deal/paged"
    replication_key = None
    primary_keys = ["id"]
    records_jsonpath = "$.deals[*]"

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()

    def post_process(self, row, context):
        row = super().post_process(row, context)
        row["id"] = str(row["dealId"])
        return row

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}

    def _sync_records(  # noqa C901  # too complex
        self, context: Optional[dict] = None
    ) -> None:
        """Sync records, emitting RECORD and STATE messages. """
        record_count = 0
        current_context: Optional[dict]
        context_list: Optional[List[dict]]
        context_list = [context] if context is not None else self.partitions
        selected = self.selected

        for current_context in context_list or [{}]:
            partition_record_count = 0
            current_context = current_context or None
            state = self.get_context_state(current_context)
            state_partition_context = self._get_state_partition_context(current_context)
            self._write_starting_replication_value(current_context)
            child_context: Optional[dict] = (
                None if current_context is None else copy.copy(current_context)
            )
            child_context_bulk = {"ids": []}
            for record_result in self.get_records(current_context):
                if isinstance(record_result, tuple):
                    # Tuple items should be the record and the child context
                    record, child_context = record_result
                else:
                    record = record_result
                child_context = copy.copy(
                    self.get_child_context(record=record, context=child_context)
                )
                for key, val in (state_partition_context or {}).items():
                    # Add state context to records if not already present
                    if key not in record:
                        record[key] = val

                # Sync children, except when primary mapper filters out the record
                if self.stream_maps[0].get_filter_result(record):
                    child_context_bulk["ids"].append(child_context)
                if len(child_context_bulk["ids"])>=self.bulk_child_size:
                    self._sync_children(child_context_bulk)
                    child_context_bulk = {"ids": []}
                self._check_max_record_limit(record_count)
                if selected:
                    if (record_count - 1) % self.STATE_MSG_FREQUENCY == 0:
                        self._write_state_message()
                    self._write_record_message(record)
                    try:
                        self._increment_stream_state(record, context=current_context)
                    except InvalidStreamSortException as ex:
                        log_sort_error(
                            log_fn=self.logger.error,
                            ex=ex,
                            record_count=record_count + 1,
                            partition_record_count=partition_record_count + 1,
                            current_context=current_context,
                            state_partition_context=state_partition_context,
                            stream_name=self.name,
                        )
                        raise ex

                record_count += 1
                partition_record_count += 1
            if len(child_context_bulk):
                self._sync_children(child_context_bulk)
            if current_context == state_partition_context:
                # Finalize per-partition state only if 1:1 with context
                finalize_state_progress_markers(state)
        if not context:
            # Finalize total stream only if we have the full full context.
            # Otherwise will be finalized by tap at end of sync.
            finalize_state_progress_markers(self.stream_state)
        self._write_record_count_log(record_count=record_count, context=context)
        # Reset interim bookmarks before emitting final STATE message:
        self._write_state_message()


class ArchivedDealsStream(ArchivedStream):
    """Archived Deals Stream"""

    name = "deals_archived"
    replication_key = "archivedAt"
    path = "crm/v3/objects/deals?archived=true"
    properties_url = "properties/v1/deals/properties"
    primary_keys = ["id"]

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("_hg_archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("dealname", th.StringType),
        th.Property("hubspot_owner_id", th.StringType),
        th.Property("amount", th.StringType),
        th.Property("hs_mrr", th.StringType),
        th.Property("dealstage", th.StringType),
        th.Property("pipeline", th.StringType),
        th.Property("dealtype", th.StringType),
        th.Property("hs_createdate", th.DateTimeType),
        th.Property("createdate", th.DateTimeType),
        th.Property("hs_lastmodifieddate", th.DateTimeType),
        th.Property("closedate", th.DateTimeType)
    ]

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if len(urlencode(params)) > 3000:
            params["properties"] = "id,createdAt,updatedAt,archivedAt,dealname,hubspot_owner_id,amount,hs_mrr,dealstage,pipeline,dealtype,hs_createdate,createdate,hs_lastmodifieddate,closedate,archived"
        return params

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata

    @property
    def selected(self) -> bool:
        """Check if stream is selected.
        Returns:
            True if the stream is selected.
        """
        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("deals_archived"):
            return False

        try:
            # Make this stream auto-select if deals is selected
            self._tap.catalog["deals_archived"] = self._tap.catalog["deals"]
            # populate metadata to fetch all fields selected in deals
            self._metadata = self._tap.catalog["deals"].metadata
            return self.mask.get((), False) or self._tap.catalog["deals"].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.
        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the deals stream
            record_message.stream = "deals"
            singer.write_message(record_message)


class ProductsStream(ObjectSearchV3):
    """Products Stream"""

    name = "products"
    path = "crm/v3/objects/products/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/products/properties"


class EmailsStream(ObjectSearchV3):
    """Emails Stream"""

    name = "emails"
    path = "crm/v3/objects/emails/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/emails/properties"

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class NotesStream(ObjectSearchV3):
    """Notes Stream"""

    name = "notes"
    path = "crm/v3/objects/notes/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/notes/properties"

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class CallsStream(ObjectSearchV3):
    """Calls Stream"""

    name = "calls"
    path = "crm/v3/objects/calls/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/calls/properties"

    @cached_property
    def selected_properties(self):
        selected_properties = super().selected_properties
        # Ensure hs_call_transcription_id is fetched so the transcripts child
        # stream can be populated. This property is required to build the
        # transcripts API request URL.
        if "hs_call_transcription_id" not in selected_properties:
            selected_properties.append("hs_call_transcription_id")
        return selected_properties

    def get_child_context(self, record: dict, context) -> dict:
        # The /crm/extensions/calling/2026-03/transcripts/{transcriptId} endpoint
        # only serves transcripts produced through the calling-extensions
        # integration (hs_call_source="INTEGRATIONS_PLATFORM"). HubSpot-native VOIP
        # transcripts expose a superficially similar hs_call_transcription_id value
        # but the endpoint returns a 404 for them, so we don't pass them through.
        transcript_id = record.get("hs_call_transcription_id")
        if transcript_id and record.get("hs_call_source") != "INTEGRATIONS_PLATFORM":
            transcript_id = None
        return {
            "id": record["id"],
            "transcript_id": transcript_id,
        }


class TasksStream(ObjectSearchV3):
    """Tasks Stream"""

    name = "tasks"
    path = "crm/v3/objects/tasks/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/tasks/properties"

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class MeetingsStream(ObjectSearchV3):
    """Meetings Stream"""

    name = "meetings"
    path = "crm/v3/objects/meetings/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/meetings/properties"

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class LineItemsStream(ObjectSearchV3):
    """Products Stream"""

    name = "lineitems"
    path = "crm/v3/objects/line_items/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/line_items/properties"


class ArchivedLineItemsStream(ArchivedStream):
    """Line Items Stream"""

    name = "lineitems_archived"
    replication_key = "archivedAt"
    path = "crm/v3/objects/line_items?archived=true"
    properties_url = "properties/v2/line_items/properties"
    primary_keys = ["id"]

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("_hg_archived", th.BooleanType),
        th.Property("archivedAt", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType)
    ]

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata

    @property
    def selected(self) -> bool:
        """Check if stream is selected.

        Returns:
            True if the stream is selected.
        """
        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("lineitems_archived"):
            return False

        try:
            # Make this stream auto-select if lineitems is selected
            self._tap.catalog["lineitems_archived"] = self._tap.catalog["lineitems"]
            # populate metadata to fetch all fields selected in lineitems
            self._metadata = self._tap.catalog["lineitems"].metadata
            return self.mask.get((), False) or self._tap.catalog["lineitems"].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.

        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the lineitems stream
            record_message.stream = "lineitems"
            singer.write_message(record_message)

    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        if len(urlencode(params)) > 3000:
            params["properties"] = "id,createdAt,updatedAt,archived,archivedAt"
        return params


class ListSearchV3Stream(hubspotV3SingleSearchStream):

    name = "lists_v3"
    primary_keys = ["listId"]
    path = "crm/v3/lists/search"
    records_jsonpath = "$.lists[*]"
    LIST_CHANGE_MARKERS_STATE_KEY = "list_change_markers"
    MEMBERSHIP_MARKER_PROPERTIES = [
        "hs_last_record_added_at",
        "hs_last_record_removed_at",
        "hs_list_size",
    ]
    _selected_list_ids: Optional[frozenset] = None

    schema = th.PropertiesList(
        th.Property("listId", th.StringType),
        th.Property("listVersion", th.NumberType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("filtersUpdateAt", th.DateTimeType),
        th.Property("processingStatus", th.StringType),
        th.Property("createdById", th.StringType),
        th.Property("updatedById", th.StringType),
        th.Property("processingType", th.StringType),
        th.Property("objectTypeId", th.StringType),
        th.Property("name", th.StringType),
        th.Property("additionalProperties", th.CustomType({"type": ["object", "string"]})),
    ).to_dict()

    def apply_catalog(self, catalog) -> None:
        self._tap_input_catalog = catalog
        catalog_entry = catalog.get_stream(self.name)
        if catalog_entry:
            self.primary_keys = catalog_entry.key_properties
            if catalog_entry.replication_method:
                self.forced_replication_method = catalog_entry.replication_method

    def setup_selected_filters(self) -> None:
        """Parse selected filters and cache allowed list ids for this stream."""
        if not self._selected_filters:
            return
        self._selected_list_ids = ids_from_filter_clause(
            self._selected_filters.get("clause_1", {})
        )
        self.logger.info(
            "Lists selected filters for stream '%s': %s",
            self.name,
            sorted(self._selected_list_ids),
        )

    def get_scoped_list_ids(self) -> Optional[frozenset]:
        """List ids from selected-filters, else config ``list_ids``, else unrestricted."""
        if self._selected_list_ids is not None:
            return self._selected_list_ids
        return ids_from_config(self.config.get("list_ids"))

    def get_available_filters_metadata(self) -> Dict[str, Any]:
        return {
            "supported_operators": [],
            "supports_nesting_clauses": False,
            "filters": {
                "list_ids": {
                    "label": "List",
                    "supported_operators": ["IN", "EQ"],
                    "target_field": "listId",
                    "options": f"reference_data.{self.name}.name (listId)",
                }
            },
        }

    def get_available_filters_reference_data(
        self, fields_to_include: Set[str]
    ) -> List[Dict[str, Any]]:
        """Include list name alongside listId for filter option labels."""
        fields = ["listId", "name"]
        reference_data = super().get_available_filters_reference_data(fields)
        for record in reference_data:
            record["name (listId)"] = f"{record['name']} ({record['listId']})"
        return reference_data

    @staticmethod
    def _marker_value(value: Any) -> Optional[str]:
        """Serialize marker values so state bookmarks stay JSON-safe and comparable."""
        if value is None:
            return None
        if isinstance(value, datetime):
            return value.isoformat()
        return str(value)

    def _current_list_change_markers(self, child_context: dict) -> dict:
        return {
            "added": self._marker_value(child_context.get("list_last_added_at")),
            "removed": self._marker_value(child_context.get("list_last_removed_at")),
            "updated": self._marker_value(child_context.get("list_updated_at")),
            "size": self._marker_value(child_context.get("list_size")),
        }

    def prepare_request_payload(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Optional[dict]:
        payload = super().prepare_request_payload(context, next_page_token)
        payload["additionalProperties"] = list(self.MEMBERSHIP_MARKER_PROPERTIES)
        scoped_list_ids = self.get_scoped_list_ids()
        if scoped_list_ids is not None:
            payload["listIds"] = sorted(scoped_list_ids)
        return payload

    def get_child_context(self, record, context):
        additional = record.get("additionalProperties") or {}
        if not isinstance(additional, dict):
            additional = {}
        return {
            "list_id": record["listId"],
            "list_last_added_at": additional.get("hs_last_record_added_at"),
            "list_last_removed_at": additional.get("hs_last_record_removed_at"),
            "list_updated_at": record.get("updatedAt"),
            "list_size": additional.get("hs_list_size"),
        }

    def _sync_children(self, child_context: dict) -> None:
        """Sync list memberships only when add/remove/update/size markers changed.

        Markers are stored on lists_v3 state under `list_change_markers`:
            {
              list_id: {
                "added": str|None,
                "removed": str|None,
                "updated": str|None,
                "size": str|None,
              }
            }
            
        Markers are only written after a
        successful membership sync so benign lists keep being retried.
        """
        if not child_context:
            return

        list_id = child_context.get("list_id")
        if list_id is None:
            return

        list_id = str(list_id)
        child_context = {**child_context, "list_id": list_id}

        # lists_v3 has a single child: list_membership(_v3)
        membership_child = self.child_streams[0] if self.child_streams else None
        if membership_child is None or not (
            membership_child.selected or membership_child.has_selected_descendents
        ):
            return

        allowed_membership_list_ids = membership_child.get_scoped_membership_list_ids()
        if (
            allowed_membership_list_ids is not None
            and list_id not in allowed_membership_list_ids
        ):
            self.logger.debug(
                "Skipping list_membership_v3 for list_id=%s; not in membership_list_ids",
                list_id,
            )
            return

        current_markers = self._current_list_change_markers(child_context)
        markers_by_list = self.stream_state.setdefault(self.LIST_CHANGE_MARKERS_STATE_KEY, {})
        previous_markers = markers_by_list.get(list_id)

        if previous_markers is not None and previous_markers == current_markers:
            self.logger.debug(
                "Skipping list_membership_v3 for list_id=%s; change markers unchanged",
                list_id,
            )
            return

        membership_child._benign_error_on_last_sync = False
        super()._sync_children(child_context)
        if getattr(membership_child, "_benign_error_on_last_sync", False):
            self.logger.debug(
                "Not recording list_change_markers for list_id=%s; "
                "membership sync hit a benign error",
                list_id,
            )
        else:
            markers_by_list[list_id] = current_markers


class ListMembershipV3Stream(hubspotV3Stream):
    """
    List members - child stream from ListsStream
    """

    name = "list_membership_v3"
    path = "crm/v3/lists/{list_id}/memberships"
    records_jsonpath = "$[*]"
    parent_stream_type = ListSearchV3Stream
    primary_keys = ["list_id"]
    BENIGN_ERROR_CODES = ["INVALID_OBJECT_TYPE_FOR_LIST", "INVALID_PROCESSING_TYPE"]
    _selected_membership_list_ids: Optional[frozenset] = None

    schema = th.PropertiesList(
        th.Property("results", th.CustomType({"type": ["array", "string"]})),
        th.Property("list_id", th.StringType),
    ).to_dict()

    def setup_selected_filters(self) -> None:
        """Parse selected filters and cache allowed membership list ids."""
        if not self._selected_filters:
            return
        self._selected_membership_list_ids = ids_from_filter_clause(
            self._selected_filters.get("clause_1", {})
        )
        self.logger.info(
            "List membership selected filters for stream '%s': %s",
            self.name,
            sorted(self._selected_membership_list_ids),
        )

    def get_scoped_membership_list_ids(self) -> Optional[frozenset]:
        """List ids from selected-filters, else config ``membership_list_ids``."""
        if self._selected_membership_list_ids is not None:
            return self._selected_membership_list_ids
        return ids_from_config(self.config.get("membership_list_ids"))

    def get_available_filters_metadata(self) -> Dict[str, Any]:
        lists_name = self._tap.legacy_streams_mapping.get(
            self.parent_stream_type.name,  # key: "lists_v3"
            self.parent_stream_type.name,  # default when mapping empty
        )
        # -> "lists_v3" (legacy true) or "lists" (legacy false)
        return {
            "supported_operators": [],
            "supports_nesting_clauses": False,
            "filters": {
                "membership_list_ids": {
                    "label": "List",
                    "supported_operators": ["IN", "EQ"],
                    "target_field": "list_id",
                    "options": f"reference_data.{lists_name}.name (listId)",
                }
            },
        }

    def sync(self, context: Optional[dict] = None) -> None:
        """Skip partitions outside membership_list_ids when that scope is set."""
        allowed = self.get_scoped_membership_list_ids()
        if (
            allowed is not None
            and context
            and str(context.get("list_id")) not in allowed
        ):
            return
        super().sync(context)

    def backoff_max_tries(self) -> int:
        # Erroneous rate limits have been observed on this endpoint
        return 10

    def validate_response(self, response: requests.Response):
        if response.status_code in [400, 403] and any(code in response.text for code in self.BENIGN_ERROR_CODES):
            self.logger.warning(f"Skipping list_membership_v3 benign error: {response.text}")
            self._benign_error_on_last_sync = True
            return
        super().validate_response(response)

    def parse_response(self, response: requests.Response):
        if response.status_code in [400, 403] and any(code in response.text for code in self.BENIGN_ERROR_CODES):
            self.logger.warning(f"Skipping list_membership_v3 benign error: {response.text}")
            self._benign_error_on_last_sync = True
            yield from []
        else:
            yield from super().parse_response(response)

    def post_process(self, row, context):
        row = super().post_process(row, context)
        if "results" not in row:
            row["results"] = []
        row["list_id"] = context["list_id"]
        return row


class AssociationDealsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = DealsAssociationParent
    schema = association_schema


class AssociationContactsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = ContactsV3Stream

    @property
    def parent(self):
        return self._tap.legacy_streams_mapping.get("contacts_v3", "contacts_v3")

    schema = association_schema


class AssociationDealsCompaniesStream(AssociationDealsStream):
    """Association Deals -> Companies Stream"""

    name = "associations_deals_companies"
    path = "crm/v4/associations/deals/companies/batch/read"


class AssociationDealsContactsStream(AssociationDealsStream):
    """Association Deals -> Contacts Stream"""

    name = "associations_deals_contacts"
    path = "crm/v4/associations/deals/contacts/batch/read"


class AssociationDealsLineItemsStream(AssociationDealsStream):
    """Association Deals -> LineItems Stream"""

    name = "associations_deals_line_items"
    path = "crm/v4/associations/deals/line_items/batch/read"

class AssociationContactsTicketsStream(AssociationContactsStream):
    """Association Contacts -> Tickets Stream"""

    name = "associations_contacts_tickets"
    path = "crm/v4/associations/contacts/tickets/batch/read"

class AssociationContactsCompaniesStream(AssociationContactsStream):
    """Association Contacts -> Companies Stream"""

    name = "associations_contacts_companies"
    path = "crm/v4/associations/contacts/companies/batch/read"

class MarketingEmailsStream(hubspotV3Stream):
    """Marketing Emails Stream"""

    name = "marketing_emails"
    path = "marketing/v3/emails"
    records_jsonpath = "$.results[*]"
    primary_keys = ["id"]
    replication_key = "updatedAt"


    def get_url_params(self, context, next_page_token):
        params = super().get_url_params(context, next_page_token)
        rep_value = self.get_starting_replication_key_value(context)
        if rep_value:
            params["updatedAfter"] = rep_value
        return params

    schema = th.PropertiesList(
        th.Property("activeDomain", th.StringType),
        th.Property("allEmailCampaignIds", th.ArrayType(th.StringType)),
        th.Property("archived", th.BooleanType),
        th.Property("businessUnitId", th.StringType),
        th.Property("campaign", th.StringType),
        th.Property("campaignName", th.StringType),
        th.Property("campaignUtm", th.StringType),
        th.Property("clonedFrom", th.StringType),
        th.Property("content", th.CustomType({"type": "object"})),
        th.Property("createdAt", th.StringType),
        th.Property("createdById", th.StringType),
        th.Property("emailCampaignGroupId", th.StringType),
        th.Property("emailTemplateMode", th.StringType),
        th.Property("from", th.CustomType({"type": "object"})),
        th.Property("id", th.StringType),
        th.Property("isAb", th.BooleanType),
        th.Property("isPublished", th.BooleanType),
        th.Property("isTransactional", th.BooleanType),
        th.Property("jitterSendTime", th.BooleanType),
        th.Property("language", th.StringType),
        th.Property("name", th.StringType),
        th.Property("previewKey", th.StringType),
        th.Property("primaryEmailCampaignId", th.StringType),
        th.Property("publishDate", th.StringType),
        th.Property("publishedAt", th.StringType),
        th.Property("publishedByEmail", th.StringType),
        th.Property("publishedById", th.StringType),
        th.Property("publishedByName", th.StringType),
        th.Property("sendOnPublish", th.BooleanType),
        th.Property("state", th.StringType),
        th.Property("subcategory", th.StringType),
        th.Property("subject", th.StringType),
        th.Property("subscriptionDetails", th.CustomType({"type": "object"})),
        th.Property("to", th.CustomType({"type": "object"})),
        th.Property("type", th.StringType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("updatedById", th.StringType),
        th.Property("webversion", th.CustomType({"type": "object"})),
    ).to_dict()

class PostalMailStream(ObjectSearchV3):
    """Owners Stream"""

    name = "postal_mail"
    path = "crm/v3/objects/postal_mail/search"
    primary_keys = ["id"]
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/postal_mail/properties"

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("hs_timestamp", th.DateTimeType),
        th.Property("hs_postal_mail_body", th.StringType),
        th.Property("hubspot_owner_id", th.StringType),
        th.Property("hs_attachment_ids", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("hs_createdate", th.DateTimeType),
        th.Property("hs_lastmodifieddate", th.DateTimeType),
        th.Property("hs_object_id", th.StringType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archived", th.BooleanType),
        th.Property("associations", th.CustomType({"type": ["object", "array"]})),
    ).to_dict()

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class CommunicationsStream(ObjectSearchV3):
    """Owners Stream"""

    name = "communications"
    path = "crm/v3/objects/communications/search"
    primary_keys = ["id"]
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/communications/properties"

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("hs_communication_channel_type", th.StringType),
        th.Property("hs_communication_logged_from", th.StringType),
        th.Property("hs_communication_body", th.StringType),
        th.Property("hs_object_id", th.StringType),
        th.Property("hs_timestamp", th.DateTimeType),
        th.Property("hs_createdate", th.DateTimeType),
        th.Property("hs_lastmodifieddate", th.DateTimeType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archived", th.BooleanType),
        th.Property("associations", th.CustomType({"type": ["object", "array"]})),
    ).to_dict()

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class QuotesStream(ObjectSearchV3):
    """Quotes Stream"""

    name = "quotes"
    path = "crm/v3/objects/quotes/search"
    replication_key_filter = "hs_lastmodifieddate"
    properties_url = "properties/v2/quotes/properties"

    def get_child_context(self, record: dict, context) -> dict:
        return {"id": record["id"]}


class AssociationQuotesStream(hubspotV4Stream):
    """Association Base Stream for Quotes"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = QuotesStream
    name = "associations_quotes"

    schema = association_schema


class AssociationQuotesDealsStream(AssociationQuotesStream):
    """Association Quotes -> Deals Stream"""

    name = "associations_quotes_deals"
    path = "crm/v4/associations/quotes/deals/batch/read"


class CurrenciesStream(hubspotV3Stream):
    """Currencies Stream"""

    name = "currencies_exchange_rate"
    path = "settings/v3/currencies/exchange-rates"
    primary_keys = ["id"]

    schema = th.PropertiesList(
        th.Property("createdAt", th.DateTimeType),
        th.Property("toCurrencyCode", th.StringType),
        th.Property("visibleInUI", th.BooleanType),
        th.Property("effectiveAt", th.DateTimeType),
        th.Property("id", th.StringType),
        th.Property("conversionRate", th.NumberType),
        th.Property("fromCurrencyCode", th.StringType),
        th.Property("updatedAt", th.DateTimeType),
    ).to_dict()


class TeamsStream(hubspotV3Stream):
    """Teams Stream"""

    name = "teams"
    path = "settings/v3/users/teams"
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("name", th.StringType),
        th.Property("userIds", th.ArrayType(th.StringType)),
        th.Property("secondaryUserIds", th.ArrayType(th.StringType)),
    ).to_dict()


class ArchivedOwnersStream(ArchivedStream):
    """Archived Owners Stream"""

    name = "owners_archived"
    replication_key = None
    path = "crm/v3/owners/?archived=true"
    primary_keys = ["id"]

    schema = OwnersStream.schema

    @property
    def selected(self) -> bool:
        """Check if stream is selected.
        Returns:
            True if the stream is selected.
        """
        # It has to be in the catalog or it will cause issues
        if not self._tap.catalog.get("owners_archived"):
            return False
        try:
            # Make this stream auto-select if owners is selected
            self._tap.catalog["owners_archived"] = self._tap.catalog["owners"]

            # populate metadata to fetch all fields selected in contacts_v3
            self._metadata = self._tap.catalog["owners"].metadata
            return self.mask.get((), False) or self._tap.catalog["owners"].metadata.get(()).selected
        except Exception:
            return self.mask.get((), False)

    def _write_record_message(self, record: dict) -> None:
        """Write out a RECORD message.
        Args:
            record: A single stream record.
        """
        for record_message in self._generate_record_messages(record):
            # force this to think it's the owners stream
            record_message.stream = "owners"
            singer.write_message(record_message)

    @property
    def metadata(self):
        new_metadata = super().metadata
        new_metadata[("properties", "archivedAt")].selected = True
        new_metadata[("properties", "archivedAt")].selected_by_default = True
        return new_metadata
    
    def post_process(self, row, context):
        # archivedAt is not in the response for static resources, using updatedAt
        row["archivedAt"] = row["updatedAt"]
        row = super().post_process(row, context)
        return row
    

# Get associations for engagements streams in v3
class MeetingsAssociationStream(AssociationsV3ParentStream):
    name = "meetings_association_parent"    
    path = "crm/v3/objects/meetings"

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationMeetingsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = MeetingsAssociationStream
    name = "associations_meetings"

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return MeetingsStream.name
        return MeetingsAssociationStream.name
        

    schema = association_schema


class AssociationMeetingsCompaniesStream(AssociationMeetingsStream):
    """Association Meetings -> Companies Stream"""

    name = "associations_meetings_companies"
    path = "crm/v4/associations/meetings/companies/batch/read"


class AssociationMeetingsContactsStream(AssociationMeetingsStream):
    """Association Meetings -> Contacts Stream"""

    name = "associations_meetings_contacts"
    path = "crm/v4/associations/meetings/contacts/batch/read"


class AssociationMeetingsDealsStream(AssociationMeetingsStream):
    """Association Meetings -> Deals Stream"""

    name = "associations_meetings_deals"
    path = "crm/v4/associations/meetings/deals/batch/read"


class CallsAssociationStream(AssociationsV3ParentStream):
    name = "calls_association_parent"
    path = "crm/v3/objects/calls"    
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()

class AssociationCallsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = CallsAssociationStream
    name = "associations_calls"

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return CallsStream.name
        return CallsAssociationStream.name
        
    schema = association_schema

class AssociationCallsCompaniesStream(AssociationCallsStream):
    """Association Calls -> Companies Stream"""

    name = "associations_calls_companies"
    path = "crm/v4/associations/calls/companies/batch/read"


class AssociationCallsContactsStream(AssociationCallsStream):
    """Association Calls -> Contacts Stream"""

    name = "associations_calls_contacts"
    path = "crm/v4/associations/calls/contacts/batch/read"


class AssociationCallsDealsStream(AssociationCallsStream):
    """Association Calls -> Deals Stream"""

    name = "associations_calls_deals"
    path = "crm/v4/associations/calls/deals/batch/read"


class CommunicationsAssociationStream(AssociationsV3ParentStream):
    name = "communications_association_parent"
    path = "crm/v3/objects/communications"    
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationCommunicationsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = CommunicationsAssociationStream
    name = "associations_communications"

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return CommunicationsStream.name
        return CommunicationsAssociationStream.name
        
    schema = association_schema


class AssociationCommunicationsCompaniesStream(AssociationCommunicationsStream):
    """Association Communications -> Companies Stream"""

    name = "associations_communications_companies"
    path = "crm/v4/associations/communications/companies/batch/read"


class AssociationCommunicationsContactsStream(AssociationCommunicationsStream):
    """Association Communications -> Contacts Stream"""

    name = "associations_communications_contacts"
    path = "crm/v4/associations/communications/contacts/batch/read"


class AssociationCommunicationsDealsStream(AssociationCommunicationsStream):
    """Association Communications -> Deals Stream"""

    name = "associations_communications_deals"
    path = "crm/v4/associations/communications/deals/batch/read"


class EmailsAssociationStream(AssociationsV3ParentStream):
    name = "emails_association_parent"
    path = "crm/v3/objects/emails"    
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationEmailsStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = EmailsAssociationStream
    name = "associations_emails"

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return EmailsStream.name
        return EmailsAssociationStream.name
        
    schema = association_schema


class AssociationEmailsCompaniesStream(AssociationEmailsStream):
    """Association Emails -> Companies Stream"""

    name = "associations_emails_companies"
    path = "crm/v4/associations/emails/companies/batch/read"


class AssociationEmailsContactsStream(AssociationEmailsStream):
    """Association Emails -> Contacts Stream"""

    name = "associations_emails_contacts"
    path = "crm/v4/associations/emails/contacts/batch/read"


class AssociationEmailsDealsStream(AssociationEmailsStream):
    """Association Emails -> Deals Stream"""

    name = "associations_emails_deals"
    path = "crm/v4/associations/emails/deals/batch/read"


class NotesAssociationStream(AssociationsV3ParentStream):
    name = "notes_association_parent"
    path = "crm/v3/objects/notes"    
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationNotesStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = NotesAssociationStream
    name = "associations_notes"

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return NotesStream.name
        return NotesAssociationStream.name

    schema = association_schema


class AssociationNotesCompaniesStream(AssociationNotesStream):
    """Association Notes -> Companies Stream"""

    name = "associations_notes_companies"
    path = "crm/v4/associations/notes/companies/batch/read"


class AssociationNotesContactsStream(AssociationNotesStream):
    """Association Notes -> Contacts Stream"""

    name = "associations_notes_contacts"
    path = "crm/v4/associations/notes/contacts/batch/read"


class AssociationNotesDealsStream(AssociationNotesStream):
    """Association Notes -> Deals Stream"""

    name = "associations_notes_deals"
    path = "crm/v4/associations/notes/deals/batch/read"


class PostalAssociationStream(AssociationsV3ParentStream):
    name = "postal_association_parent"    
    path = "crm/v3/objects/postal_mail" 
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationPostalMailStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = PostalAssociationStream
    name = "associations_notes"

    schema = association_schema


class AssociationPostalMailCompaniesStream(AssociationPostalMailStream):
    """Association PostalMail -> Companies Stream"""

    name = "associations_postal_mail_companies"
    path = "crm/v4/associations/postal_mail/companies/batch/read"


class AssociationPostalMailContactsStream(AssociationPostalMailStream):
    """Association PostalMail -> Contacts Stream"""

    name = "associations_postal_mail_contacts"
    path = "crm/v4/associations/postal_mail/contacts/batch/read"


class AssociationPostalMailDealsStream(AssociationPostalMailStream):
    """Association PostalMail -> Deals Stream"""

    name = "associations_postal_mail_deals"
    path = "crm/v4/associations/postal_mail/deals/batch/read"


class TasksAssociationStream(AssociationsV3ParentStream):
    name = "tasks_association_parent"
    path = "crm/v3/objects/tasks"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
    ).to_dict()


class AssociationTasksStream(hubspotV4Stream):
    """Association Base Stream"""

    primary_keys = ["from_id", "to_id"]
    parent_stream_type = TasksAssociationStream
    name = "associations_tasks"

    schema = association_schema

    @property
    def parent(self):
        if self.config.get("use_incremental_associations_streams", False):
            return TasksStream.name
        return TasksAssociationStream.name


class AssociationTasksCompaniesStream(AssociationTasksStream):
    """Association Tasks -> Companies Stream"""

    name = "associations_tasks_companies"
    path = "crm/v4/associations/tasks/companies/batch/read"


class AssociationTasksContactsStream(AssociationTasksStream):
    """Association Tasks -> Contacts Stream"""

    name = "associations_tasks_contacts"
    path = "crm/v4/associations/tasks/contacts/batch/read"


class AssociationTasksDealsStream(AssociationTasksStream):
    """Association Tasks -> Deals Stream"""

    name = "associations_tasks_deals"
    path = "crm/v4/associations/tasks/deals/batch/read"


breakdown_properties_list = [
    th.Property("breakdown", th.StringType),
    th.Property("others", th.IntegerType),
    th.Property("otherCampaigns", th.IntegerType),
    th.Property("mobile", th.IntegerType),
    th.Property("desktop", th.IntegerType),
    th.Property("organicSearch", th.IntegerType),
    th.Property("paidSearch", th.IntegerType),
    th.Property("paidSocial", th.IntegerType),
    th.Property("socialMedia", th.IntegerType),
    th.Property("directTraffic", th.IntegerType),
    th.Property("referrals", th.IntegerType),
    th.Property("rawViews", th.IntegerType),
    th.Property("visits", th.IntegerType),
    th.Property("visitors", th.IntegerType),
    th.Property("leads", th.IntegerType),
    th.Property("contacts", th.IntegerType),
    th.Property("subscribers", th.IntegerType),
    th.Property("opportunities", th.IntegerType),
    th.Property("customers", th.IntegerType),
    th.Property("pageviewsPerSession", th.NumberType),
    th.Property("bounceRate", th.NumberType),
    th.Property("timePerSession", th.NumberType),
    th.Property("newVisitorSessionRate", th.NumberType),
    th.Property("sessionToContactRate", th.NumberType),
    th.Property("contactToCustomerRate", th.NumberType),
]


class SessionAnalyticsReportsBaseStream(hubspotV3Stream):

    schema = th.PropertiesList(
        *breakdown_properties_list,
        th.Property("date", th.DateType),
    ).to_dict()
    
    def parse_response(self, response: requests.Response):
        res_json = response.json()
        for date_str, list_data_obj in res_json.items():
            for data_obj in list_data_obj:
                data_obj["date"] = date_str
                yield data_obj


class SessionAnalyticsDailyReportsStream(SessionAnalyticsReportsBaseStream):
    name = "session_analytics_daily_reports"
    path = "analytics/v2/reports/sessions/daily"


class SessionAnalyticsWeeklyReportsStream(SessionAnalyticsReportsBaseStream):
    name = "session_analytics_weekly_reports"
    path = "analytics/v2/reports/sessions/weekly"


class SessionAnalyticsMonthlyReportsStream(SessionAnalyticsReportsBaseStream):
    name = "session_analytics_monthly_reports"
    path = "analytics/v2/reports/sessions/monthly"


class SessionAnalyticsTotalReportStream(SessionAnalyticsReportsBaseStream):
    name = "session_analytics_total_report"
    path = "analytics/v2/reports/sessions/total"
    offset = 0

    def parse_response(self, response: requests.Response) -> Iterable[Dict]:
        yield from (row for row in response.json().get('breakdowns', [{}]))
    
    @property
    def additional_params(self):
        return dict(offset=self.offset)
    
    def get_next_page_token(self, response: requests.Response, previous_token):
        offset = response.json().get('offset', 0)
        if not offset:
            return None
        
        total = response.json().get('total')
        if not total or offset >= total:
            return None
        
        if not self.page_size:
            self.page_size = offset
        
        self.offset += self.page_size
        return self.additional_params


class BreakdownsAnalyticsReportsBaseStream(hubspotV2Stream, ABC):
    page_size = None
    offset = 0
    d1_options = defaultdict(list)  # will be a dictionary where the keys are d1 breakdowns and the values are lists of d2 breakdowns
    d2_options = []
    current_d1 = None
    current_d2 = None
    time_period = None
    breakdown_by = None
    records_jsonpath = "$.results[*]"
    
    schema = th.PropertiesList(
        *breakdown_properties_list,
        th.Property("d1", th.StringType),
        th.Property("date", th.StringType),
    ).to_dict()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        TIME_PERIOD_OPTIONS = ["total", "monthly", "weekly", "daily"]
        BREAKDOWN_BY_OPTIONS = ["totals", "sessions", "sources", "geolocation", "utm-campaigns", "utm-contents", "utm-mediums", "utm-sources", "utm-terms"]
        if self.time_period not in TIME_PERIOD_OPTIONS:
            raise Exception(f"Invalid time_period. Selected ({self.time_period}) not in the options ({TIME_PERIOD_OPTIONS})")
        if self.breakdown_by not in BREAKDOWN_BY_OPTIONS:
            raise Exception(f"Invalid breakdown_by. Selected ({self.breakdown_by}) not in the options ({BREAKDOWN_BY_OPTIONS})")
        
        self.is_d2_stream = self.time_period == "total"
        
        # on monthly/weekly/daily endpoints, filter works as d2 
        if self.is_d2_stream:
            self.schema.get("properties").update(th.Property("d2", th.StringType).to_dict())
        else:
            # it may be confusing, but for monthly/weekly/daily, d2 will be used as filters f and passed through url params
            self.schema.get("properties").update(th.Property("filter", th.StringType).to_dict())
    
    @property
    def path(self):
        return f"analytics/v2/reports/{self.breakdown_by}/{self.time_period}"
    
    @property
    def additional_params(self):
        additional_params = dict(offset=self.offset)
        start_date = self._tap.config.get("start_date")
        end_date = self._tap.config.get("end_date")
        if start_date:
            additional_params["start"] = parse(start_date).strftime("%Y%m%d")
        if end_date:
            additional_params["end"] = parse(end_date).strftime("%Y%m%d")
        self.update_additional_params(additional_params)  # include filters (f), d1, d2
        return additional_params
    
    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}
        params.update(self.additional_params)
        return params
    
    def populate_params(self, context):
        """Should be implemented to populate helpers params like d1, d2 and f (filters)"""
        pass
    
    def reset_offset(self):
        self.offset = 0

    def get_next_page_token(self, response: requests.Response, previous_token):
        offset = response.json().get('offset', 0)
        if not offset:
            return self.next_token()
        
        total = response.json().get('total')
        if not total or offset >= total:
            return self.next_token()
        
        if not self.page_size:
            self.page_size = offset
        
        self.offset += self.page_size
        return self.additional_params

    @property
    def d1(self):
        if not self.d1_options:
            return None
        if not self.current_d1:
            self.update_d1()
        return self.current_d1
    
    def update_d1(self):
        if len(self.d1_options):
            current_d1 = self.current_d1
            self.current_d1 = next(iter(self.d1_options), None)
            if current_d1 and self.current_d1 and self.current_d1 == current_d1:
                self.d1_options.pop(self.current_d1)
                self.current_d1 = next(iter(self.d1_options), None)
    
    @property
    def d2(self):
        if not self.d1_options:
            return None
        if not self.current_d2:
            self.update_d2()
        return self.current_d2

    def update_d2(self):
        if self.is_d2_stream and len(self.d1_options):
            d1 = self.d1
            self.d2_options = self.d1_options.get(d1) or []
            if self.d2_options:
                self.current_d2 = self.d2_options.pop()
                self.d1_options[d1] = self.d2_options

    def update_additional_params(self, additional_params):
        d1 = self.d1
        if d1:
            additional_params["d1"] = d1
            d2 = self.d2
            if self.is_d2_stream and d2:
                additional_params["d2"] = d2

    def get_url_params(self, context, next_page_token):  # noqa: F811
        params = super().get_url_params(context, next_page_token)
        if context and context.get("populate_d2_breakdowns"):
            params["d1"] = context.get("d1_breakdown")
            if params.get("d2"):
                del params["d2"]
        return params
    
    def add_drilldowns_to_row(self, row):
        d1 = self.d1
        if d1:
            row["d1"] = d1
            d2 = self.d2
            if self.is_d2_stream and d2:
                row["d2"] = d2
        return row

    def parse_response(self, response: requests.Response) -> Iterable[Dict]:
        res_json = response.json()
        if self.is_d2_stream:
            breakdowns = res_json.get('breakdowns')
            if breakdowns is not None:
                for row in breakdowns:
                    row = self.add_drilldowns_to_row(row)
                    yield row
        else:
            res_json = response.json()
            for date_str, list_data_obj in res_json.items():
                for row in list_data_obj:
                    row = self.add_drilldowns_to_row(row)
                    row["date"] = date_str
                    yield row

    def next_token(self):
        if self.is_d2_stream:
            if len(self.d2_options) == 0:
                self.update_d1()
            self.update_d2()
        else:
            self.update_d1()
            self.reset_offset()
        
        if len(self.d1_options) == 0:
            return None
        
        return self.additional_params
    
    def get_response_populate_breakdowns_request(self, context):
        decorated_request = self.request_decorator(self._request)
        prepared_request = self.prepare_request(
            context, next_page_token=None
        )
        if not self.is_d2_stream:
            period = prepared_request.url.split('/')[-1].split('?')[0]
            prepared_request.url = prepared_request.url.replace(period, "total")
        return decorated_request(prepared_request, context)

    def populate_d1_breakdowns(self, context):
        # dynamically update d1 options
        resp = self.get_response_populate_breakdowns_request(context)
        for d1_breakdown in resp.json().get("breakdowns") or [{}]:
            d1_breakdown_name = d1_breakdown.get("breakdown")
            if d1_breakdown_name:
                self.d1_options[d1_breakdown_name] = []
                self.populate_d2_breakdowns(context, d1_breakdown_name)

    def populate_d2_breakdowns(self, context, d1_breakdown):
        # will be used either on properly d2 or f filters
        if not context:
            context = {}
        context["populate_d2_breakdowns"] = True
        context["d1_breakdown"] = d1_breakdown
        resp = self.get_response_populate_breakdowns_request(context)
        self.d1_options[d1_breakdown] = [
            d2_breakdown.get("breakdown")
            for d2_breakdown in resp.json().get("breakdowns")
            if d2_breakdown.get("breakdown") is not None
        ]

    def populate_params(self, context):  # noqa: F811
        self.populate_d1_breakdowns(context)

    def prepare_request(self, context, next_page_token):
        prepared_request = super().prepare_request(context, next_page_token)
        context = context or {}
        if not self.is_d2_stream and len(self.d1_options) and not context.get('populate_d2_breakdowns'):
            f_filters = self.d1_options.get(self.d1)
            joined_filters = "&f=".join([curr_filter for curr_filter in f_filters])
            first_symbol = "&" if "&" in prepared_request.url else "?"
            if joined_filters:
                prepared_request.url = prepared_request.url + first_symbol + "f=" + joined_filters
            else:
                # there are edge cases where d1 doesn't have inner drilldowns. in monthly request it breaks the stream
                # so, in this case, f will work as d1
                prepared_request.url = prepared_request.url.replace(f"{first_symbol}d1=", f"{first_symbol}f=")
        return prepared_request


class BreakdownsAnalyticsReportsSourcesTotalStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_sources"
    time_period = "total"
    breakdown_by = "sources"

class BreakdownsAnalyticsReportsSourcesMonthlyStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_sources_monthly"
    time_period = "monthly"
    breakdown_by = "sources"


class BreakdownsAnalyticsReportsGeolocationTotalStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_geolocation"
    time_period = "total"
    breakdown_by = "geolocation"


class BreakdownsAnalyticsReportsGeolocationMonthlyStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_geolocation_monthly"
    time_period = "monthly"
    breakdown_by = "geolocation"


class BreakdownsAnalyticsReportsUtmCampaignsTotalStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_utm_campaigns"
    time_period = "total"
    breakdown_by = "utm-campaigns"


class BreakdownsAnalyticsReportsUtmCampaignsMonthlyStream(BreakdownsAnalyticsReportsBaseStream):
    name = "analytics_reports_utm_campaigns_monthly"
    time_period = "monthly"
    breakdown_by = "utm-campaigns"


class FormsSummaryMonthlyStream(hubspotV1Stream):
    """Association Base Stream"""
    #https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-by-object
    name = "forms_summary_monthly"
    path = "analytics/v2/reports/forms/total" # :time_period make it configurable based on further requirements
    paginate = True
    page_size = 100
    start_date = None
    end_date = None
    skip = 0
    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("formViews", th.NumberType),
            th.Property("clickThroughPerFormView", th.NumberType),
            th.Property("submissionsPerFormView", th.NumberType),
            th.Property("submissions", th.NumberType),
            th.Property("submissionsPerClickThrough", th.NumberType),
            th.Property("completions", th.NumberType),
            th.Property("completionsAndUnenrolls", th.NumberType),
            th.Property("visibles", th.NumberType),
            th.Property("nonContactSubmissions", th.NumberType),
            th.Property("installs", th.NumberType),
            th.Property("contactSubmissions", th.NumberType),
            th.Property("interactions", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict()
    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        # Check if pagination is enabled
        if self.paginate:
            data = response.json()
            # Check if offset exists and matches the total to stop paginating for this filter range
            if "offset" in data and "total" in data and data['total'] > 0 and self.skip != data['total']:
                # Increment the skip counter for pagination
                self.skip = data['offset']
                # Update the previous token if it exists
                if previous_token:
                    previous_token = previous_token["token"]
                # Return the next page token and the updated skip value
                return {"token": previous_token, "skip": self.skip}
            else:
                # Reset skip value for a new pagination sequence
                self.skip = 0
                # Set new start date by adding +1 to previous end_date for the next pagination sequence
                start_date = parse(self.end_date) + timedelta(days=1) or  parse(self.config.get("start_date"))
                today = datetime.today()
                if (
                    previous_token
                    and "token" in previous_token
                    and previous_token["token"]
                    and start_date.replace(tzinfo=None)
                    <= previous_token["token"].replace(tzinfo=None)
                ):
                    start_date = previous_token["token"] + timedelta(
                        days=1
                    )
                #Replace timezone info with None    
                next_token = start_date.replace(tzinfo=None)
                #Stop paginating if next_token is greater than today
                if (today - next_token).days < 0:
                    self.paginate = False
                # Return the next token and the current skip value
                return {"token": next_token, "skip": self.skip}
        else:
            # Return None if pagination is not enabled
            return None
    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}
        skip = 0
        token_date = None
        if next_page_token:
            token_date, skip = next_page_token["token"], next_page_token["skip"]
        start_date = token_date or self.config.get("start_date") or datetime(2000, 1, 1)
        #Convert to datetime if start date is in string
        if isinstance(start_date, str):
            start_date = parse(start_date)
        #Set end date to last day of month      
        last_day_of_month = calendar.monthrange(start_date.year, start_date.month)[1]
        end_date = start_date.replace(day=last_day_of_month)    
        params['limit'] = self.page_size
        params['offset'] = skip
        params['start'] = start_date.strftime("%Y%m%d")
        params['end'] = end_date.strftime("%Y%m%d")
        #Set start and end date so we can save it the row and use end date to calculate next page token
        self.start_date = start_date.strftime("%Y-%m-%d")
        self.end_date = end_date.strftime("%Y-%m-%d")
        return params

    def post_process(self, row: dict, context: Optional[dict] = None) -> Optional[dict]:
        row = super().post_process(row, context)
        # Once last page is fetched breakdowns are empty
        if "breakdowns" in row and not row["breakdowns"]:
            return None
        row["start_date"] = self.start_date
        row["end_date"] = self.end_date
        return row

class FormsAllStream(hubspotV3Stream):
    """
        Forms V2 Stream
        This stream supports all of the form types supported by V3 and 
        Meeting, Payments ....
    """

    name = "all_forms"
    path = "forms/v2/forms/"
    primary_keys = ["guid"]
    replication_key = None
    records_jsonpath = "$.[*]"

    schema = th.PropertiesList(
        th.Property("portalId", th.NumberType),
        th.Property("guid", th.StringType),
        th.Property("name", th.StringType),
        th.Property("action", th.StringType),
        th.Property("method", th.StringType),
        th.Property("cssClass", th.StringType),
        th.Property("redirect", th.StringType),
        th.Property("submitText", th.StringType),
        th.Property("followUpId", th.StringType),
        th.Property("notifyRecipients", th.StringType),
        th.Property("leadNurturingCampaignId", th.StringType),
        th.Property("formFieldGroups", th.CustomType({"type": ["array", "string"]})),
        th.Property("metaData", th.CustomType({"type": ["array", "string"]})),
        th.Property("deletable", th.BooleanType),
        th.Property("inlineMessage", th.StringType),
        th.Property("tmsId", th.StringType),
        th.Property("captchaEnabled", th.BooleanType),
        th.Property("campaignGuid", th.StringType),
        th.Property("cloneable", th.BooleanType),
        th.Property("editable", th.BooleanType),
        th.Property("formType", th.StringType),
        th.Property("deletedAt", th.IntegerType),
        th.Property("themeName", th.StringType),
        th.Property("parentId", th.IntegerType),
        th.Property("isPublished", th.BooleanType),
        th.Property("publishAt", th.IntegerType),
        th.Property("unpublishAt", th.IntegerType),
        th.Property("publishedAt", th.IntegerType),
        th.Property("customUid", th.StringType),
        th.Property("createMarketableContact", th.BooleanType),
        th.Property("editVersion", th.IntegerType),
        th.Property("thankYouMessageJson", th.StringType),
        th.Property("themeColor", th.StringType),
        th.Property("alwaysCreateNewCompany", th.BooleanType),
        th.Property("internalUpdatedAt", th.IntegerType),
        th.Property("businessUnitId", th.IntegerType),
        th.Property("portableKey", th.StringType),
        th.Property("embedVersion", th.StringType),
        th.Property("selectedExternalOptions", th.CustomType({"type": ["array", "string"]})),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
    ).to_dict()

    def get_child_context(self, record: dict, context: Optional[dict]) -> dict:
        """Return a context dictionary for child streams."""
        return {
            "form_id": record["guid"],
        }
    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        data = response.json()
        next_page_token = None
        if not previous_token:
            previous_token = 0
        if len(data)>0:
            next_page_token = previous_token + self.page_size
        return next_page_token
        
    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params: dict = {}   
        params["limit"] = self.page_size
        if next_page_token:
            params['offset'] = next_page_token
        params["formTypes"] = "ALL" # V2 is case sensitive     
        return params


class SourcesSummaryMonthlyStream(FormsSummaryMonthlyStream):
    #https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-breakdowns
    name = "sources_summary_monthly"
    path = "analytics/v2/reports/sources/total" 
    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("contactsPerPageview", th.NumberType),
            th.Property("returningVisits", th.NumberType),
            th.Property("rawViews", th.NumberType),
            th.Property("contactToCustomerRate", th.NumberType),
            th.Property("standardViews", th.NumberType),
            th.Property("customersPerPageview", th.NumberType),
            th.Property("sessionToContactRate", th.NumberType),
            th.Property("pageviewsPerSession", th.NumberType),
            th.Property("opportunities", th.NumberType),
            th.Property("bounceRate", th.NumberType),
            th.Property("salesQualifiedLeads", th.NumberType),
            th.Property("marketingQualifiedLeads", th.NumberType),
            th.Property("visits", th.NumberType),
            th.Property("visitors", th.NumberType),
            th.Property("pageviewsMinusExits", th.NumberType),
            th.Property("leads", th.NumberType),
            th.Property("leadsPerView", th.NumberType),
            th.Property("customers", th.NumberType),
            th.Property("bounces", th.NumberType),
            th.Property("time", th.NumberType),
            th.Property("timePerSession", th.NumberType),
            th.Property("contacts", th.NumberType),
            th.Property("others", th.NumberType),
            th.Property("newVisitorSessionRate", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict()
class PagesSummaryMonthlyStream(FormsSummaryMonthlyStream):
    #https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-breakdowns
    name = "pages_summary_monthly"
    path = "analytics/v2/reports/pages/total" 
    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("newVisitorRawViews", th.NumberType),
            th.Property("ctaViews", th.NumberType),
            th.Property("exitsPerPageview", th.NumberType),
            th.Property("rawViews", th.NumberType),
            th.Property("pageTime", th.NumberType),
            th.Property("standardViews", th.NumberType),
            th.Property("ctaClicks", th.NumberType),
            th.Property("ctaRate", th.NumberType),
            th.Property("pageBounceRate", th.NumberType),
            th.Property("exits", th.NumberType),
            th.Property("pageviewsMinusExits", th.NumberType),
            th.Property("pageBounces", th.NumberType),
            th.Property("timePerPageview", th.NumberType),
            th.Property("entrances", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict()
class LandingPagesSummaryMonthlyStream(FormsSummaryMonthlyStream):
    #https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-breakdowns
    name = "landing_pages_summary_monthly"
    path = "analytics/v2/reports/landing-pages/total" 
    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("rawViews", th.NumberType),
            th.Property("ctaViews", th.NumberType),
            th.Property("submissions", th.NumberType),
            th.Property("leads", th.NumberType),
            th.Property("contacts", th.NumberType),
            th.Property("entrances", th.NumberType),
            th.Property("exits", th.NumberType),
            th.Property("timePerPageview", th.NumberType),
            th.Property("pageBounceRate", th.NumberType),
            th.Property("exitsPerPageview", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict()

class LandingPagesStream(hubspotV3Stream):
    """Landing Pages Stream"""
    name = "landing_pages"
    path = "cms/v3/pages/landing-pages"
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("archivedAt", th.DateTimeType),
        th.Property("archivedInDashboard", th.BooleanType),
        th.Property("attachedStylesheets", th.CustomType({"type": ["array", "string"]})),
        th.Property("authorName", th.StringType),
        th.Property("categoryId", th.IntegerType),
        th.Property("contentTypeCategory", th.IntegerType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("createdById", th.StringType),
        th.Property("currentState", th.StringType),
        th.Property("domain", th.StringType),
        th.Property("featuredImage", th.StringType),
        th.Property("featuredImageAltText", th.StringType),
        th.Property("htmlTitle", th.StringType),
        th.Property("id", th.StringType),
        th.Property("includeDefaultCustomCss", th.BooleanType),
        th.Property("layoutSections", th.CustomType({"type": ["object", "string"]})),
        th.Property("metaDescription", th.StringType),
        th.Property("name", th.StringType),
        th.Property("pageExpiryEnabled", th.BooleanType),
        th.Property("pageRedirected", th.BooleanType),
        th.Property("publicAccessRules", th.CustomType({"type": ["array", "string"]})),
        th.Property("publicAccessRulesEnabled", th.BooleanType),
        th.Property("publishDate", th.DateTimeType),
        th.Property("publishImmediately", th.BooleanType),
        th.Property("published", th.BooleanType),
        th.Property("slug", th.StringType),
        th.Property("state", th.StringType),
        th.Property("subcategory", th.StringType),
        th.Property("templatePath", th.StringType),
        th.Property("translations", th.CustomType({"type": ["object", "string"]})),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("updatedById", th.StringType),
        th.Property("url", th.StringType),
        th.Property("useFeaturedImage", th.BooleanType),
        th.Property("widgetContainers", th.CustomType({"type": ["object", "string"]})),
        th.Property("widgets", th.CustomType({"type": ["object", "string"]})),
    ).to_dict()

class UtmCampaignSummaryMonthlyStream(FormsSummaryMonthlyStream):
    # https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-breakdowns
    """Utm Campaign Summary Monthly Stream"""
    name = "utm_campaigns_summary_monthly"
    path = "analytics/v2/reports/utm-campaigns/total"

    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("contactsPerPageview", th.NumberType),
            th.Property("returningVisits", th.NumberType),
            th.Property("rawViews", th.NumberType),
            th.Property("standardViews", th.NumberType),
            th.Property("sessionToContactRate", th.NumberType),
            th.Property("pageviewsPerSession", th.NumberType),
            th.Property("bounceRate", th.NumberType),
            th.Property("visits", th.NumberType),
            th.Property("visitors", th.NumberType),
            th.Property("pageviewsMinusExits", th.NumberType),
            th.Property("leads", th.NumberType),
            th.Property("leadsPerView", th.NumberType),
            th.Property("bounces", th.NumberType),
            th.Property("timePerSession", th.NumberType),
            th.Property("time", th.NumberType),
            th.Property("contacts", th.NumberType),
            th.Property("newVisitorSessionRate", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict() 


class GeolocationSummaryMonthlyStream(FormsSummaryMonthlyStream):
    # https://legacydocs.hubspot.com/docs/methods/analytics/get-analytics-data-breakdowns
    """Geolocation Summary Monthly Stream"""
    name = "geolocation_summary_monthly"
    path = "analytics/v2/reports/geolocation/total"

    schema = th.PropertiesList(
        th.Property("totals", th.ObjectType(
            th.Property("contactsPerPageview", th.NumberType),
            th.Property("returningVisits", th.NumberType),
            th.Property("rawViews", th.NumberType),
            th.Property("contactToCustomerRate", th.NumberType),
            th.Property("standardViews", th.NumberType),
            th.Property("customersPerPageview", th.NumberType),
            th.Property("sessionToContactRate", th.NumberType),
            th.Property("pageviewsPerSession", th.NumberType),
            th.Property("opportunities", th.NumberType),
            th.Property("bounceRate", th.NumberType),
            th.Property("salesQualifiedLeads", th.NumberType),
            th.Property("marketingQualifiedLeads", th.NumberType),
            th.Property("visits", th.NumberType),
            th.Property("visitors", th.NumberType),
            th.Property("pageviewsMinusExits", th.NumberType),
            th.Property("leads", th.NumberType),
            th.Property("leadsPerView", th.NumberType),
            th.Property("customers", th.NumberType),
            th.Property("bounces", th.NumberType),
            th.Property("time", th.NumberType),
            th.Property("timePerSession", th.NumberType),
            th.Property("contacts", th.NumberType),
            th.Property("others", th.NumberType),
            th.Property("newVisitorSessionRate", th.NumberType),
        )),
        th.Property("breakdowns", th.CustomType({"type": ["array", "string"]})),
        th.Property("start_date", th.DateType),
        th.Property("end_date", th.DateType),
    ).to_dict() 

class LeadsStream(ObjectSearchV3):
    """Leads Stream"""

    name = "leads"
    path = "crm/v3/objects/leads/search"
    properties_url = "crm/v3/properties/leads"

    replication_key_filter = "hs_lastmodifieddate"


class DiscoverCustomObjectsStream(hubspotV3Stream):
    name = "discover_stream"
    path = "crm-object-schemas/v3/schemas"
    primary_keys = ["id"]
    replication_key = "updatedAt"

    schema = th.PropertiesList(
        th.Property("labels", th.ObjectType(
            th.Property("singular", th.StringType),
            th.Property("plural", th.StringType)
        )),
        th.Property("requiredProperties", th.ArrayType(th.StringType)),
        th.Property("searchableProperties", th.ArrayType(th.StringType)),
        th.Property("primaryDisplayProperty", th.StringType),
        th.Property("secondaryDisplayProperties", th.ArrayType(th.StringType)),
        th.Property("description", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("restorable", th.BooleanType),
        th.Property("metaType", th.StringType),
        th.Property("id", th.StringType),
        th.Property("fullyQualifiedName", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("createdByUserId", th.IntegerType),
        th.Property("updatedByUserId", th.IntegerType),
        th.Property("objectTypeId", th.StringType),
        th.Property("properties", th.ArrayType(th.ObjectType(
            th.Property("name", th.StringType),
            th.Property("label", th.StringType),
            th.Property("type", th.StringType),
            th.Property("fieldType", th.StringType),
            th.Property("description", th.StringType),
            th.Property("groupName", th.StringType),
            th.Property("options", th.ArrayType(th.ObjectType(
                th.Property("label", th.StringType),
                th.Property("value", th.StringType),
                th.Property("description", th.StringType),
                th.Property("displayOrder", th.IntegerType),
                th.Property("hidden", th.BooleanType)
            ))),
            th.Property("createdUserId", th.StringType),
            th.Property("updatedUserId", th.StringType),
            th.Property("displayOrder", th.IntegerType),
            th.Property("calculated", th.BooleanType),
            th.Property("externalOptions", th.BooleanType),
            th.Property("archived", th.BooleanType),
            th.Property("hasUniqueValue", th.BooleanType),
            th.Property("hidden", th.BooleanType),
            th.Property("modificationMetadata", th.ObjectType(
                th.Property("archivable", th.BooleanType),
                th.Property("readOnlyDefinition", th.BooleanType),
                th.Property("readOnlyValue", th.BooleanType)
            )),
            th.Property("formField", th.BooleanType),
            th.Property("dataSensitivity", th.StringType),
            th.Property("showCurrencySymbol", th.BooleanType),
            th.Property("hubspotDefined", th.BooleanType),
            th.Property("createdAt", th.DateTimeType),
            th.Property("updatedAt", th.DateTimeType),
            th.Property("archivedAt", th.DateTimeType),
            th.Property("referencedObjectType", th.StringType),
            th.Property("calculationFormula", th.StringType),
        ))),
        th.Property("associations", th.ArrayType(th.ObjectType(
            th.Property("fromObjectTypeId", th.StringType),
            th.Property("toObjectTypeId", th.StringType),
            th.Property("name", th.StringType),
            th.Property("cardinality", th.StringType),
            th.Property("inverseCardinality", th.StringType),
            th.Property("hasUserEnforcedMaxToObjectIds", th.BooleanType),
            th.Property("hasUserEnforcedMaxFromObjectIds", th.BooleanType),
            th.Property("maxToObjectIds", th.IntegerType),
            th.Property("maxFromObjectIds", th.IntegerType),
            th.Property("id", th.StringType),
            th.Property("createdAt", th.StringType),
            th.Property("updatedAt", th.StringType),
        ))),
        th.Property("name", th.StringType),
    ).to_dict()

class GoalTargetsStream(hubspotV3Stream):
    """Goal Targets Stream"""

    name = "goal_targets"
    path = "crm/v3/objects/goal_targets"
    properties_url = "crm/v3/properties/goal_targets"
    records_jsonpath = "$.results[*]"
    primary_keys = ["id"]
    replication_key = "updatedAt"

    base_properties = [
        th.Property("id", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archived", th.BooleanType),
    ]

class OrdersStream(ObjectSearchV3):
    """Orders Stream"""

    name = "orders"
    path = "crm/v3/objects/orders/search"
    properties_url = "properties/v2/orders/properties"
    replication_key_filter = "hs_lastmodifieddate"

class CampaignsStream(hubspotV3Stream):
    """Campaigns Stream"""

    name = "campaigns"
    path = "marketing/v3/campaigns"
    replication_key = None
    
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
    ).to_dict()
    
    def get_child_context(self, record: dict, context) -> dict:
        return {"campaign_id": record["id"]}

class CampaignAssetsStream(hubspotV3Stream):
    """Assets Stream"""

    name = "campaign_assets"
    parent_stream_type = CampaignsStream
    path = "marketing/v3/campaigns/{campaign_id}/assets/{asset_type}"
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("name", th.StringType),
        th.Property("campaign_id", th.StringType),
        th.Property("asset_type", th.StringType),
        th.Property("metrics", th.CustomType({"type": "object"})),
    ).to_dict()
    
    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return a dictionary of values to be used in URL parameterization."""
        params = super().get_url_params(context, next_page_token)
        
        start_date = self.get_starting_timestamp(context)
        if start_date:
            params["startDate"] = start_date.strftime("%Y-%m-%d")
        else:
            params["startDate"] = "2000-01-01"

        end_date = self.config.get("end_date")
        if end_date:
            if isinstance(end_date, str):
                end_date = parse(end_date)
            params["endDate"] = end_date.strftime("%Y-%m-%d")
        else:
            params["endDate"] = datetime.now().strftime("%Y-%m-%d")
        
        return params
    
    def request_records(self, context: Optional[dict]) -> Iterable[dict]:
        """Request records for all asset types from HubSpot API."""
        ASSET_TYPES = [
            'MARKETING_EMAIL', 'AUTOMATION_PLATFORM_FLOW', 'BLOG_POST', 'SOCIAL_BROADCAST', 'WEB_INTERACTIVE',
            'CTA', 'EXTERNAL_WEB_URL', 'FORM', 'LANDING_PAGE', 'AD_CAMPAIGN', 'MARKETING_EVENT',
            'MARKETING_SMS', 'OBJECT_LIST', 'SITE_PAGE', 'SEQUENCE', 'FEEDBACK_SURVEY', 'MEETING_EVENT',
            'EMAIL', 'CALL', 'PLAYBOOK', 'SALES_DOCUMENT', 'PODCAST_EPISODE', 'CASE_STUDY', 'KNOWLEDGE_ARTICLE'
        ]

        for asset_type in ASSET_TYPES:
            context["asset_type"] = asset_type
            for record in super().request_records(context):
                yield record

class ThreadsStream(hubspotV3Stream):
    """Threads Stream"""

    name = "threads"
    path = "conversations/v3/conversations/threads"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("archived", th.BooleanType),
        th.Property("associatedContactId", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("inboxId", th.StringType),
        th.Property("originalChannelAccountId", th.StringType),
        th.Property("originalChannelId", th.StringType),
        th.Property("spam", th.BooleanType),
        th.Property("status", th.StringType),
        th.Property("assignedTo", th.StringType),
        th.Property("closedAt", th.DateTimeType),
        th.Property("latestMessageReceivedTimestamp", th.DateTimeType),
        th.Property("latestMessageSentTimestamp", th.DateTimeType),
        th.Property("latestMessageTimestamp", th.DateTimeType),
        th.Property(
            "threadAssociations",
            th.ObjectType(
                th.Property("associatedTicketId", th.StringType),
            ),
        ),
    ).to_dict()

    primary_keys = ["id"]

    replication_key = "latestMessageTimestamp" 
    replication_key_filter = "latestMessageTimestampAfter" 

    def get_url_params(self, context: Optional[dict], next_page_token: Optional[Any]) -> Dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        rep_key = self.get_starting_time(context, is_inclusive=True).replace(tzinfo=pytz.utc)
        params[self.replication_key_filter] = rep_key.isoformat()
        params["sort"] = self.replication_key
        return params

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        if not response.json().get("results"):
            return None
        return super().get_next_page_token(response, previous_token)

    def get_child_context(self, record: dict, context) -> dict:
        return {"thread_id": record["id"]}


class MessagesStream(hubspotV3Stream):
    """Conversations Messages Stream.

    Retrieves every message for each thread synced by the parent threads
    stream. See:
    https://developers.hubspot.com/docs/api/conversations/conversations
    """

    name = "messages"
    path = "conversations/v3/conversations/threads/{thread_id}/messages"
    parent_stream_type = ThreadsStream
    primary_keys = ["id"]
    # The endpoint has no time filter; the parent threads stream is
    # incremental, so all messages of each updated thread are re-synced.
    replication_key = None
    # Keep a single state partition instead of one entry per thread.
    state_partitioning_keys = []

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("conversationsThreadId", th.StringType),
        th.Property("type", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("createdBy", th.StringType),
        th.Property(
            "client",
            th.ObjectType(
                th.Property("clientType", th.StringType),
                th.Property("integrationAppId", th.IntegerType),
            ),
        ),
        th.Property(
            "senders",
            th.ArrayType(
                th.ObjectType(
                    th.Property("actorId", th.StringType),
                    th.Property("name", th.StringType),
                    th.Property("senderField", th.StringType),
                    th.Property(
                        "deliveryIdentifier",
                        th.ObjectType(
                            th.Property("type", th.StringType),
                            th.Property("value", th.StringType),
                        ),
                    ),
                )
            ),
        ),
        th.Property(
            "recipients",
            th.ArrayType(
                th.ObjectType(
                    th.Property("actorId", th.StringType),
                    th.Property("name", th.StringType),
                    th.Property("recipientField", th.StringType),
                    th.Property(
                        "deliveryIdentifier",
                        th.ObjectType(
                            th.Property("type", th.StringType),
                            th.Property("value", th.StringType),
                        ),
                    ),
                )
            ),
        ),
        th.Property("archived", th.BooleanType),
        th.Property("text", th.StringType),
        th.Property("richText", th.StringType),
        th.Property("subject", th.StringType),
        th.Property("inReplyToId", th.StringType),
        th.Property("attachments", th.ArrayType(th.CustomType({"type": "object"}))),
        th.Property("truncationStatus", th.StringType),
        th.Property("status", th.CustomType({"type": "object"})),
        th.Property("direction", th.StringType),
        th.Property("channelId", th.StringType),
        th.Property("channelAccountId", th.StringType),
        # THREAD_STATUS_CHANGE messages
        th.Property("newStatus", th.StringType),
        # ASSIGNMENT messages
        th.Property("assignedTo", th.StringType),
    ).to_dict()

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        if not response.json().get("results"):
            return None
        return super().get_next_page_token(response, previous_token)

    def post_process(self, row: dict, context: Optional[dict] = None) -> dict:
        row = super().post_process(row, context)
        if row is not None and not row.get("conversationsThreadId") and context:
            row["conversationsThreadId"] = context.get("thread_id")
        return row


class ChannelsStream(hubspotV3Stream):
    """Channels Stream"""

    name = "channels"
    path = "conversations/v3/conversations/channels"
    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("name", th.StringType)
    ).to_dict()

    primary_keys = ["id"]

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        if not response.json().get("results"):
            return None
        return super().get_next_page_token(response, previous_token)

      
class InboxesStream(hubspotV3Stream):
    """Inboxes Stream"""

    name = "inboxes"
    path = "conversations/v3/conversations/inboxes"
    schema = th.PropertiesList(
        th.Property("archived", th.BooleanType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("id", th.StringType),
        th.Property("name", th.StringType),
        th.Property("type", th.StringType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("archivedAt", th.DateTimeType),
    ).to_dict()

    primary_keys = ["id"]

class TranscriptsStream(hubspotV3Stream):
    """Call Transcripts Stream.

    Retrieves a call transcript for each parent call that has an
    ``hs_call_transcription_id`` property set. See:
    https://developers.hubspot.com/docs/api-reference/latest/crm/extensions/transcriptions/get-transcript
    """

    name = "transcripts"
    path = "crm/extensions/calling/2026-03/transcripts/{transcript_id}"
    records_jsonpath = "$"
    parent_stream_type = CallsStream
    bulk_child = False
    primary_keys = ["id"]
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("engagementId", th.IntegerType),
        th.Property("transcriptSource", th.StringType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property(
            "transcriptUtterances",
            th.ArrayType(
                th.ObjectType(
                    th.Property("id", th.StringType),
                    th.Property("text", th.StringType),
                    th.Property("languageCode", th.StringType),
                    th.Property("startTimeMillis", th.IntegerType),
                    th.Property("endTimeMillis", th.IntegerType),
                    th.Property(
                        "speaker",
                        th.ObjectType(
                            th.Property("id", th.StringType),
                            th.Property("name", th.StringType),
                            th.Property("email", th.StringType),
                        ),
                    ),
                )
            ),
        ),
    ).to_dict()

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        # This endpoint does not accept paging / property selection parameters.
        return {}

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        return None

    def validate_response(self, response: requests.Response) -> None:
        # Calls may have a transcription id that does not resolve to a fetchable
        # transcript on this endpoint (e.g. legacy ids or transcripts stored as
        # notes). Treat 404s as "no transcript available" and skip rather than
        # failing the whole sync.
        if response.status_code == 404:
            self.logger.info(
                f"No transcript found at path: {self.path}. Skipping record."
            )
            return
        super().validate_response(response)

    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        if response.status_code == 404:
            return
        yield from super().parse_response(response)

    def _sync_records(self, context: Optional[dict] = None) -> None:
        # Skip requesting the transcript when the parent call does not have an
        # associated transcription id.
        if not context or not context.get("transcript_id"):
            return
        super()._sync_records(context)
