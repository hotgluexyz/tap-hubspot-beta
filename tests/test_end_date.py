"""Client-side date windows for endpoints without HubSpot date filters."""

from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from hotglue_singer_sdk import typing as th

from tap_hubspot_beta.streams import (
    ArchivedCompaniesStream,
    ArchivedOwnersStream,
    FormSubmissionsStream,
)


def mock_pages(stream, *pages):
    responses = []
    for index, rows in enumerate(pages, start=1):
        data = {"results": rows}
        if index < len(pages):
            data["paging"] = {"next": {"after": str(index)}}
        response = Mock()
        response.json.return_value = data
        responses.append(response)
    stream.prepare_request = Mock()
    stream.request_decorator = lambda request: request
    stream._request = Mock(side_effect=responses)


def test_submissions_page_past_newer_rows_and_stop_at_form_bookmark():
    tap = Mock(
        config={"end_date": "2025-01-03T02:00:00+02:00"},
        state={},
        _selected_filters=None,
        custom_objects_streams=[],
    )
    stream = FormSubmissionsStream(tap=tap)
    context = {"form_id": "123"}
    stream.get_starting_timestamp = Mock(return_value=datetime(2025, 1, 1, tzinfo=timezone.utc))
    mock_pages(
        stream,
        [{"submittedAt": 1735862400001}],
        [{"submittedAt": 1735862400000}, {"submittedAt": 1735776000000}],
        [{"submittedAt": 1735689600000}],
        [{"submittedAt": 1735603200000}],
    )

    rows = list(stream.get_records(context))

    assert [row["submittedAt"].day for row in rows] == [3, 2]
    assert stream._request.call_count == 3
    stream.get_starting_timestamp.assert_called_once_with(context)


@pytest.mark.parametrize(
    "config, expected",
    [
        ({"end_date": "2025-01-03T00:00:00Z"}, ["in"]),
        ({}, ["new", "in", "missing"]),
    ],
)
def test_submissions_without_a_bookmark(config, expected):
    tap = Mock(config=config, state={}, _selected_filters=None, custom_objects_streams=[])
    stream = FormSubmissionsStream(tap=tap)
    mock_pages(
        stream,
        [
            {"conversionId": "new", "submittedAt": "2025-01-04T00:00:00Z"},
            {"conversionId": "in", "submittedAt": "2025-01-03T00:00:00Z"},
            {"conversionId": "missing"},
        ],
    )
    assert [row["conversionId"] for row in stream.get_records({"form_id": "123"})] == expected


def test_submissions_skip_requests_when_bookmark_reaches_end_date():
    tap = Mock(config={"end_date": "2025-01-03T00:00:00Z"}, state={}, _selected_filters=None)
    stream = FormSubmissionsStream(tap=tap)
    stream.get_starting_timestamp = Mock(return_value=datetime(2025, 1, 3, tzinfo=timezone.utc))
    mock_pages(stream)
    assert list(stream.get_records({"form_id": "123"})) == []
    stream._request.assert_not_called()


@pytest.mark.parametrize(
    "config, expected",
    [
        ({"end_date": "2025-01-03T02:00:00+02:00"}, ["2", "3"]),
        ({}, ["4", "2", "3"]),
    ],
)
def test_archived_companies_filter_unsorted_pages_by_archive_time(monkeypatch, config, expected):
    schema = th.PropertiesList(*ArchivedCompaniesStream.base_properties).to_dict()
    monkeypatch.setattr(ArchivedCompaniesStream, "schema", schema)
    tap = Mock(config=config, state={}, _selected_filters=None, custom_objects_streams=[])
    stream = ArchivedCompaniesStream(tap=tap)
    stream.get_starting_timestamp = Mock(return_value=datetime(2025, 1, 1, tzinfo=timezone.utc))
    mock_pages(
        stream,
        [
            {"id": "4", "archivedAt": "2025-01-04T00:00:00Z", "updatedAt": "2025-01-02T00:00:00Z"},
            {"id": "1", "archivedAt": "2025-01-01T00:00:00Z"},
        ],
        [
            {"id": "2", "archivedAt": "2025-01-02T00:00:00Z"},
            {"id": "3", "archivedAt": "2025-01-03T00:00:00Z"},
        ],
    )

    assert [row["id"] for row in stream.get_records({})] == expected


def test_archived_owners_use_updated_at_without_a_bookmark():
    tap = Mock(config={"end_date": "2025-01-03T00:00:00Z"}, state={}, _selected_filters=None)
    stream = ArchivedOwnersStream(tap=tap)
    assert stream.post_process({"updatedAt": "2025-01-04T00:00:00Z"}, {}) is None
