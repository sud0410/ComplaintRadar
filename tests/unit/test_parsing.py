from __future__ import annotations

import io
from datetime import date

import pytest

from complaintradar.parsing import SchemaError, clean_value, map_header, parse_csv, to_utc_date

HEADER = (
    "Date received,Product,Sub-product,Issue,Sub-issue,Company public response,Company,State,ZIP code,"
    "Tags,Submitted via,Date sent to company,Company response to consumer,Timely response?,Complaint ID"
)
# Real shapes from Phase 1: bulk row (empty nulls, plain date) and API row ("None", UTC timestamp).
BULK_ROW = (
    '2023-03-23,"Credit reporting, credit repair services, or other personal consumer reports",'
    "Credit reporting,Improper use of your report,Reporting company used your report improperly,,"
    '"EQUIFAX, INC.",FL,33952,,Web,2023-03-23,Closed with explanation,Yes,6741101'
)
API_ROW = (
    "2026-11-02T00:33:03.000Z,Credit reporting or other personal consumer reports,Credit reporting,"
    "Improper use of your report,Reporting company used your report improperly,None,"
    "Experian Information Solutions Inc.,FL,32304,None,Web,2026-11-02T00:55:20.000Z,In progress,Yes,31622876"
)


def test_bulk_and_api_rows_parse_to_same_shape() -> None:
    res = parse_csv(io.StringIO("\n".join([HEADER, BULK_ROW, API_ROW]) + "\n"))
    assert not res.quarantined
    bulk, api = res.good
    assert bulk["company_public_response"] is None and bulk["tags"] is None
    assert api["company_public_response"] is None and api["tags"] is None  # "None" -> NULL
    assert bulk["company"] == "EQUIFAX, INC."  # quoted comma kept
    assert api["complaint_id"] == "31622876"


def test_api_timestamp_maps_to_utc_date_not_local() -> None:
    # 00:33Z is still Nov 1 in US Eastern; the bulk file stores 2026-11-02 (verified on 7 ids).
    assert to_utc_date("2026-11-02T00:33:03.000Z") == date(2026, 11, 2)
    assert to_utc_date("2026-11-02") == date(2026, 11, 2)
    assert to_utc_date(None) is None


@pytest.mark.parametrize("bad", ["11/02/2026", "2026-13-01", "2026-11-02X", ""])
def test_bad_dates_raise(bad: str) -> None:
    with pytest.raises(ValueError):
        to_utc_date(bad)


def test_header_order_independent_but_complete() -> None:
    cols = HEADER.split(",")
    assert map_header(reversed(cols))[0] == "complaint_id"
    with pytest.raises(SchemaError, match="missing"):
        map_header(cols[:-1])
    with pytest.raises(SchemaError, match="unexpected"):
        map_header([*cols, "Consumer complaint narrative"])


def test_bom_on_first_header_is_tolerated() -> None:
    cols = HEADER.split(",")
    cols[0] = "﻿" + cols[0]
    assert map_header(cols)[0] == "date_received"


def test_quarantine_reasons() -> None:
    rows = [
        BULK_ROW.replace(",6741101", ",abc"),
        BULK_ROW.replace("2023-03-23,", "23/03/2023,", 1),
        "only,three,fields",
    ]
    res = parse_csv(io.StringIO("\n".join([HEADER, *rows]) + "\n"))
    reasons = [r for _, r in res.quarantined]
    assert len(res.good) == 0
    assert "complaint_id" in reasons[0]
    assert "date_received" in reasons[1]
    assert "expected 15 fields" in reasons[2]


def test_clean_value() -> None:
    assert clean_value("  x ") == "x"
    assert clean_value("None") is None
    assert clean_value("") is None
    assert clean_value(None) is None
