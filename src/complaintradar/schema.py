"""Source schema facts, all taken from the Phase 1 inspection (docs/phase1_exploration.md)."""

from __future__ import annotations

# Source header (bulk file and API CSV export are identical) -> canonical column name.
SOURCE_COLUMNS: dict[str, str] = {
    "Date received": "date_received",
    "Product": "product",
    "Sub-product": "sub_product",
    "Issue": "issue",
    "Sub-issue": "sub_issue",
    "Company public response": "company_public_response",
    "Company": "company",
    "State": "state",
    "ZIP code": "zip_code",
    "Tags": "tags",
    "Submitted via": "submitted_via",
    "Date sent to company": "date_sent_to_company",
    "Company response to consumer": "company_response",
    "Timely response?": "timely",
    "Complaint ID": "complaint_id",
}
CANONICAL_COLUMNS: list[str] = list(SOURCE_COLUMNS.values())
DATE_COLUMNS = ("date_received", "date_sent_to_company")

# Strings the sources use for "no value": bulk uses "", the API CSV export uses "None".
NULL_TOKENS = frozenset({"", "None"})

# Observed value sets (bulk file, 2026-12-15). Used by DQ accepted-values rules.
COMPANY_RESPONSES = (
    "Closed with explanation",
    "Closed with non-monetary relief",
    "In progress",
    "Closed with monetary relief",
    "Untimely response",
    "Closed without relief",
    "Closed",
    "Closed with relief",
)
OPEN_STATUS = "In progress"
RELIEF_STATUSES = ("Closed with monetary relief", "Closed with non-monetary relief", "Closed with relief")
SUBMITTED_VIA = ("Web", "Referral", "Phone", "Postal mail", "Fax", "Email")
TIMELY = ("Yes", "No")
TAG_OLDER_AMERICAN = "Older American"
TAG_SERVICEMEMBER = "Servicemember"
