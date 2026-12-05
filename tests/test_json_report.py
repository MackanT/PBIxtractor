"""Tests for the JSON output (json_report.py)."""

import copy
import json
import logging
import tempfile
from pathlib import Path

import pytest

import pbixtractor.report_extractor as extractor
from pbixtractor.bpa import rule_by_id
from pbixtractor.documentation import build_documentation
from pbixtractor.json_report import SCHEMA_VERSION, documentation_to_dict, write_json
from pbixtractor.semantic_model import model_to_dataset, parse_model
from pbixtractor.tabular_editor import parse_dependencies

from .sample_layout import write_sample_pbix
from .test_semantic_model import BIM

DEPENDENCIES = parse_dependencies(
    "SourceType\tSourceTable\tSourceName\tTargetType\tTargetTable\tTargetName\n"
    "Measure\tSales\tTotal Amount\tColumn\tSales\tAmount\n"
    "Measure\tSales\tDynamic\tMeasure\tSales\tTotal Amount\n"
    "TablePermission\tSales\tNordics\tColumn\tSales\tAmount\n"
)


SERVER = "example.datawarehouse.fabric.microsoft.com"


def _located_bim() -> dict:
    """The sample model with Sales read from a SQL endpoint: the server and database are text
    parameters (one referenced bare, one as #"..."); three partitions, two of them reading the
    same source table."""
    bim = copy.deepcopy(BIM)
    query = (
        'let\n  Source = Sql.Database(ServerName, #"Database Name"),\n'
        '  Data = Source{{[Schema="dbo",Item="{item}"]}}[Data]\nin\n  Data'
    )
    bim["model"]["tables"][0]["partitions"] = [
        {
            "name": name,
            "mode": "import",
            "source": {"type": "m", "expression": query.format(item=item)},
        }
        for name, item in (
            ("Sales-2025", "fact_sales"),
            ("Sales-2026", "fact_sales"),
            ("Sales-archive", "fact_sales_archive"),
        )
    ]
    parameter = ' meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
    bim["model"]["expressions"] += [
        {"name": "ServerName", "kind": "m", "expression": f'"{SERVER}"{parameter}'},
        {"name": "Database Name", "kind": "m", "expression": f'"lh_sales"{parameter}'},
    ]
    return bim


def _documentation_dict(bim: dict) -> dict:
    """The sample report on the given model, as documentation_to_dict() gives it."""
    folder = Path(tempfile.mkdtemp())
    write_sample_pbix(folder / "Sample.pbix")
    report = extractor.ReportExtractor(str(folder), "Sample.pbix")
    report.extract()
    model = parse_model(bim)
    documentation = build_documentation(
        report_items=report.result,
        report_filters=report.filters,
        model=model,
        dataset=model_to_dataset(model),
        report_name="Sample",
        description_tag="////",
        visual_mapper=extractor.visual_mapper,
        visual_types=extractor.visual_type_list,
        logger=logging.getLogger("test"),
        exact_dependencies=DEPENDENCIES,
        report=report.report,
    )
    return documentation_to_dict(documentation)


@pytest.fixture(scope="module")
def data():
    return _documentation_dict(BIM)


@pytest.fixture(scope="module")
def located():
    return _documentation_dict(_located_bim())


def test_top_level_sections(data):
    assert data["schema_version"] == SCHEMA_VERSION
    assert data["generator"].startswith("pbixtractor ")
    assert set(data) >= {"report", "model", "dependencies", "unused", "quality", "lineage"}
    assert data["quality"] is None  # BPA not run
    assert data["quality_rules"] is None and data["quality_not_checked"] is None
    assert data["dependencies_exact"] is True


def test_the_report_is_a_level_above_its_pages(data):
    assert data["reports"] == [
        {"name": "Sample", "file": "Sample.pbix", "pages": ["Sales", "Detail"]}
    ]
    for page in data["report"]["pages"]:
        assert page["report"] == "Sample" and page["title"] == page["name"]
    assert {f["report"] for f in data["report"]["filters"]} == {"Sample"}
    assert {b["report"] for b in data["report"]["bookmarks"]} == {"Sample"}
    nodes = {n["id"]: n for n in data["lineage"]["nodes"]}
    assert nodes["report:Sample"]["type"] == "report"
    for page in ("Sales", "Detail"):  # also the page without visuals
        assert {"source": "report:Sample", "target": f"page:{page}", "type": "contains"} in data[
            "lineage"
        ]["edges"]


def test_pages_and_bookmarks(data):
    pages = {p["name"]: p for p in data["report"]["pages"]}
    assert pages["Detail"]["hidden"] is True and pages["Detail"]["items"] == []
    assert pages["Sales"]["sync_groups"] == ["Year"]
    slicer = next(i for i in pages["Sales"]["items"] if i.get("id") == "slc1")
    assert slicer["interactivity"] == ["Sync group: Year", "No effect on Table (tbl1)"]

    bookmark = next(b for b in data["report"]["bookmarks"] if b["id"] == "Bookmark1")
    assert bookmark["captures"] == ["Display", "Current page"]
    assert bookmark["used_by"] == ["Sales (btn1)"]
    assert bookmark["hides"] == ["Table (tbl1) on Sales", "Panel (grp1) on Sales"]


def test_report_section(data):
    page = next(p for p in data["report"]["pages"] if p["name"] == "Sales")
    by_id = {item.get("id"): item for item in page["items"]}

    table = by_id["tbl1"]
    assert {
        "table": "Budget",
        "name": "Budget OC",
        "display_name": "Budget (OC)",
        "role": "Values",
    } in table["fields"]
    assert table["filters"] == [{"field": "Dates[Year]", "condition": "> 2019 and < 2030"}]

    assert by_id["btn1"] == {
        "type": "Button",
        "visual_type": "Button",
        "id": "btn1",
        "action": "Bookmark",
        "target": "Panel Open",
        "label": "Show panel",
    }
    assert by_id["btn4"]["broken"] is True  # its bookmark was deleted
    assert by_id["btn4"]["target"] == "(missing bookmark: Bookmarkdeadbeef)"
    page_filter = next(i for i in page["items"] if i["type"] == "Filter")
    assert page_filter == {
        "type": "Filter",
        "visual_type": "This Page",
        "field": "Warehouses[Code]",
        "condition": "<> D1",
    }
    levels = {f["level"] for f in data["report"]["filters"]}
    assert levels == {"All Pages", "This Page", "Visual"}


def test_model_section(data):
    tables = {t["name"]: t for t in data["model"]["tables"]}
    assert tables["Dates"]["storage_mode"] == "Direct Lake"
    assert tables["Dates"]["source_objects"] == ["gold.dim_date"]
    assert tables["Sales"]["rows"] is None  # no live statistics
    measure = tables["Sales"]["measures"][0]
    assert measure["expression"] == "SUM ( Sales[Amount] )"
    assert data["model"]["relationships"][1]["active"] is False
    assert data["model"]["roles"][0]["filters"] == {"Sales": "Sales[Amount] > 0"}
    assert data["model"]["roles"][0]["members"] == []  # none in the sample model


def test_role_members():
    bim = copy.deepcopy(BIM)
    bim["model"]["roles"][0]["members"] = [
        {"memberName": "sales@example.com"},
        {"memberName": "Sales team"},
    ]
    data = _documentation_dict(bim)
    assert data["model"]["roles"][0]["members"] == ["sales@example.com", "Sales team"]


def test_rules_not_checked():
    folder = Path(tempfile.mkdtemp())
    write_sample_pbix(folder / "Sample.pbix")
    report = extractor.ReportExtractor(str(folder), "Sample.pbix")
    report.extract()
    model = parse_model(BIM)
    documentation = build_documentation(
        report_items=report.result,
        report_filters=report.filters,
        model=model,
        dataset=model_to_dataset(model),
        report_name="Sample",
        description_tag="////",
        visual_mapper=extractor.visual_mapper,
        visual_types=extractor.visual_type_list,
        logger=logging.getLogger("test"),
        exact_dependencies=DEPENDENCIES,
        report=report.report,
        bpa_violations=[],
        bpa_not_checked=[("SPLIT_DATE_AND_TIME", "needs statistics"), ("MY_RULE", "error: x")],
        bpa_rules=72,
    )
    data = documentation_to_dict(documentation)
    assert data["quality"] == [] and data["quality_rules"] == 72
    split, custom = data["quality_not_checked"]
    assert split["rule_id"] == "SPLIT_DATE_AND_TIME" and split["reason"] == "needs statistics"
    assert split["rule"] == rule_by_id("SPLIT_DATE_AND_TIME").name
    assert split["category"] and split["severity"]
    assert custom == {
        "rule_id": "MY_RULE",
        "rule": "MY_RULE",
        "category": None,
        "severity": None,
        "reason": "error: x",
    }


def _location(connector, server=None, database=None, schema=None, item=None, path=None):
    return {
        "connector": connector,
        "server": server,
        "database": database,
        "schema": schema,
        "item": item,
        "path": path,
    }


def test_source_locations_on_tables_and_partitions(located):
    tables = {t["name"]: t for t in located["model"]["tables"]}
    sales = _location("Sql.Database", SERVER, "lh_sales", "dbo", "fact_sales")
    archive = _location("Sql.Database", SERVER, "lh_sales", "dbo", "fact_sales_archive")

    partitions = {p["name"]: p for p in tables["Sales"]["partitions"]}
    assert partitions["Sales-2025"]["source_locations"] == [sales]
    assert partitions["Sales-2026"]["source_locations"] == [sales]
    assert partitions["Sales-archive"]["source_locations"] == [archive]
    # The table: its partitions' locations, deduplicated in order
    assert tables["Sales"]["source_locations"] == [sales, archive]

    # Direct Lake: the schema and item, no server or database
    dates = _location("Direct Lake", schema="gold", item="dim_date")
    assert tables["Dates"]["source_locations"] == [dates]
    assert tables["Dates"]["partitions"][0]["source_locations"] == [dates]


def test_a_source_without_a_connector_has_no_location(data):
    sales = next(t for t in data["model"]["tables"] if t["name"] == "Sales")
    assert sales["source_locations"] == []
    assert sales["partitions"][0]["source_locations"] == []


def test_source_locations_keep_the_old_keys(data, located):
    assert SCHEMA_VERSION == 2  # keys were only added
    old_table_keys = {
        "name",
        "description",
        "hidden",
        "storage_mode",
        "connector",
        "source_objects",
        "rows",
        "size_bytes",
        "columns",
        "measures",
        "hierarchies",
        "partitions",
    }
    old_partition_keys = {
        "name",
        "mode",
        "source_type",
        "connector",
        "source_objects",
        "expression",
    }
    for documentation in (data, located):
        for table in documentation["model"]["tables"]:
            assert set(table) == old_table_keys | {"source_locations"}
            for partition in table["partitions"]:
                assert set(partition) == old_partition_keys | {"source_locations"}

    tables = {t["name"]: t for t in located["model"]["tables"]}
    assert tables["Sales"]["connector"] == "Sql.Database"
    assert tables["Sales"]["source_objects"] == ["dbo.fact_sales", "dbo.fact_sales_archive"]
    assert [(p["connector"], p["source_objects"]) for p in tables["Sales"]["partitions"]] == [
        ("Sql.Database", ["dbo.fact_sales"]),
        ("Sql.Database", ["dbo.fact_sales"]),
        ("Sql.Database", ["dbo.fact_sales_archive"]),
    ]
    assert tables["Dates"]["connector"] == "Direct Lake"
    assert tables["Dates"]["source_objects"] == ["gold.dim_date"]
    assert tables["Dates"]["partitions"][0]["connector"] == "Direct Lake"
    assert tables["Dates"]["partitions"][0]["source_objects"] == ["gold.dim_date"]

    sales = next(t for t in data["model"]["tables"] if t["name"] == "Sales")
    assert (sales["connector"], sales["source_objects"]) == ("M", [])
    assert (sales["partitions"][0]["connector"], sales["partitions"][0]["source_objects"]) == (
        "M",
        [],
    )


def test_unused_and_dependencies(data):
    assert data["unused"]["measures"] == ["Sales[Dynamic]"]
    assert {"source": "Sales[Dynamic]", "target": "Sales[Total Amount]"}.items() <= next(
        d for d in data["dependencies"] if d["source"] == "Sales[Dynamic]"
    ).items()


def test_lineage_graph_is_consistent(data):
    nodes = {n["id"]: n for n in data["lineage"]["nodes"]}
    edges = data["lineage"]["edges"]
    assert all(e["source"] in nodes and e["target"] in nodes for e in edges)

    edge_set = {(e["source"], e["target"], e["type"]) for e in edges}
    assert ("page:Sales", "visual:Sales/tbl1", "contains") in edge_set
    assert ("visual:Sales/tbl1", "column:Sales[Amount]", "uses") in edge_set
    assert ("visual:Sales/tbl1", "column:Dates[Year]", "filters") in edge_set
    assert ("measure:Sales[Dynamic]", "measure:Sales[Total Amount]", "depends_on") in edge_set
    assert ("measure:Sales[Total Amount]", "column:Sales[Amount]", "depends_on") in edge_set
    assert ("table:Dates", "source:gold.dim_date", "loads_from") in edge_set
    # Both relationships between Sales and Dates are kept (role-playing style)
    relationships = [e for e in edges if e["type"] == "relationship"]
    assert len(relationships) == 2
    assert {r["from_column"] for r in relationships} == {"Date Key", "Amount"}


def test_write_json_round_trip(tmp_path, monkeypatch):
    content = {"schema_version": 1, "text": "åäö"}
    monkeypatch.setattr("pbixtractor.json_report.documentation_to_dict", lambda _: content)
    path = tmp_path / "out.json"

    write_json(str(path), documentation=None)

    assert json.loads(path.read_text(encoding="utf-8")) == content
    assert "åäö" in path.read_text(encoding="utf-8")  # not \u-escaped
