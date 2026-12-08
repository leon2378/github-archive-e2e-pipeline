import json
from pathlib import Path


def test_lakeview_table_columns():
    root = Path(__file__).resolve().parents[1]
    path = root / "src/dashboards/gharchive_insights.lvdash.json"
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    for page in dashboard["pages"]:
        for item in page["layout"]:
            widget = item["widget"]
            spec = widget.get("spec", {})
            if spec.get("widgetType") != "table" or spec["version"] != 1:
                continue

            fields = {field["name"] for q in widget["queries"] for field in q["query"]["fields"]}
            columns = spec["encodings"]["columns"]
            assert any(column.get("visible", True) for column in columns), widget["name"]
            for column in columns:
                context = (widget["name"], column.get("fieldName"))
                assert column["fieldName"] in fields, context
                assert {"type", "title", "displayAs", "booleanValues"} <= column.keys(), context
                # Lakeview v1 requires the false/true labels even for text and number columns.
                labels = column["booleanValues"]
                assert isinstance(labels, list) and len(labels) == 2, context
                assert all(isinstance(label, str) for label in labels), context
                if column["type"] == "date":
                    assert column["displayAs"] == "datetime", context
                    assert column.get("dateTimeFormat") == "YYYY-MM-DD", context
