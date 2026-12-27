from __future__ import annotations

import json
import sys
import ast
from pathlib import Path
from typing import Any

try:
    import yaml
except (
    ImportError
) as exc:  # pragma: no cover - exercised only in incomplete environments.
    raise SystemExit(
        "PyYAML is required. Install it with `pip install pyyaml` and rerun the generator."
    ) from exc


ROOT = Path(__file__).resolve().parents[2]
DATAFLOW_PATH = ROOT / "docs" / "dataflow" / "dataflow.yml"
DIAGRAMS_DIR = ROOT / "docs" / "dataflow" / "diagrams"
GENERATED_DIR = ROOT / "docs" / "dataflow" / "generated"
TABLE_DEFINITIONS_PATH = ROOT / "dags" / "config" / "table_definitions.json"
STREAM_GROUPS_PATH = ROOT / "dags" / "config" / "stream_groups.json"
DAGS_DIR = ROOT / "dags" / "my_dags"


def node_id(value: str, prefix: str = "N") -> str:
    """Build a deterministic Mermaid node id."""
    return prefix + "_" + "".join(ch if ch.isalnum() else "_" for ch in value.upper())


def load_yaml(path: Path) -> dict[str, Any]:
    """Load the project dataflow YAML and enforce an object root."""
    if not path.exists():
        raise FileNotFoundError(f"Missing dataflow config: {path}")
    parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError(f"{path} must contain a YAML mapping at the root.")
    return parsed


def validate_dataflow(config: dict[str, Any]) -> None:
    """Fail fast when required top-level dataflow sections are absent or malformed."""
    for key in ("project", "layers", "flows"):
        if key not in config:
            raise ValueError(f"dataflow.yml is missing required section: {key}")
    if not isinstance(config["layers"], dict) or not config["layers"]:
        raise ValueError("dataflow.yml section `layers` must be a non-empty mapping.")
    if not isinstance(config["flows"], list) or not config["flows"]:
        raise ValueError("dataflow.yml section `flows` must be a non-empty list.")
    known_layers = set(config["layers"])
    for index, flow in enumerate(config["flows"], start=1):
        if not isinstance(flow, dict):
            raise ValueError(f"flows[{index}] must be a mapping.")
        for key in ("from", "to", "engine"):
            if not flow.get(key):
                raise ValueError(f"flows[{index}] is missing required field: {key}")
        if flow["from"] not in known_layers:
            raise ValueError(
                f"flows[{index}] references unknown source layer: {flow['from']}"
            )
        if flow["to"] not in known_layers:
            raise ValueError(
                f"flows[{index}] references unknown target layer: {flow['to']}"
            )


def as_list(value: Any) -> list[str]:
    """Normalize optional scalar/list YAML fields into a display-ready list."""
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value if str(item).strip()]
    if str(value).strip():
        return [str(value)]
    return []


def markdown_escape(value: str) -> str:
    """Escape Markdown table separators in generated cells."""
    return value.replace("|", "\\|").replace("\n", " ")


def mermaid_text(value: Any) -> str:
    """Escape text for Mermaid quoted labels."""
    return str(value).replace('"', "'").replace("\n", " ").strip()


def layer_node_id(layer_name: str) -> str:
    """Build a deterministic Mermaid node id for a layer name."""
    return node_id(layer_name, "L")


def write_mermaid_markdown(
    path: Path,
    *,
    title: str,
    description: list[str],
    mermaid: str,
) -> None:
    """Write a GitHub-renderable Mermaid diagram page."""
    lines = [f"# {title}", "", *description, "", "```mermaid", mermaid.rstrip(), "```", ""]
    write_text(path, "\n".join(lines))


def write_project_dataflow(config: dict[str, Any]) -> None:
    """Render the high-level layer transition Mermaid flowchart."""
    layers: dict[str, dict[str, Any]] = config["layers"]
    lines = [
        "flowchart LR",
    ]
    for name, layer in layers.items():
        detail_parts = []
        engines = as_list(layer.get("engine"))
        storage = as_list(layer.get("storage"))
        catalog = str(layer.get("catalog") or "").strip()
        if engines:
            detail_parts.append(", ".join(engines))
        if storage:
            detail_parts.append(", ".join(storage))
        if catalog:
            detail_parts.append(catalog)
        label = mermaid_text(layer.get("title", name))
        diagram_note = str(layer.get("diagram_note") or "").strip()
        if diagram_note:
            label += "<br/>Logic: " + mermaid_text(diagram_note)
        if detail_parts:
            label += "<br/>" + "<br/>".join(mermaid_text(part) for part in detail_parts)
        lines.append(f'    {layer_node_id(name)}["{label}"]')

    lines.append("")
    for flow in config["flows"]:
        from_id = layer_node_id(str(flow["from"]))
        to_id = layer_node_id(str(flow["to"]))
        engine = mermaid_text(flow["engine"])
        lines.append(f'    {from_id} -->|"{engine}"| {to_id}')

    mermaid = "\n".join(lines) + "\n"
    write_text(DIAGRAMS_DIR / "project_dataflow.mmd", mermaid)
    write_mermaid_markdown(
        GENERATED_DIR / "project_dataflow.md",
        title="Project dataflow",
        description=[
            "This flowchart shows the high-level layer transitions, the main logic inside each layer, and the engine used between layers.",
        ],
        mermaid=mermaid,
    )


def write_layer_responsibilities(config: dict[str, Any]) -> None:
    """Render a Markdown responsibilities table from dataflow.yml."""
    lines = [
        "# Layer responsibilities",
        "",
        "| Layer | Status | Engine | Storage | Catalog | Responsibility |",
        "|---|---|---|---|---|---|",
    ]
    for name, layer in config["layers"].items():
        title = markdown_escape(str(layer.get("title") or name))
        status = markdown_escape(str(layer.get("status") or "-"))
        engine = markdown_escape(", ".join(as_list(layer.get("engine"))) or "-")
        storage = markdown_escape(", ".join(as_list(layer.get("storage"))) or "-")
        catalog_values = [
            str(layer.get("catalog") or "").strip(),
            str(layer.get("catalog_schema") or "").strip(),
        ]
        catalog = markdown_escape(
            " / ".join(value for value in catalog_values if value) or "-"
        )
        responsibility = markdown_escape(str(layer.get("responsibility") or "-"))
        lines.append(
            f"| {title} | {status} | {engine} | {storage} | {catalog} | {responsibility} |"
        )

    write_text(GENERATED_DIR / "layer_responsibilities.md", "\n".join(lines) + "\n")


def load_json(path: Path) -> Any:
    """Read a checked-in JSON config file."""
    return json.loads(path.read_text(encoding="utf-8"))


def table_list_for_group(group_name: str, definitions: dict[str, Any]) -> list[str]:
    """Return deterministic table names for one raw/bronze stream group."""
    if group_name == "snapshots":
        return sorted(str(item) for item in definitions.get("snapshots", []))
    group_definition = definitions.get(group_name, {})
    if isinstance(group_definition, dict):
        return sorted(str(item) for item in group_definition)
    return []


def group_behavior(group_name: str, group_config: dict[str, Any]) -> tuple[str, str]:
    """Translate current stream group config into raw and bronze behavior labels."""
    partition_key = str(group_config.get("partition_key") or "-")
    mode = str(group_config.get("mode") or "-")
    lookback_days = int(group_config.get("lookback_days") or 0)
    if group_name == "snapshots":
        return (
            f"Raw partition: {partition_key}",
            "Bronze behavior: partition replacement",
        )
    if group_name == "mutable_dims":
        return "Raw partition: extract_date + watermark", "Bronze behavior: merge"
    if group_name == "events":
        return (
            f"Raw partition: {partition_key} + {lookback_days}-day lookback",
            "Bronze behavior: merge",
        )
    return f"Raw partition: {partition_key}", f"Bronze behavior: {mode}"


def write_table_groups() -> None:
    """Render table group movement across the full source-to-gold pipeline."""
    if TABLE_DEFINITIONS_PATH.exists() and STREAM_GROUPS_PATH.exists():
        definitions = load_json(TABLE_DEFINITIONS_PATH)
        stream_groups = load_json(STREAM_GROUPS_PATH)
    else:
        definitions = {
            "snapshots": [
                "stores",
                "zones",
                "product_categories",
                "order_statuses",
                "delivery_type",
                "delivery_costing",
                "assortment",
            ],
            "mutable_dims": {
                "clients": {},
                "delivery_resource": {},
                "products": {},
                "costing": {},
            },
            "facts": {
                "orders": {},
                "order_product": {},
                "payments": {},
            },
            "events": {
                "order_status_history": {},
                "delivery_tracking": {},
            },
        }
        stream_groups = [
            {
                "group": "snapshots",
                "mode": "snapshot",
                "partition_key": "snapshot_date",
                "lookback_days": 0,
            },
            {
                "group": "mutable_dims",
                "mode": "incremental",
                "partition_key": "extract_date",
                "lookback_days": 0,
            },
            {
                "group": "facts",
                "mode": "incremental",
                "partition_key": "event_date",
                "lookback_days": 0,
            },
            {
                "group": "events",
                "mode": "incremental",
                "partition_key": "event_date",
                "lookback_days": 2,
            },
        ]

    lines = [
        "flowchart LR",
        '    PG["PostgreSQL source"]',
    ]
    silver_labels = {
        "snapshots": "Silver snapshot dimensions<br/>Reference lookups and denormalized labels",
        "mutable_dims": "Silver mutable dimensions<br/>Current row plus valid_from / valid_to history",
        "facts": "Silver facts<br/>Orders, order lines, payments, and reusable rollups",
        "events": "Silver event facts<br/>Status and delivery event history with late-arrival tolerance",
    }
    gold_labels = {
        "snapshots": "Gold reference lookups<br/>Stores and delivery tariff context",
        "mutable_dims": "Gold dimensions and cost helpers<br/>Client/product/resource lookup and order-date product cost",
        "facts": "Gold sales and margin facts<br/>Order sales, product cost, delivery cost, gross profit",
        "events": "Gold delivery facts<br/>Delivery status timeline for BI consumption",
    }
    for group_config in stream_groups:
        group_name = str(group_config.get("group") or "").strip()
        if not group_name:
            continue
        node_prefix = node_id(group_name, "G")
        tables = table_list_for_group(group_name, definitions)
        table_label = ", ".join(tables) if tables else "No tables configured"
        raw_label, bronze_label = group_behavior(group_name, group_config)
        title = group_name.replace("_", " ").title()
        lines.extend(
            [
                f'    {node_prefix}["{mermaid_text(title)}<br/>{mermaid_text(table_label)}"]',
                f'    {node_prefix}_RAW["{mermaid_text(raw_label)}"]',
                f'    {node_prefix}_BRONZE["{mermaid_text(bronze_label)}"]',
                f'    {node_prefix}_SILVER["{mermaid_text(silver_labels.get(group_name, "Silver models"))}"]',
                f'    {node_prefix}_GOLD["{mermaid_text(gold_labels.get(group_name, "Gold marts"))}"]',
                f"    PG --> {node_prefix} --> {node_prefix}_RAW --> {node_prefix}_BRONZE --> {node_prefix}_SILVER --> {node_prefix}_GOLD",
            ]
        )

    mermaid = "\n".join(lines) + "\n"
    write_text(DIAGRAMS_DIR / "table_groups.mmd", mermaid)
    write_mermaid_markdown(
        GENERATED_DIR / "table_groups.md",
        title="Table movement",
        description=[
            "This flowchart shows how source table groups move through Raw, Bronze, Silver, and Gold.",
        ],
        mermaid=mermaid,
    )


def literal_string(node: ast.AST | None) -> str | None:
    """Return a string literal from a small AST expression when available."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def literal_bool(node: ast.AST | None) -> bool | None:
    """Return a boolean literal from a small AST expression when available."""
    if isinstance(node, ast.Constant) and isinstance(node.value, bool):
        return node.value
    return None


def schedule_label(node: ast.AST | None) -> str:
    """Return a display label for a DAG schedule AST expression."""
    if node is None:
        return "unknown"
    if isinstance(node, ast.Constant) and node.value is None:
        return "manual / triggered"
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return "dynamic"


def trigger_rule_label(node: ast.AST | None) -> str:
    """Return a readable trigger rule label from an AST expression."""
    if node is None:
        return "all_success"
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Constant):
        return str(node.value)
    return "dynamic"


def keyword(call: ast.Call, name: str) -> ast.AST | None:
    """Return a keyword value from an AST call."""
    for item in call.keywords:
        if item.arg == name:
            return item.value
    return None


def parse_airflow_dag_file(path: Path) -> dict[str, Any]:
    """Extract DAG metadata and cross-DAG triggers from one DAG Python file."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    constants: dict[str, str] = {}
    metadata_nodes: dict[str, ast.AST] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    metadata_nodes[target.id] = node.value
            value = literal_string(node.value)
            if value is None:
                continue
            for target in node.targets:
                if isinstance(target, ast.Name):
                    constants[target.id] = value

    dag_id = constants.get("DAG_ID") or path.stem
    schedule = "unknown"
    tags: list[str] = []
    triggers: list[dict[str, Any]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func_name = getattr(node.func, "id", "") or getattr(node.func, "attr", "")
        if func_name == "DAG":
            dag_id_kw = keyword(node, "dag_id")
            if isinstance(dag_id_kw, ast.Name) and dag_id_kw.id in constants:
                dag_id = constants[dag_id_kw.id]
            elif literal_string(dag_id_kw):
                dag_id = literal_string(dag_id_kw) or dag_id
            schedule = schedule_label(keyword(node, "schedule"))
            tags_node = keyword(node, "tags")
            if isinstance(tags_node, ast.List):
                tags = [
                    item.value
                    for item in tags_node.elts
                    if isinstance(item, ast.Constant) and isinstance(item.value, str)
                ]
        if func_name == "TriggerDagRunOperator":
            triggers.append(
                {
                    "task_id": literal_string(keyword(node, "task_id")) or "trigger",
                    "target": literal_string(keyword(node, "trigger_dag_id")) or "unknown",
                    "wait_for_completion": literal_bool(keyword(node, "wait_for_completion")),
                    "reset_dag_run": literal_bool(keyword(node, "reset_dag_run")),
                    "trigger_rule": trigger_rule_label(keyword(node, "trigger_rule")),
                }
            )
    if schedule == "unknown" and "SCHEDULE" in metadata_nodes:
        schedule = schedule_label(metadata_nodes["SCHEDULE"])
    if not tags and isinstance(metadata_nodes.get("TAGS"), ast.List):
        tags = [
            item.value
            for item in metadata_nodes["TAGS"].elts
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        ]
    if not triggers and "TRIGGER_DAG_ID" in constants:
        wait_for_completion = literal_bool(
            metadata_nodes.get("TRIGGER_WAIT_FOR_COMPLETION")
        )
        triggers.append(
            {
                "task_id": constants.get("TRIGGER_TASK_ID", "trigger"),
                "target": constants["TRIGGER_DAG_ID"],
                "wait_for_completion": (
                    True if wait_for_completion is None else wait_for_completion
                ),
                "reset_dag_run": True,
                "trigger_rule": "all_success",
            }
        )
    return {
        "dag_id": dag_id,
        "file": str(path.relative_to(ROOT)).replace("\\", "/"),
        "schedule": schedule,
        "tags": tags,
        "triggers": triggers,
    }


def trigger_condition(source: str, target: str, trigger: dict[str, Any]) -> str:
    """Describe cross-DAG trigger conditions for generated docs."""
    trigger_rule = str(trigger.get("trigger_rule") or "all_success")
    wait = trigger.get("wait_for_completion")
    parts: list[str] = []
    if trigger.get("condition"):
        parts.append(trigger["condition"])
    elif trigger_rule != "all_success":
        parts.append(f"trigger_rule={trigger_rule}")
    else:
        parts.append("upstream success")
    if wait is True:
        parts.append("waits for completion")
    elif wait is False:
        parts.append("does not wait")
    return "; ".join(parts)


def dag_short_label(dag_id: str) -> str:
    """Return a compact DAG label for Mermaid nodes."""
    label = dag_id.removeprefix("ampere__")
    return mermaid_text(label.replace("__", "<br/>"))


def write_airflow_dag_orchestration() -> None:
    """Generate Airflow DAG dependency documentation and Mermaid flowchart."""
    dag_files = sorted(path for path in DAGS_DIR.glob("ampere__*.py") if path.is_file())
    dags = [parse_airflow_dag_file(path) for path in dag_files]
    dag_by_id = {dag["dag_id"]: dag for dag in dags}

    pipeline = load_yaml(DATAFLOW_PATH)["ampere_pipeline"]
    for dag_id in pipeline["manual_rebuilds"]:
        dag_by_id[dag_id]["schedule"] = "manual"
    for source, edge in pipeline["daily_handoffs"].items():
        target = edge["target"]
        dag_by_id[source]["triggers"].append({
            "task_id": f"trigger__{target.split('__')[1]}__daily",
            "target": target,
            "condition": edge["condition"],
            "wait_for_completion": False,
        })
        dag_by_id[target]["schedule"] = "upstream or manual"
    for dag in dags:
        if dag["dag_id"] in pipeline["manual_rebuilds"] or dag["schedule"] == "upstream or manual":
            _, layer, system, mode = dag["dag_id"].split("__")
            dag["tags"] = ["generation:v2", "format:iceberg", f"layer:{layer}", f"system:{system}", f"mode:{mode}"]

    lines = [
        "flowchart TD",
        '    START(["Scheduled daily start<br/>04:15"])',
    ]
    for dag in dags:
        schedule = mermaid_text(dag["schedule"])
        label = f"{dag_short_label(dag['dag_id'])}<br/>schedule: {schedule}"
        lines.append(f'    {node_id(dag["dag_id"], "D")}["{label}"]')
    lines.append("")
    daily_id = "ampere__pre_raw__generators__daily"
    if daily_id in dag_by_id:
        lines.append(f"    START --> {node_id(daily_id, 'D')}")
    lines.append(f"    START -. after cutover .-> {node_id('ampere__source__generators__daily', 'D')}")
    for dag in dags:
        source_id = dag["dag_id"]
        for trigger in dag["triggers"]:
            target = str(trigger["target"])
            label = mermaid_text(trigger_condition(source_id, target, trigger))
            lines.append(
                f'    {node_id(source_id, "D")} -->|"{label}"| {node_id(target, "D")}'
            )

    lines.extend(
        [
            "",
            f'    {node_id("ampere__pre_raw__generators__init", "D")}:::manual',
            f'    {node_id("ampere__iceberg__catalog__init", "D")}:::manual',
            f'    {node_id("ampere__iceberg__bronze__raw_to_iceberg__full_rebuild", "D")}:::manual',
            f'    {node_id("ampere__iceberg__silver__dbt_duckdb__full_rebuild", "D")}:::manual',
            f'    {node_id("ampere__iceberg__gold__dbt_duckdb__full_rebuild", "D")}:::manual',
            "    classDef manual fill:#dbeafe,stroke:#2563eb,color:#111827,stroke-dasharray: 4 3",
        ]
    )
    mermaid = "\n".join(lines) + "\n"
    write_text(DIAGRAMS_DIR / "airflow_dags.mmd", mermaid)

    md_lines = [
        "# Airflow DAG orchestration",
        "",
        "Generated from the DAG definitions and `docs/dataflow/dataflow.yml`. The diagram shows configured handoffs independent of live pause state.",
        "",
        "Keep the parallel generator paused during manual testing. Run each full rebuild separately in Bronze, Silver, Gold order. Daily runs stop at Gold until Curie cutover.",
        "",
        "```mermaid",
        mermaid.rstrip(),
        "```",
        "",
        "## DAG Inventory",
        "",
        "| DAG | Schedule | Tags | Source file |",
        "|---|---|---|---|",
    ]
    for dag in sorted(dags, key=lambda item: item["dag_id"]):
        md_lines.append(
            f"| `{markdown_escape(dag['dag_id'])}` | {markdown_escape(dag['schedule'])} | "
            f"{markdown_escape(', '.join(dag['tags']) or '-')} | `{markdown_escape(dag['file'])}` |"
        )

    md_lines.extend(
        [
            "",
            "## Cross-DAG Triggers",
            "",
            "| Source DAG | Target DAG | Task | Condition |",
            "|---|---|---|---|",
        ]
    )
    for dag in sorted(dags, key=lambda item: item["dag_id"]):
        for trigger in dag["triggers"]:
            condition = trigger_condition(dag["dag_id"], str(trigger["target"]), trigger)
            md_lines.append(
                f"| `{markdown_escape(dag['dag_id'])}` | `{markdown_escape(str(trigger['target']))}` | "
                f"`{markdown_escape(str(trigger['task_id']))}` | {markdown_escape(condition)} |"
            )
    write_text(GENERATED_DIR / "airflow_dag_orchestration.md", "\n".join(md_lines) + "\n")


def write_text(path: Path, content: str) -> None:
    """Write generated UTF-8 text after ensuring the parent directory exists."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def main() -> None:
    """Generate deterministic repository-level dataflow documentation artifacts."""
    config = load_yaml(DATAFLOW_PATH)
    validate_dataflow(config)
    write_project_dataflow(config)
    write_layer_responsibilities(config)
    write_table_groups()
    write_airflow_dag_orchestration()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"generate_dataflow_docs failed: {exc}", file=sys.stderr)
        raise
