"""Проверки качества данных на Great Expectations 1.x; правила читаются из YAML."""
import logging
from pathlib import Path

import pandas as pd
import yaml
import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.checkpoint import UpdateDataDocsAction

from etl.config import CONFIG_PATH, env
from etl.logging_setup import get_logger

log = get_logger(__name__)
# Правила лежат рядом с pipeline.yaml (config/quality_rules.yaml); путь можно
# переопределить переменной окружения QUALITY_RULES.
RULES_PATH = Path(env("QUALITY_RULES", str(CONFIG_PATH.parent / "quality_rules.yaml")))
# Корень проекта Great Expectations: внутри него лежит каталог gx (контекст,
# наборы ожиданий, отчёты Data Docs). В контейнере /opt/airflow/gx — том ./gx.
GX_PROJECT_ROOT = Path(env("GX_PROJECT_ROOT", "/opt/airflow"))


class DataQualityError(RuntimeError):
    pass


def _expectation(rule: dict, refs: dict[str, pd.DataFrame]):
    meta, t, col = {"severity": rule["severity"]}, rule["type"], rule.get("column")
    if t == "not_null":
        return gxe.ExpectColumnValuesToNotBeNull(column=col, meta=meta)
    if t == "unique":
        return gxe.ExpectColumnValuesToBeUnique(column=col, meta=meta)
    if t == "unique_compound":
        return gxe.ExpectCompoundColumnsToBeUnique(column_list=rule["columns"], meta=meta)
    if t == "between":
        return gxe.ExpectColumnValuesToBeBetween(
            column=col, min_value=rule.get("min"), max_value=rule.get("max"),
            strict_min=rule.get("strict_min", False), meta=meta)
    if t == "in_set":
        return gxe.ExpectColumnValuesToBeInSet(column=col, value_set=rule["values"], meta=meta)
    if t == "in_set_ref":                       # ссылочная целостность между наборами данных
        ref_name, ref_col = rule["ref"].split(".")
        return gxe.ExpectColumnValuesToBeInSet(
            column=col, value_set=refs[ref_name][ref_col].dropna().unique().tolist(), meta=meta)
    raise ValueError(f"Неизвестный тип правила: {t}")


def validate(layer: str, name: str, df: pd.DataFrame, refs: dict | None = None) -> dict:
    """Проверяет набор данных; при критическом нарушении поднимает DataQualityError."""
    rules = yaml.safe_load(RULES_PATH.read_text(encoding="utf-8"))[layer][name]
    context = gx.get_context(mode="file", project_root_dir=GX_PROJECT_ROOT)
    source = context.data_sources.add_or_update_pandas(name=layer)
    try:
        asset = source.get_asset(name)
    except LookupError:
        asset = source.add_dataframe_asset(name=name)
    try:
        batch_def = asset.get_batch_definition("whole")
    except Exception:
        batch_def = asset.add_batch_definition_whole_dataframe("whole")

    suite = context.suites.add_or_update(gx.ExpectationSuite(
        name=f"{layer}.{name}", expectations=[_expectation(r, refs or {}) for r in rules]))
    definition = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(name=f"{layer}.{name}", data=batch_def, suite=suite))
    checkpoint = context.checkpoints.add_or_update(gx.Checkpoint(
        name=f"{layer}.{name}", validation_definitions=[definition],
        actions=[UpdateDataDocsAction(name="update_data_docs")]))
    result = checkpoint.run(batch_parameters={"dataframe": df})

    results = [r for vr in result.run_results.values() for r in vr.results]
    failed = [r for r in results if not r.success]
    critical = [r for r in failed
                if r.expectation_config.meta.get("severity") == "critical"]
    for r in failed:
        level = logging.ERROR if r in critical else logging.WARNING
        log.log(level, "Нарушено правило %s.%s: %s %s", layer, name,
                r.expectation_config.type, r.expectation_config.kwargs)
    summary = {"dataset": name, "rules": len(rules),
               "failed": len(failed), "critical": len(critical)}
    log.info("Проверка %s.%s: %s", layer, name, summary)
    if critical:
        raise DataQualityError(
            f"{layer}.{name}: критических нарушений {len(critical)}")
    return summary
