"""deploy/agents/mode_profiles 的出参骨架必须贴住编排层契约。"""

import json
import sys
from pathlib import Path

import jsonschema
import pytest

AGENT_DIR = Path(__file__).resolve().parents[1] / "deploy" / "agents"
sys.path.insert(0, str(AGENT_DIR))

from mode_profiles import MODE_SPECS, extract_json, project_task_detail  # noqa: E402

CONTRACTS = (
    Path(__file__).resolve().parents[2]
    / "iqe-agent-orchestrator-develop"
    / "orchestrator"
    / "src"
    / "iqe_orchestrator"
    / "common"
    / "data"
    / "schemas"
    / "stage-contracts.json"
)

needs_contracts = pytest.mark.skipif(
    not CONTRACTS.is_file(), reason="编排层源码不在同级目录，跳过契约校验"
)

#: 编排层 s2_full 的节点超时（秒）；运行端预算必须比它小，才能在判超时前回执
NODE_TIMEOUTS = {
    "monitor.scan": 30,
    "triage.classify": 30,
    "reviewer.gate1": 20,
    "remediation.fix": 60,
    "reproduction.evidence": 60,
    "reproduction.verify": 60,
    "reviewer.gate2": 20,
    "regression.check": 30,
    "regression.bisect": 90,
    "ticketing.create": 20,
    "reviewer.gate3": 20,
    "reporting.subtask": 30,
}

BASE = {
    "task_id": "task-demo",
    "job": "rocm-smoke",
    "build": 42,
    "source": "jenkins",
    "signal": "error",
    "signature": "driver:amdgpu-ci:ring timeout",
    "rca": "driver",
    "component": "amdgpu",
    "path": "external",
    "confidence": 0.8,
    "evidence_count": 3,
    "loop_seq": 1,
    "key_frames": ["ring timeout on gfx1100"],
    "log_excerpt": "dmesg: ring timeout\nboot ok",
    "context": {"component": "amdgpu", "failed_stage": "boot"},
}

REPRODUCTION = {
    "mode": "evidence",
    "reproducible": "yes",
    "attempts": 2,
    "steps_summary": ["按失败配置重跑"],
    "matrix": [],
    "failing_tests": ["smoke_boot"],
    "passing_tests": [],
    "fix_verified": None,
    "new_evidence": [{"kind": "log", "note": "同样报 ring timeout"}],
}

REGRESSION = {
    "is_regression": True,
    "baseline": "v6.10",
    "change_window": "2026-12-01..2026-12-05",
    "guilty_patch": {"commit": "abc1234", "confidence": 0.7},
}

TICKET = {
    "ticket_status": "created",
    "external_key": "OST-1234",
    "assignee_team": "OS-Driver",
    "priority": "P1",
    "sections": [
        {"key": "rca", "title": "rca", "content": "驱动回归"},
        {"key": "repro", "title": "repro", "content": "换装 v6.10 不再复现"},
        {"key": "evidence", "title": "evidence", "content": "日志 + 二分"},
    ],
}


def business_for(mode_key: str) -> dict:
    data = dict(BASE)
    if mode_key == "triage.classify":
        data.pop("rca")
        data.pop("path")
    if mode_key in ("reproduction.verify", "reviewer.gate2"):
        data["remediation"] = {
            "fixed": True,
            "change_type": "script",
            "diff_summary": "回退阈值",
        }
        data["reproduction"] = REPRODUCTION
    if mode_key == "regression.check":
        data["reproduction"] = REPRODUCTION
    if mode_key == "regression.bisect":
        data["reproduction"] = REPRODUCTION
        data["baseline"] = "v6.10"
        data["change_window"] = "2026-12-01..2026-12-05"
    if mode_key == "ticketing.create":
        data["reproduction"] = REPRODUCTION
        data["regression"] = REGRESSION
    if mode_key == "reviewer.gate3":
        data["reproduction"] = REPRODUCTION
        data["regression"] = REGRESSION
        data["ticketing"] = TICKET
    if mode_key == "reporting.subtask":
        return {"task_id": "task-demo", "day": "2026-12-10"}
    return data


def contract_schema(stage: str, mode: str) -> dict:
    doc = json.loads(CONTRACTS.read_text(encoding="utf-8"))
    stage_out = doc["stages"][stage]["output"]
    detail = ((doc.get("modes_detail") or {}).get(stage) or {}).get(mode) or {}
    mode_out = detail.get("output") or {}
    props = dict(stage_out.get("properties") or {})
    props.update(mode_out.get("properties") or {})
    return {
        "$defs": doc["$defs"],
        "type": "object",
        "properties": props,
        "required": list(
            dict.fromkeys([*(stage_out.get("required") or []), *(mode_out.get("required") or [])])
        ),
    }


def test_registry_covers_all_modes_and_budgets():
    assert set(MODE_SPECS) == set(NODE_TIMEOUTS)
    for key, spec in MODE_SPECS.items():
        assert spec.mode_key == key
        assert key == f"{spec.stage}.{spec.mode}"
        assert spec.timeout_s < NODE_TIMEOUTS[key], f"{key} 预算必须小于节点超时"


@needs_contracts
@pytest.mark.parametrize("mode_key", sorted(MODE_SPECS))
def test_fallback_output_satisfies_contract(mode_key):
    """模型一个字段都不给时，兜底出参仍要过 stage-contracts。"""
    spec = MODE_SPECS[mode_key]
    data = business_for(mode_key)
    aux = project_task_detail(
        {
            "task": {"task_id": "task-demo", "job": "rocm-smoke", "status": "done"},
            "trace": [{"stage": "triage", "mode": "classify", "status": "done"}],
            "reviews": [{"verdict": "approve"}],
        }
    )
    output = spec.output(data, None, aux)
    jsonschema.validate(output, contract_schema(spec.stage, spec.mode))


def test_triage_falls_back_to_signature_family():
    spec = MODE_SPECS["triage.classify"]
    output = spec.output(business_for("triage.classify"), None, None)
    assert output["rca"] == "driver"
    assert output["path"] == "external"
    assert output["evidence"]
    assert any("ring timeout" in frame for frame in output["key_frames"])


def test_triage_internal_component_routes_internal():
    data = dict(BASE, **{"rca": None, "path": None})
    data["context"] = {"component": "ci-infra"}
    data["signature"] = "infrastructure:ci-infra:apt timeout"
    output = MODE_SPECS["triage.classify"].output(data, None, None)
    assert output["path"] == "internal"


def test_gate1_decision_follows_path():
    spec = MODE_SPECS["reviewer.gate1"]
    internal = spec.output(dict(BASE, path="internal"), None, None)
    assert (internal["verdict"], internal["decision"]) == ("approve", "internal")
    external = spec.output(dict(BASE, path="external"), None, None)
    assert (external["verdict"], external["decision"]) == ("approve", "external")
    rejected = spec.output(dict(BASE), {"verdict": "reject"}, None)
    assert (rejected["verdict"], rejected["decision"]) == ("reject", "none")


def test_gate1_rework_maps_to_needs_info():
    # s2_full 的 g1 没有 rework 转移，模型给出 rework 时必须归一为 needs_info
    spec = MODE_SPECS["reviewer.gate1"]
    out = spec.output(
        dict(BASE, path="external"), {"verdict": "rework", "reason_code": "wrong_path"}, None
    )
    assert out["verdict"] == "needs_info"
    assert out["decision"] == "none"
    assert out["reason_code"] == "wrong_path"
    assert out["requested_info"]


def test_gate2_needs_fixed_and_verified():
    spec = MODE_SPECS["reviewer.gate2"]
    ok_data = business_for("reviewer.gate2")
    ok_data["reproduction"] = dict(REPRODUCTION, reproducible="no", fix_verified=True)
    assert spec.output(ok_data, None, None)["verdict"] == "approve"

    bad_data = business_for("reviewer.gate2")
    bad_data["remediation"] = dict(bad_data["remediation"], fixed=False)
    bad_data["reproduction"] = dict(REPRODUCTION, fix_verified=False)
    out = spec.output(bad_data, None, None)
    assert out["verdict"] == "rework"
    assert out["reason_code"] == "fix_not_verified"


def test_verify_fix_verified_follows_remediation():
    # 纸面演练语义：模型自述未验证也以 remediation.fixed 为准，避免 gate2 循环
    spec = MODE_SPECS["reproduction.verify"]
    out = spec.output(business_for("reproduction.verify"), {"fix_verified": False}, None)
    assert out["fix_verified"] is True
    bad = dict(business_for("reproduction.verify"), remediation={"fixed": False})
    assert spec.output(bad, None, None)["fix_verified"] is False


def test_ticketing_output_roundtrip_through_gate3():
    ticket = MODE_SPECS["ticketing.create"].output(business_for("ticketing.create"), None, None)
    assert ticket["ticket_status"] == "created"
    assert ticket["external_key"].startswith("OST-")
    keys = {row["key"] for row in ticket["sections"]}
    assert {"rca", "repro", "evidence"} <= keys

    gate_data = dict(business_for("reviewer.gate3"), ticketing=ticket)
    assert MODE_SPECS["reviewer.gate3"].output(gate_data, None, None)["verdict"] == "approve"

    missing = dict(ticket, sections=[row for row in ticket["sections"] if row["key"] != "repro"])
    gate_data["ticketing"] = missing
    out = MODE_SPECS["reviewer.gate3"].output(gate_data, None, None)
    assert out["verdict"] == "needs_info"
    assert out["reason_code"] == "missing_ticket_sections"


def test_regression_check_follows_reproduction():
    spec = MODE_SPECS["regression.check"]
    yes = spec.output(dict(BASE, reproduction=REPRODUCTION), None, None)
    assert yes["is_regression"] is True
    no = spec.output(dict(BASE, reproduction=dict(REPRODUCTION, reproducible="no")), None, None)
    assert no["is_regression"] is False


def test_bisect_guilty_patch_sanitized():
    spec = MODE_SPECS["regression.bisect"]
    out = spec.output(
        business_for("regression.bisect"),
        {"guilty_patch": {"commit": " deadbeef ", "confidence": 7}},
        None,
    )
    assert out["guilty_patch"]["commit"] == "deadbeef"
    assert out["guilty_patch"]["confidence"] == 1.0
    assert out["bisected"] is True


def test_reporting_falls_back_without_model_output():
    spec = MODE_SPECS["reporting.subtask"]
    aux = project_task_detail(
        {
            "task": {"task_id": "task-demo", "job": "rocm-smoke", "status": "done"},
            "trace": [
                {"stage": "triage", "mode": "classify", "status": "done", "duration_ms": 900},
                {"stage": "reviewer", "mode": "gate1", "status": "failed", "duration_ms": 300},
            ],
        }
    )
    out = spec.output({"task_id": "task-demo", "day": "2026-12-10"}, None, aux)
    assert out["metrics"] == {"stages": 2, "ok": 1, "failed": 1, "trace_events": 2}
    assert "## 时间线" in out["report_md"]
    assert out["kb_writes"]


def test_extract_json_tolerates_fences():
    assert extract_json('前言\n```json\n{"rca": "test"}\n```\n结语') == {"rca": "test"}
    assert extract_json("没有 JSON") is None


def test_project_task_detail_clips_long_rows():
    detail = {
        "task": {"task_id": "task-demo", "password": "leak"},
        "trace": [{"stage": "triage", "secret": "x"}] * 40,
        "reviews": [{"id": i} for i in range(20)],
    }
    out = project_task_detail(detail)
    assert "password" not in out["task"]
    assert len(out["trace"]) == 24
    assert "secret" not in out["trace"][0]
    assert len(out["reviews"]) == 8
    assert project_task_detail(None) is None
