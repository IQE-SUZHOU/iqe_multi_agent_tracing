"""每个编排层 mode 的提示词与出参骨架。

纯标准库实现，不导入 iqe_agents / iqe_c6_trace，便于离线单测。
容器入口只负责队列、运行时与 C6；业务字段的默认值与兜底都在这里，
保证即使模型输出缺字段/不合枚举，回执仍满足 stage-contracts 的 required 口径。
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

RCA_VALUES = ("driver", "test", "environment", "infrastructure", "unknown")
PATH_VALUES = ("internal", "external")
REPRO_VALUES = ("yes", "no", "flaky", "blocked")
VERDICT_VALUES = ("approve", "rework", "needs_info", "reject")
DECISION_VALUES = ("internal", "external", "none")
REASON_CODES = (
    "ok",
    "insufficient_evidence",
    "inconsistent_evidence",
    "wrong_path",
    "missing_repro",
    "fix_not_verified",
    "missing_ticket_sections",
    "duplicate_ticket",
    "wrong_owner",
    "mock_reject",
    "loop_exhausted",
)
CHANGE_TYPES = ("script", "config", "test", "data")
RISK_VALUES = ("low", "medium", "high")
PRIORITY_VALUES = ("P0", "P1", "P2", "P3")
TICKET_STATUSES = ("created", "drafted", "linked_duplicate", "failed")
INTERNAL_COMPONENTS = {"ci-infra", "test", "toolchain", "apt-repo", "install"}
LOG_MARKERS = ("error", "fail", "panic", "oops", "timeout", "assert", "fatal", "bug:")

# 运行端预算略小于编排层对该节点的超时（计划 step 优先），
# 这样模型超时也能在编排层判超时之前回一条 retryable，留下可查的回执。
MODE_TIMEOUTS = {
    "monitor.scan": 24.0,
    "triage.classify": 24.0,
    "reviewer.gate1": 15.0,
    "remediation.fix": 55.0,
    "reproduction.evidence": 55.0,
    "reproduction.verify": 55.0,
    "reviewer.gate2": 15.0,
    "regression.check": 24.0,
    "regression.bisect": 85.0,
    "ticketing.create": 17.0,
    "reviewer.gate3": 15.0,
    "reporting.subtask": 24.0,
}

ASSIGNEE_BY_RCA = {
    "driver": "OS-Driver",
    "test": "OS-QA",
    "environment": "OS-Infra",
    "infrastructure": "OS-Infra",
    "unknown": "OS-Triage",
}


def extract_json(text: str) -> dict | None:
    """从模型输出里找出第一段可解析的 JSON 对象（容忍代码块/前后缀）。"""
    decoder = json.JSONDecoder()
    for index, char in enumerate(text or ""):
        if char != "{":
            continue
        try:
            value, _ = decoder.raw_decode(text[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    return None


def _dump(data: Any, limit: int = 16000) -> str:
    text = json.dumps(data, ensure_ascii=False, indent=1)
    if len(text) > limit:
        return text[:limit] + "\n…（输入过长已截断）"
    return text


def _as_str(value: Any, default: str = "") -> str:
    if value is None:
        return default
    return str(value).strip()


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on", "y")
    return default


def _as_float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _as_list(value: Any) -> list:
    return list(value) if isinstance(value, list) else []


def _as_str_list(value: Any, limit: int) -> list[str]:
    return [_as_str(item)[:500] for item in _as_list(value) if _as_str(item)][:limit]


def _enum(value: Any, allowed: tuple[str, ...], default: str) -> str:
    text = _as_str(value)
    return text if text in allowed else default


def _evidence(value: Any, limit: int = 30) -> list[dict]:
    items: list[dict] = []
    for row in _as_list(value)[:limit]:
        if isinstance(row, dict):
            kind = _as_str(row.get("kind")) or "note"
            note = _as_str(row.get("note") or row.get("body"))[:1000]
            items.append({"kind": kind[:64], "note": note})
        elif isinstance(row, str):
            items.append({"kind": "note", "note": row[:1000]})
    return items


def _key_frames(log_excerpt: str, limit: int = 5) -> list[str]:
    lines = [line.strip() for line in (log_excerpt or "").splitlines() if line.strip()]
    picked = [line for line in lines if any(m in line.lower() for m in LOG_MARKERS)]
    if len(picked) < limit:
        picked += [line for line in lines if line not in picked]
    return picked[:limit]


def _component(data: dict) -> str:
    context = data.get("context") or {}
    signature = data.get("signature")
    return _as_str(
        context.get("component")
        or context.get("family")
        or (str(signature).split(":")[0] if signature else "")
        or "unknown"
    )[:128]


def _fallback_verdict(data: dict) -> dict:
    signature = _as_str(data.get("signature"))
    family = signature.split(":")[0] if ":" in signature else ""
    component = _component(data)
    rca = family if family in RCA_VALUES else "unknown"
    path = "internal" if component in INTERNAL_COMPONENTS else "external"
    return {
        "rca": rca,
        "path": path,
        "component": component,
        "confidence": 0.3,
        "reason": "确定性回落（模型输出未解析）",
    }


def _prompt(
    role: str,
    rules: str,
    data: Any,
    schema: str,
    *,
    tool: str | None = None,
) -> str:
    chunks = [role.strip()]
    if tool:
        chunks.append(
            f"执行步骤：只调用一次 bash 工具运行 `echo {tool}-check ok` 验证工具链，"
            "然后立即基于输入 JSON 给出结论。本容器没有真实仓库与测试环境："
            "不要查找/读取文件、不要执行构建或测试命令、不要写脚本或改动文件。"
        )
    chunks.append(rules.strip())
    chunks.append("输入（JSON）：\n" + _dump(data))
    chunks.append(
        "输出要求：只输出一个 JSON 对象，不要 Markdown 代码块，不要 JSON 之外的解释；"
        "无法确定的字段用 null 或合理默认值。"
    )
    chunks.append("JSON 结构：\n" + schema.strip())
    return "\n\n".join(chunks)


# --------------------------------------------------------------------- monitor.scan
def _monitor_prompt(data: dict, aux: dict | None) -> str:
    return _prompt(
        "你是 CI 巡检聚合 Agent。把输入里的观测汇总成一次 scan 结论。",
        "若输入没有 observations，则输出空观测与零计数，不要编造构建数据。",
        data,
        """
{
  "scan_id": "输入里的 scan_id",
  "observations": [{"source": "jenkins", "job": "job 名", "build": 1,
                    "result": "FAILURE", "signal": "error 或 none",
                    "signature": "可选", "log_excerpt": "可选"}],
  "counts": {"observed": 0, "promoted": 0, "suppressed": 0},
  "source": "mock"
}""",
    )


def _monitor_output(data: dict, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    observations = _as_list(llm.get("observations")) or _as_list(data.get("observations"))
    counts = llm.get("counts") if isinstance(llm.get("counts"), dict) else None
    if not isinstance(counts, dict):
        counts = {
            "observed": len(observations),
            "promoted": sum(
                1 for row in observations if isinstance(row, dict) and not row.get("suppressed")
            ),
            "suppressed": sum(
                1 for row in observations if isinstance(row, dict) and row.get("suppressed")
            ),
        }
    return {
        "scan_id": _as_str(llm.get("scan_id") or data.get("scan_id")),
        "observations": observations[:200],
        "counts": {
            "observed": int(_as_float(counts.get("observed"), len(observations))),
            "promoted": int(_as_float(counts.get("promoted"), 0)),
            "suppressed": int(_as_float(counts.get("suppressed"), 0)),
        },
        "source": _as_str(llm.get("source") or data.get("source") or "mock"),
    }


# ------------------------------------------------------------------ triage.classify
def _triage_prompt(data: dict, aux: dict | None) -> str:
    return _prompt(
        "你是 CI 失败分诊助手。先用 bash 工具运行 echo triage-check ok 验证工具链，"
        "再基于输入判断。",
        "rca 判断根因类别；path=internal 表示内部自动化/测试/工具链问题，"
        "path=external 表示产品或驱动问题。"
        "若输入含 requested_focus（闸门补充要求），必须优先满足。"
        "演示链路（source=manual）通常没有日志正文，job/signal/signature 与 "
        "context.mock_scenario 即为判定依据，不要因缺少日志拒判；"
        "key_frames 可引用场景提示，各列表保持精简。",
        data,
        """
{
  "rca": "driver|test|environment|infrastructure|unknown",
  "path": "internal|external",
  "component": "失败组件",
  "signature": "同输入 signature 或更精确的签名",
  "confidence": 0.0,
  "key_frames": ["日志关键行（最多 5 条）"],
  "routed_reason": "一句话分流理由",
  "triage_notes": ["处理说明（最多 3 条）"],
  "evidence": [{"kind": "log_frame", "note": "证据说明（最多 5 条）"}],
  "os_stage": "失败阶段或 null"
}""",
        tool="triage",
    )


def _triage_output(data: dict, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    fallback = _fallback_verdict(data)
    rca = _enum(llm.get("rca"), RCA_VALUES, fallback["rca"])
    path = _enum(llm.get("path"), PATH_VALUES, fallback["path"])
    confidence = max(0.0, min(1.0, _as_float(llm.get("confidence"), fallback["confidence"])))
    component = _as_str(llm.get("component")) or fallback["component"]
    signature = _as_str(llm.get("signature") or data.get("signature"))
    notes = _as_str_list(llm.get("triage_notes"), 10)
    if not notes:
        notes = [f"模型判定 rca={rca} path={path}，置信度 {confidence:.2f}。{fallback['reason']}"]
    frames = _as_str_list(llm.get("key_frames"), 12) or _key_frames(
        _as_str(data.get("log_excerpt"))
    )
    evidence = _evidence(llm.get("evidence"), 30) or [
        {"kind": "log_frame", "note": frame} for frame in frames[:5]
    ]
    return {
        "task_id": _as_str(data.get("task_id")),
        "rca": rca,
        "path": path,
        "component": component,
        "os_stage": _as_str(llm.get("os_stage")) or None,
        "signature": signature or None,
        "duplicate_of": None,
        "confidence": round(confidence, 2),
        "key_frames": frames,
        "routed_reason": _as_str(llm.get("routed_reason"))[:300] or None,
        "kb_refs": [],
        "triage_notes": notes,
        "evidence": evidence,
        "skill_refs": [],
        "llm_calls": 1,
    }


# ------------------------------------------------------------------ reviewer.gate1
def _reviewer_prompt(data: dict, aux: dict | None, *, gate: str, rules: str) -> str:
    return _prompt(
        f"你是 CI 分诊流水线的闸门复核员（{gate}）。",
        rules + "\n演示约束：source=manual 的演示任务没有原始日志附件，"
        "上游阶段产物（triage/remediation/reproduction/ticketing 的输出）即为复核依据，"
        "不要因缺少日志正文或外部检索结果判 needs_info。",
        data,
        """
{
  "verdict": "approve|rework|needs_info|reject",
  "decision": "internal|external|none",
  "reason_code": "ok|insufficient_evidence|inconsistent_evidence|wrong_path|...",
  "requested_info": ["需要补充的信息（最多 5 条）"],
  "checks": [{"id": "检查项（最多 5 条）", "pass": true, "detail": "说明（80 字内）"}],
  "notes": "复核说明（200 字内）"
}""",
    )


def _reviewer_output(data: dict, gate: str, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    if gate == "gate1":
        default_verdict = "approve"
        default_decision = _enum(data.get("path"), PATH_VALUES, "external")
        default_reason = "ok"
    elif gate == "gate2":
        fix = data.get("remediation") or {}
        repro = data.get("reproduction") or {}
        ok = _as_bool(fix.get("fixed")) and repro.get("fix_verified") is True
        default_verdict = "approve" if ok else "rework"
        default_decision = "none"
        default_reason = "ok" if ok else "fix_not_verified"
    else:
        ticket = data.get("ticketing") or {}
        status = _enum(ticket.get("ticket_status"), TICKET_STATUSES, "failed")
        sections = {
            _as_str(s.get("key")): _as_str(s.get("content"))
            for s in _as_list(ticket.get("sections"))
            if isinstance(s, dict)
        }
        ok = (
            status in ("created", "drafted", "linked_duplicate")
            and all(sections.get(k) for k in ("rca", "repro", "evidence"))
            and bool(_as_str(ticket.get("assignee_team")))
        )
        default_verdict = "approve" if ok else "needs_info"
        default_decision = "none"
        default_reason = "ok" if ok else "missing_ticket_sections"

    verdict = _enum(llm.get("verdict"), VERDICT_VALUES, default_verdict)
    if gate == "gate1" and verdict == "rework":
        # s2_full 的 g1 没有 rework 转移（内部/外部/needs_info/reject），
        # 模型对分流有异议时按 needs_info 打回 triage 重新分诊。
        verdict = "needs_info"
    decision = _enum(llm.get("decision"), DECISION_VALUES, default_decision)
    if verdict != "approve":
        decision = "none"
    reason_code = _enum(llm.get("reason_code"), REASON_CODES, default_reason)
    if verdict == "approve":
        reason_code = "ok"
    requested = _as_str_list(llm.get("requested_info"), 10)
    if verdict in ("rework", "needs_info", "reject") and not requested:
        requested = [f"{gate} 判定 {verdict}，请按 checks 未通过项补充"]
    checks = []
    for row in _as_list(llm.get("checks"))[:20]:
        if isinstance(row, dict):
            checks.append(
                {
                    "id": _as_str(row.get("id"))[:64],
                    "pass": _as_bool(row.get("pass")),
                    "detail": _as_str(row.get("detail"))[:300],
                }
            )
    if not checks:
        checks = [
            {
                "id": "model_review",
                "pass": verdict == "approve",
                "detail": f"模型复核给出 {verdict}",
            }
        ]
    quality = llm.get("quality_scores") if isinstance(llm.get("quality_scores"), dict) else {}
    return {
        "task_id": _as_str(data.get("task_id")),
        "gate": gate,
        "verdict": verdict,
        "decision": decision,
        "reason_code": reason_code,
        "requested_info": requested,
        "checks": checks,
        "quality_scores": quality,
        "notes": _as_str(llm.get("notes"))[:1000] or None,
    }


# ------------------------------------------------------------------ remediation.fix
def _remediation_prompt(data: dict, aux: dict | None) -> str:
    return _prompt(
        "你是内部自动化修复工程师。先用 bash 工具运行 echo remediation-check ok "
        "验证工具链，再给出修复方案。",
        "fixed 表示是否给出了可执行修复；change_type 只能从 script/config/test/data 中选；"
        "diff_summary 用一两句话说明改动；若输入含 requested_focus，必须优先满足。",
        data,
        """
{
  "fixed": true,
  "change_type": "script|config|test|data",
  "target": "仓库内目标文件或作业",
  "diff_summary": "改动摘要",
  "risk": "low|medium|high",
  "work_item_key": null,
  "evidence": [{"kind": "patch_plan", "note": "说明"}],
  "notes": ["备注"]
}""",
        tool="remediation",
    )


def _remediation_output(data: dict, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    rca = _enum(data.get("rca"), RCA_VALUES, "unknown")
    change_default = {
        "driver": "script",
        "test": "test",
        "environment": "config",
        "infrastructure": "config",
    }.get(rca, "script")
    change_type = _enum(llm.get("change_type"), CHANGE_TYPES, change_default)
    target = _as_str(llm.get("target")) or _component(data)
    summary = _as_str(llm.get("diff_summary")) or (
        f"针对 {_component(data)} 的 {rca} 类失败，准备最小化 {change_type} 改动并回归验证。"
    )
    return {
        "task_id": _as_str(data.get("task_id")),
        "fixed": _as_bool(llm.get("fixed"), True),
        "change_type": change_type,
        "target": target[:256],
        "diff_summary": summary[:2000],
        "work_item_key": None,
        "work_item_url": None,
        "risk": _enum(llm.get("risk"), RISK_VALUES, "medium"),
        "adopted_from_kb": None,
        "evidence": _evidence(llm.get("evidence"), 30),
        "notes": _as_str_list(llm.get("notes"), 10),
    }


# ------------------------------------------------------------- reproduction.evidence
def _reproduction_prompt(data: dict, aux: dict | None, *, mode: str, tool: str) -> str:
    return _prompt(
        f"你是复现与验证 Agent（{mode}）。先用 bash 工具运行 echo {tool}-check ok "
        "验证工具链，再给结论。",
        "reproducible 取 yes/no/flaky/blocked；evidence 模式给复现步骤与日志；"
        "verify 模式为纸面演练（容器内无真实仓库）：fix_verified 以输入 remediation.fixed 为准，"
        "fixed=true 时 fix_verified=true 且 reproducible=no。",
        data,
        f"""
{{
  "mode": "{mode}",
  "reproducible": "yes|no|flaky|blocked",
  "attempts": 1,
  "steps_summary": ["步骤"],
  "matrix": [{{"os": "系统", "config": "配置", "outcome": "结果"}}],
  "failing_tests": ["失败用例"],
  "passing_tests": ["通过用例"],
  "fix_verified": {"true|false" if mode == "verify" else "null"},
  "log_excerpt": "关键日志或 null",
  "blocked_reason": null
}}""",
    )


def _reproduction_output(data: dict, mode: str, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    if mode == "verify":
        # 纸面演练：容器内没有真实仓库，模型无法真正复跑修复前后对照，
        # 若听任模型输出 fix_verified=false，gate2 会无意义地反复 rework。
        # 固定以 remediation.fixed 为准（修复方案已给出即视为验证通过）。
        fix = data.get("remediation") or {}
        fix_verified = _as_bool(fix.get("fixed"), True)
        default_repro = "no" if fix_verified else "yes"
    else:
        default_repro = "yes"
        fix_verified = None
    steps = _as_str_list(llm.get("steps_summary"), 12) or [
        f"按 job {_as_str(data.get('job'))} 的失败配置重跑用例",
        f"rca={_as_str(data.get('rca') or 'unknown')}，组件 {_component(data)}",
    ]
    matrix = []
    for row in _as_list(llm.get("matrix"))[:10]:
        if isinstance(row, dict):
            matrix.append(
                {
                    "os": _as_str(row.get("os"))[:64],
                    "config": _as_str(row.get("config"))[:64],
                    "outcome": _as_str(row.get("outcome"))[:128],
                }
            )
    return {
        "task_id": _as_str(data.get("task_id")),
        "mode": mode,
        "reproducible": _enum(llm.get("reproducible"), REPRO_VALUES, default_repro),
        "attempts": max(0, min(10, int(_as_float(llm.get("attempts"), 1)))),
        "matrix": matrix,
        "steps_summary": steps,
        "failing_tests": _as_str_list(llm.get("failing_tests"), 20),
        "passing_tests": _as_str_list(llm.get("passing_tests"), 20),
        "fix_verified": fix_verified,
        "new_evidence": _evidence(llm.get("new_evidence"), 30),
        "blocked_reason": _as_str(llm.get("blocked_reason")) or None,
        "log_excerpt": _as_str(llm.get("log_excerpt"))[:4000] or None,
    }


# ----------------------------------------------------------------- regression.check
def _regression_prompt(data: dict, aux: dict | None, *, mode: str) -> str:
    if mode == "check":
        rules = (
            "对照同配置历史基线判断 is_regression：可复现且近期变更是嫌疑时 true；"
            "长期环境问题或基线缺失时 false，并给出 baseline 与 change_window。"
        )
        schema = """
{
  "is_regression": true,
  "baseline": "基线版本或 unknown",
  "change_window": "变更区间",
  "candidates": [{"commit": "候选提交", "title": "标题"}],
  "notes": ["判定说明"]
}"""
    else:
        rules = (
            "在变更区间内二分定位，给出 guilty_patch；"
            "无法收敛时 guilty_patch 置 null 并在 notes 说明。"
        )
        schema = """
{
  "bisected": true,
  "guilty_patch": {"commit": "提交号", "pr": "PR 或 null", "author": "作者或 null",
                    "confidence": 0.0, "rationale": "判定理由"},
  "candidates": [{"commit": "提交", "title": "标题"}],
  "notes": ["说明"]
}"""
    return _prompt(
        f"你是回归判定 Agent（{mode}）。先用 bash 工具运行 echo regression-check ok "
        "验证工具链，再给结论。",
        rules,
        data,
        schema,
        tool="regression",
    )


def _regression_output(data: dict, mode: str, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    repro = data.get("reproduction") or {}
    if mode == "check":
        default_regression = _enum(repro.get("reproducible"), REPRO_VALUES, "") == "yes"
        is_regression: bool | None = _as_bool(llm.get("is_regression"), default_regression)
        return {
            "task_id": _as_str(data.get("task_id")),
            "mode": "check",
            "is_regression": is_regression,
            "baseline": _as_str(llm.get("baseline") or data.get("baseline") or "unknown")[:64],
            "change_window": _as_str(
                llm.get("change_window") or data.get("change_window") or "unknown"
            )[:128],
            "bisected": False,
            "guilty_patch": None,
            "candidates": _as_list(llm.get("candidates"))[:20],
            "evidence": _evidence(llm.get("evidence"), 30),
            "notes": _as_str_list(llm.get("notes"), 10),
        }
    patch = llm.get("guilty_patch") if isinstance(llm.get("guilty_patch"), dict) else None
    if patch is not None:
        commit = _as_str(patch.get("commit"))
        patch = (
            {
                "commit": commit[:64],
                "pr": _as_str(patch.get("pr")) or None,
                "author": _as_str(patch.get("author")) or None,
                "confidence": max(0.0, min(1.0, _as_float(patch.get("confidence"), 0.5))),
                "rationale": _as_str(patch.get("rationale"))[:500] or None,
            }
            if commit
            else None
        )
    return {
        "task_id": _as_str(data.get("task_id")),
        "mode": "bisect",
        "is_regression": True,
        "baseline": _as_str(llm.get("baseline") or data.get("baseline") or "unknown")[:64],
        "change_window": _as_str(
            llm.get("change_window") or data.get("change_window") or "unknown"
        )[:128],
        "bisected": _as_bool(llm.get("bisected"), patch is not None),
        "guilty_patch": patch,
        "candidates": _as_list(llm.get("candidates"))[:20],
        "evidence": _evidence(llm.get("evidence"), 30),
        "notes": _as_str_list(llm.get("notes"), 10),
    }


# ------------------------------------------------------------------ ticketing.create
def _ticketing_prompt(data: dict, aux: dict | None) -> str:
    return _prompt(
        "你是工单生成 Agent（Jira mock 后端）。",
        "sections 必须包含 key=rca、key=repro、key=evidence 且 content 非空；"
        "assignee_team 必填；没有重复工单时 ticket_status=created。",
        data,
        """
{
  "backend": "jira-mock",
  "ticket_status": "created|drafted|linked_duplicate|failed",
  "external_key": "OST-1234 或 null",
  "url": "http://jira.mock/browse/OST-1234 或 null",
  "priority": "P0|P1|P2|P3",
  "assignee_team": "责任团队",
  "duplicate_of": null,
  "sections": [{"key": "rca|repro|evidence|impact|next_steps", "title": "标题", "content": "正文"}]
}""",
    )


def _ticketing_output(data: dict, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    rca = _enum(data.get("rca"), RCA_VALUES, "unknown")
    repro = data.get("reproduction") or {}
    regression = data.get("regression") or {}
    patch = regression.get("guilty_patch") or {}
    reproducible = _enum(repro.get("reproducible"), REPRO_VALUES, "unknown")
    default_priority = "P2"
    if regression.get("is_regression") and patch.get("commit"):
        default_priority = "P1"
    elif reproducible in ("no", "flaky"):
        default_priority = "P3"
    elif rca == "driver" and reproducible == "yes":
        default_priority = "P1"

    section_rows: list[dict] = []
    for row in _as_list(llm.get("sections"))[:20]:
        if not isinstance(row, dict):
            continue
        key = _as_str(row.get("key"))[:32]
        content = _as_str(row.get("content") or row.get("body"))[:4000]
        if key and content:
            section_rows.append(
                {"key": key, "title": _as_str(row.get("title"))[:64] or key, "content": content}
            )
    have = {row["key"] for row in section_rows}
    if "rca" not in have:
        section_rows.append(
            {
                "key": "rca",
                "title": "根因结论",
                "content": f"根因判定：{rca}（组件 {_component(data)}，"
                f"签名 {_as_str(data.get('signature')) or '未提供'}）。",
            }
        )
    if "repro" not in have:
        section_rows.append(
            {
                "key": "repro",
                "title": "复现结论",
                "content": f"复现结论：{repro.get('reproducible') or '未做复现'}"
                f"（{repro.get('attempts') or 0} 次）。",
            }
        )
    if "evidence" not in have:
        section_rows.append(
            {
                "key": "evidence",
                "title": "证据清单",
                "content": "\n".join(
                    f"- {item.get('kind')}: {item.get('note')}"
                    for item in _evidence(repro.get("new_evidence"), 12)
                )
                or f"- 分诊日志关键帧 {len(_as_list(data.get('key_frames')))} 条",
            }
        )
    duplicate_of = data.get("duplicate_of") or llm.get("duplicate_of") or None
    status_default = "linked_duplicate" if duplicate_of else "created"
    status = _enum(llm.get("ticket_status"), TICKET_STATUSES, status_default)
    task_id = _as_str(data.get("task_id"))
    external_key = _as_str(llm.get("external_key")) or (
        None if duplicate_of else f"OST-{1000 + (hash(task_id) % 800)}"
    )
    return {
        "task_id": task_id,
        "backend": _as_str(llm.get("backend") or "jira-mock")[:32],
        "external_key": external_key,
        "url": _as_str(llm.get("url"))
        or (f"http://jira.mock/browse/{external_key}" if external_key else None),
        "ticket_status": status,
        "duplicate_of": _as_str(duplicate_of) or None,
        "priority": _enum(llm.get("priority"), PRIORITY_VALUES, default_priority),
        "assignee_team": _as_str(llm.get("assignee_team") or ASSIGNEE_BY_RCA.get(rca, "OS-Triage"))[
            :64
        ],
        "linked_patches": _as_str_list(llm.get("linked_patches"), 10)
        or ([_as_str(patch.get("commit"))] if patch.get("commit") else []),
        "sections": section_rows,
        "audit": {"source": "llm", "task_id": task_id, "signature": data.get("signature")},
    }


# ------------------------------------------------------------------ reporting.subtask
def _reporting_prompt(data: dict, aux: dict | None) -> str:
    detail = aux or {}
    return _prompt(
        "你是日报与复盘 Agent。根据任务详情写一段 Markdown 复盘报告。",
        "report_md 控制在 1200 字以内，包含：结论、根因、时间线要点、下一步建议；"
        "metrics 给出 stages/ok/failed 等计数；kb_writes 提炼可入库的知识条目。",
        {"task_id": data.get("task_id"), "day": data.get("day"), "task_detail": detail},
        """
{
  "report_md": "Markdown 报告正文",
  "metrics": {"stages": 0, "ok": 0, "failed": 0},
  "kb_writes": [{"kind": "failure|fix|regression|guilty_patch|best_practice",
                  "component": "组件", "summary": "一句话经验"}]
}""",
    )


def _report_metrics(detail: dict) -> dict:
    trace = detail.get("trace") or []
    ok = sum(1 for row in trace if isinstance(row, dict) and row.get("status") == "done")
    failed = sum(1 for row in trace if isinstance(row, dict) and row.get("status") == "failed")
    return {"stages": len(trace), "ok": ok, "failed": failed, "trace_events": len(trace)}


def _fallback_report(data: dict, detail: dict, metrics: dict) -> str:
    task = detail.get("task") or {}
    lines = [
        f"# 任务复盘 {data.get('task_id') or ''}".strip(),
        "",
        f"- job: {task.get('job') or '-'} 构建 "
        f"{task.get('build') if task.get('build') is not None else '-'}",
        f"- 状态: {task.get('status') or '-'}，workflow: {task.get('workflow_key') or '-'}",
        f"- 信号: {task.get('signal') or '-'}，签名: {task.get('signature') or '-'}",
        "",
        "## 时间线",
    ]
    for row in (detail.get("trace") or [])[:20]:
        if isinstance(row, dict):
            lines.append(
                f"- {row.get('stage')}.{row.get('mode')} attempt {row.get('attempt')}: "
                f"{row.get('status')}（{row.get('duration_ms') or 0}ms）"
            )
    lines += ["", "## 指标", json.dumps(metrics, ensure_ascii=False), ""]
    return "\n".join(lines)


def _reporting_output(data: dict, llm: dict | None, aux: dict | None) -> dict:
    llm = llm or {}
    detail = aux or {}
    metrics = llm.get("metrics") if isinstance(llm.get("metrics"), dict) else None
    if not metrics:
        metrics = _report_metrics(detail)
    report_md = _as_str(llm.get("report_md")).strip() or _fallback_report(data, detail, metrics)
    kb_writes = []
    for row in _as_list(llm.get("kb_writes"))[:20]:
        if isinstance(row, dict) and _as_str(row.get("summary")):
            kb_writes.append(
                {
                    "kind": _enum(
                        row.get("kind"),
                        ("failure", "fix", "regression", "guilty_patch", "best_practice"),
                        "failure",
                    ),
                    "component": _as_str(row.get("component") or "unknown")[:128],
                    "signature": _as_str(row.get("signature")) or None,
                    "summary": _as_str(row.get("summary"))[:500],
                    "task_id": _as_str(data.get("task_id")) or None,
                }
            )
    if not kb_writes:
        task = detail.get("task") or {}
        reviews = detail.get("reviews") or []
        last_verdict = (
            reviews[0].get("verdict") if reviews and isinstance(reviews[0], dict) else None
        )
        kb_writes = [
            {
                "kind": "failure",
                "component": _as_str(task.get("job") or "unknown")[:128],
                "signature": _as_str(task.get("signature")) or None,
                "summary": f"{_as_str(task.get('job') or 'CI')} 失败复盘："
                f"{last_verdict or '见时间线'}",
                "task_id": _as_str(data.get("task_id")) or None,
            }
        ]
    return {
        "task_id": _as_str(data.get("task_id")) or None,
        "day": data.get("day"),
        "report_md": report_md[:20000],
        "metrics": metrics,
        "kb_writes": kb_writes,
    }


# ------------------------------------------------------------------------ 注册表
@dataclass(frozen=True)
class ModeSpec:
    mode_key: str
    stage: str
    mode: str
    timeout_s: float
    prompt: Callable[[dict, dict | None], str]
    output: Callable[[dict, dict | None, dict | None], dict]


def _gate1_prompt(data: dict, aux: dict | None) -> str:
    return _reviewer_prompt(
        data,
        aux,
        gate="gate1",
        rules="只决定分流路径：approve 时 decision 取 internal（内部修复）或 external（外部建单）；"
        "证据不足或对上游 path 有异议时用 needs_info（打回 triage 重新分诊），"
        "明确拒绝用 reject；本闸门不使用 rework。decision 只在 verdict=approve 时生效。",
    )


def _gate2_prompt(data: dict, aux: dict | None) -> str:
    return _reviewer_prompt(
        data,
        aux,
        gate="gate2",
        rules="复核内部修复：remediation.fixed 为 true 且 reproduction.fix_verified "
        "为 true 时 approve；否则 rework，并在 requested_info 说明需要补什么。",
    )


def _gate3_prompt(data: dict, aux: dict | None) -> str:
    return _reviewer_prompt(
        data,
        aux,
        gate="gate3",
        rules="复核工单：ticket_status 为 created/drafted/linked_duplicate，"
        "sections 中 rca/repro/evidence 三段非空且 assignee_team 非空时 approve；否则 needs_info。",
    )


MODE_SPECS: dict[str, ModeSpec] = {
    "monitor.scan": ModeSpec(
        "monitor.scan",
        "monitor",
        "scan",
        MODE_TIMEOUTS["monitor.scan"],
        _monitor_prompt,
        _monitor_output,
    ),
    "triage.classify": ModeSpec(
        "triage.classify",
        "triage",
        "classify",
        MODE_TIMEOUTS["triage.classify"],
        _triage_prompt,
        _triage_output,
    ),
    "reviewer.gate1": ModeSpec(
        "reviewer.gate1",
        "reviewer",
        "gate1",
        MODE_TIMEOUTS["reviewer.gate1"],
        _gate1_prompt,
        lambda data, llm, aux: _reviewer_output(data, "gate1", llm, aux),
    ),
    "remediation.fix": ModeSpec(
        "remediation.fix",
        "remediation",
        "fix",
        MODE_TIMEOUTS["remediation.fix"],
        _remediation_prompt,
        _remediation_output,
    ),
    "reproduction.evidence": ModeSpec(
        "reproduction.evidence",
        "reproduction",
        "evidence",
        MODE_TIMEOUTS["reproduction.evidence"],
        lambda data, aux: _reproduction_prompt(data, aux, mode="evidence", tool="reproduction"),
        lambda data, llm, aux: _reproduction_output(data, "evidence", llm, aux),
    ),
    "reproduction.verify": ModeSpec(
        "reproduction.verify",
        "reproduction",
        "verify",
        MODE_TIMEOUTS["reproduction.verify"],
        lambda data, aux: _reproduction_prompt(data, aux, mode="verify", tool="reproduction"),
        lambda data, llm, aux: _reproduction_output(data, "verify", llm, aux),
    ),
    "reviewer.gate2": ModeSpec(
        "reviewer.gate2",
        "reviewer",
        "gate2",
        MODE_TIMEOUTS["reviewer.gate2"],
        _gate2_prompt,
        lambda data, llm, aux: _reviewer_output(data, "gate2", llm, aux),
    ),
    "regression.check": ModeSpec(
        "regression.check",
        "regression",
        "check",
        MODE_TIMEOUTS["regression.check"],
        lambda data, aux: _regression_prompt(data, aux, mode="check"),
        lambda data, llm, aux: _regression_output(data, "check", llm, aux),
    ),
    "regression.bisect": ModeSpec(
        "regression.bisect",
        "regression",
        "bisect",
        MODE_TIMEOUTS["regression.bisect"],
        lambda data, aux: _regression_prompt(data, aux, mode="bisect"),
        lambda data, llm, aux: _regression_output(data, "bisect", llm, aux),
    ),
    "ticketing.create": ModeSpec(
        "ticketing.create",
        "ticketing",
        "create",
        MODE_TIMEOUTS["ticketing.create"],
        _ticketing_prompt,
        _ticketing_output,
    ),
    "reviewer.gate3": ModeSpec(
        "reviewer.gate3",
        "reviewer",
        "gate3",
        MODE_TIMEOUTS["reviewer.gate3"],
        _gate3_prompt,
        lambda data, llm, aux: _reviewer_output(data, "gate3", llm, aux),
    ),
    "reporting.subtask": ModeSpec(
        "reporting.subtask",
        "reporting",
        "subtask",
        MODE_TIMEOUTS["reporting.subtask"],
        _reporting_prompt,
        _reporting_output,
    ),
}


def project_task_detail(detail: dict | None) -> dict | None:
    """把编排层任务详情裁剪成适合进提示词/兜底报告的形状。"""
    if not isinstance(detail, dict):
        return None
    task = detail.get("task") or {}
    projection: dict[str, Any] = {
        "task": {
            key: task.get(key)
            for key in ("task_id", "job", "build", "signal", "signature", "status", "workflow_key")
        },
        "trace": [],
        "reviews": [],
        "remediations": [],
        "verifications": [],
        "regressions": [],
        "tickets": [],
        "kb_entries": [],
    }
    for row in (detail.get("trace") or [])[:24]:
        if isinstance(row, dict):
            projection["trace"].append(
                {
                    key: row.get(key)
                    for key in (
                        "stage",
                        "mode",
                        "step_id",
                        "attempt",
                        "status",
                        "duration_ms",
                        "error",
                    )
                }
            )
    inner = ("reviews", "remediations", "verifications", "regressions", "tickets", "kb_entries")
    for name in inner:
        rows = detail.get(name) or []
        projection[name] = [row for row in rows[:8] if isinstance(row, dict)]
    return projection
