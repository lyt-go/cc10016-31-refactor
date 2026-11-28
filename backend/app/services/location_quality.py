"""位置质量处置：设备信号检查与人工清洗/标注共用的唯一写入路径。

设计要点
--------
* 一条位置记录的 ``status``/``abnormal``/``pending`` 只能由一笔“已兑现”
  的处置整体写入，避免把设备扫描的新状态和人工操作留下的旧异常标记拼在一起。
* 设备扫描每次落笔前都会在锁内重新读取位置记录，而不是沿用扫描开始时的
  快照；现场端在该点已经完成清洗时，设备扫描跳过该点并继续处理剩余点位。
* 同一次设备检查重发（含并发重发）只保留第一次真正改变位置的异常处置；
  已有重采样通过 ``linked_disposition_id`` 继续关联那笔处置。
* 每次处置都有编号和前后状态，返回结果里的 ``marked_abnormal`` 只统计
  确实写入成功的处置，可直接对应到处置编号。
"""
from __future__ import annotations

import itertools
import threading
from datetime import datetime, timezone
from typing import Any

from app.store import store

LOCATION_MODULE = "location_record"

STATUS_RECEIVED = "已接收"
STATUS_CLEANED = "已清洗"
STATUS_ANNOTATED = "已标注"
STATUS_ABNORMAL = "异常数据"

DEVICE_BLOCKED_STATUSES = ("已回收", "待部署")

MANUAL_QUALITY_ACTIONS = {
    "清洗数据": {"status": STATUS_CLEANED, "abnormal": False, "pending": True},
    "标注异常": {"status": STATUS_ANNOTATED, "abnormal": True, "pending": True},
    "重采样数据": {"status": STATUS_ABNORMAL, "abnormal": True, "pending": False},
}

_QUALITY_LOCK = threading.RLock()
_SEQUENCE = itertools.count(1)
_DISPOSITIONS: dict[int, dict[str, Any]] = {}
_BY_IDEMPOTENCY_KEY: dict[str, int] = {}
_LOCATION_HISTORY: dict[int, list[int]] = {}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _row_for(location_id: int) -> dict[str, Any] | None:
    return store.find(LOCATION_MODULE, int(location_id))


def _state(row: dict[str, Any]) -> tuple[str, bool, bool]:
    return (
        str(row.get("status", "")),
        bool(row.get("abnormal")),
        bool(row.get("pending")),
    )


def _new_disposition(
    row: dict[str, Any],
    *,
    source: str,
    operation: str,
    previous: tuple[str, bool, bool],
    target: tuple[str, bool, bool],
    device_code: str | None = None,
    device_status: str | None = None,
    battery: str | None = None,
    signal_issue: bool | None = None,
    linked_disposition_id: int | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    changed = previous != target
    disposition = {
        "id": next(_SEQUENCE),
        "location_id": int(row.get("id", 0)),
        "source": source,
        "operation": operation,
        "device_code": device_code,
        "device_status": device_status,
        "battery": battery,
        "signal_issue": signal_issue,
        "previous_status": previous[0],
        "previous_abnormal": previous[1],
        "previous_pending": previous[2],
        "status": target[0],
        "abnormal": target[1],
        "pending": target[2],
        "changed": changed,
        "applied": changed,
        "duplicate": False,
        "linked_disposition_id": linked_disposition_id,
        "created_at": _utc_now(),
    }
    _DISPOSITIONS[disposition["id"]] = disposition
    _LOCATION_HISTORY.setdefault(disposition["location_id"], []).append(disposition["id"])
    if idempotency_key:
        _BY_IDEMPOTENCY_KEY[idempotency_key] = disposition["id"]
    return disposition


def _apply(row: dict[str, Any], disposition: dict[str, Any]) -> None:
    """整体写入状态三件套，任何一项都不从别处拼接。"""
    row["status"] = disposition["status"]
    row["abnormal"] = disposition["abnormal"]
    row["pending"] = disposition["pending"]
    row["quality_disposition_id"] = disposition["id"]
    row["quality_source"] = disposition["source"]
    row["quality_operation"] = disposition["operation"]
    row["quality_updated_at"] = disposition["created_at"]
    row["quality_revision"] = int(row.get("quality_revision") or 0) + 1


def _duplicate(existing: dict[str, Any]) -> dict[str, Any]:
    """返回首次成功处置的可读副本，不重复落库、也不再改位置。"""
    result = dict(existing)
    result["duplicate"] = True
    result["changed"] = False
    result["applied"] = False
    return result


def get_disposition(disposition_id: int) -> dict[str, Any] | None:
    with _QUALITY_LOCK:
        disposition = _DISPOSITIONS.get(int(disposition_id))
        return dict(disposition) if disposition is not None else None


def location_quality_history(location_id: int) -> list[dict[str, Any]]:
    """读取某条位置记录的完整处置流水（含未改变状态的重采样关联事件）。"""
    with _QUALITY_LOCK:
        ids = _LOCATION_HISTORY.get(int(location_id), [])
        return [dict(_DISPOSITIONS[item]) for item in ids]


def apply_device_signal_to_location(
    location: dict[str, Any],
    *,
    device_code: str,
    device_status: str,
    battery: str,
) -> dict[str, Any]:
    """把一次设备信号检查落到单个点位上，返回该点的处置结论。

    这里不信任调用方拿到的位置快照：锁内重新读取当前记录后才判断是否
    还能由设备端落笔。人工已经清洗或标注的点保持不变。
    """
    signal_issue = device_status in DEVICE_BLOCKED_STATUSES
    has_issue = signal_issue or "低" in battery
    location_id = int(location.get("id", 0))

    with _QUALITY_LOCK:
        row = _row_for(location_id)
        if row is None:
            return {
                "location_id": location_id,
                "decision": "missing",
                "changed": False,
                "duplicate": False,
                "disposition_id": None,
            }

        current = _state(row)
        if not has_issue:
            return {
                "location_id": location_id,
                "decision": "no_signal_issue",
                "changed": False,
                "duplicate": False,
                "disposition_id": row.get("quality_disposition_id"),
                "previous_status": current[0],
                "previous_abnormal": current[1],
                "previous_pending": current[2],
                "status": current[0],
                "abnormal": current[1],
                "pending": current[2],
            }

        # 已经由现场端清洗/标注完成的点位不再被设备扫描覆盖。
        if current[0] not in (STATUS_RECEIVED, STATUS_ABNORMAL):
            return {
                "location_id": location_id,
                "decision": "skipped_manual",
                "changed": False,
                "duplicate": False,
                "disposition_id": row.get("quality_disposition_id"),
                "previous_status": current[0],
                "previous_abnormal": current[1],
                "previous_pending": current[2],
                "status": current[0],
                "abnormal": current[1],
                "pending": current[2],
            }

        target = (STATUS_ABNORMAL, True, False)
        idempotency_key = (
            f"device-signal:{device_code}:{device_status}:{battery}:{location_id}"
        )
        existing_id = _BY_IDEMPOTENCY_KEY.get(idempotency_key)
        existing = _DISPOSITIONS.get(existing_id) if existing_id is not None else None

        # 当前状态仍由首次设备处置产生时，重发只回读首次结果。
        if (
            existing is not None
            and current == (existing["status"], existing["abnormal"], existing["pending"])
            and row.get("quality_disposition_id") == existing["id"]
        ):
            return {
                "location_id": location_id,
                "decision": "duplicate",
                "changed": False,
                "duplicate": True,
                "disposition_id": existing["id"],
                "previous_status": current[0],
                "previous_abnormal": current[1],
                "previous_pending": current[2],
                "status": current[0],
                "abnormal": current[1],
                "pending": current[2],
            }

        # 已经是异常数据且三件套一致：可能来自人工重采样，设备扫描不抢写。
        if current == target:
            return {
                "location_id": location_id,
                "decision": "already_abnormal",
                "changed": False,
                "duplicate": False,
                "disposition_id": row.get("quality_disposition_id"),
                "previous_status": current[0],
                "previous_abnormal": current[1],
                "previous_pending": current[2],
                "status": current[0],
                "abnormal": current[1],
                "pending": current[2],
            }

        disposition = _new_disposition(
            row,
            source="device_signal",
            operation="设备信号检查",
            previous=current,
            target=target,
            device_code=device_code,
            device_status=device_status,
            battery=battery,
            signal_issue=signal_issue,
            idempotency_key=idempotency_key,
        )
        _apply(row, disposition)
        return {
            "location_id": location_id,
            "decision": "marked_abnormal",
            "changed": disposition["changed"],
            "duplicate": False,
            "disposition_id": disposition["id"],
            "previous_status": disposition["previous_status"],
            "previous_abnormal": disposition["previous_abnormal"],
            "previous_pending": disposition["previous_pending"],
            "status": disposition["status"],
            "abnormal": disposition["abnormal"],
            "pending": disposition["pending"],
        }


def run_device_signal_check(device_code: str) -> dict[str, Any]:
    """执行设备信号检查；结果保留原有四个信号字段，并补出处置明细。"""
    device = None
    for row in store.rows("tracking_device"):
        if str(row.get("设备编号", "")) == device_code:
            device = row
            break
    if device is None:
        return {"error": f"设备 {device_code} 不存在"}

    device_status = str(device.get("status", ""))
    battery = str(device.get("电池续航", ""))
    signal_issue = device_status in DEVICE_BLOCKED_STATUSES

    locs = [
        row for row in store.rows(LOCATION_MODULE)
        if str(row.get("设备编号", "")) == device_code
    ]

    results: list[dict[str, Any]] = []
    for location in locs:
        results.append(
            apply_device_signal_to_location(
                location,
                device_code=device_code,
                device_status=device_status,
                battery=battery,
            )
        )

    marked_results = [item for item in results if item.get("changed")]
    marked_ids = [item["location_id"] for item in marked_results]
    skipped_ids = [
        item["location_id"] for item in results
        if item.get("decision") == "skipped_manual"
    ]
    duplicate_ids = [
        item["location_id"] for item in results
        if item.get("decision") == "duplicate"
    ]
    already_abnormal_ids = [
        item["location_id"] for item in results
        if item.get("decision") == "already_abnormal"
    ]

    with _QUALITY_LOCK:
        pending_ids = [
            int(row.get("id", 0)) for row in locs
            if bool(row.get("pending"))
        ]
        dispositions = [
            dict(_DISPOSITIONS[item["disposition_id"]])
            for item in marked_results
            if item.get("disposition_id") in _DISPOSITIONS
        ]

    return {
        # 既有调用依赖的结果字段，保持原名原义。
        "device_code": device_code,
        "device_status": device_status,
        "battery": battery,
        "linked_locations": len(locs),
        "marked_abnormal": len(marked_results),
        "signal_issue": signal_issue,
        # 可审计的处置明细：计数与 applied 处置逐条对应。
        "marked_location_ids": marked_ids,
        "skipped_location_ids": skipped_ids,
        "duplicate_location_ids": duplicate_ids,
        "already_abnormal_location_ids": already_abnormal_ids,
        "pending_location_ids": pending_ids,
        "applied_disposition_ids": [
            item["disposition_id"] for item in marked_results
            if item.get("disposition_id") is not None
        ],
        "location_results": results,
        "dispositions": dispositions,
    }


def apply_manual_location_quality(
    location: dict[str, Any], action: str
) -> dict[str, Any] | None:
    """人工清洗/标注/重采样的统一落笔入口。

    与设备信号检查共用同一套前后状态判断和整体写入；返回的处置记录能回答
    “这次结果由哪次处理产生”。
    """
    target_config = MANUAL_QUALITY_ACTIONS.get(action)
    if target_config is None:
        return None
    location_id = int(location.get("id", 0))

    with _QUALITY_LOCK:
        row = _row_for(location_id)
        if row is None:
            return None
        current = _state(row)
        target = (
            target_config["status"],
            bool(target_config["abnormal"]),
            bool(target_config["pending"]),
        )
        applied_id = row.get("quality_disposition_id")
        current_disposition = _DISPOSITIONS.get(applied_id) if applied_id else None

        if action == "重采样数据" and current == target:
            # 状态已经由某笔处置产生，本次重采样只建立关联，不再抢写三件套。
            key = f"resample:{location_id}:{applied_id or 'initial'}"
            existing_id = _BY_IDEMPOTENCY_KEY.get(key)
            if existing_id is not None:
                return _duplicate(_DISPOSITIONS[existing_id])
            if (
                current_disposition is not None
                and current_disposition.get("applied")
                and current_disposition.get("operation") == action
            ):
                return _duplicate(current_disposition)
            event = _new_disposition(
                row,
                source="manual",
                operation=action,
                previous=current,
                target=current,
                linked_disposition_id=applied_id,
                idempotency_key=key,
            )
            return event

        if current == target:
            if (
                current_disposition is not None
                and current_disposition.get("applied")
                and current_disposition.get("source") == "manual"
                and current_disposition.get("operation") == action
            ):
                return _duplicate(current_disposition)
            # 重复执行同一人工动作：记一条未产生新写入的处置，便于核对，
            # 但不改挂到位置记录上的已兑现处置。
            existing_key = (
                f"manual-noop:{location_id}:{action}:"
                f"{current_disposition['id'] if current_disposition else 'initial'}"
            )
            existing_id = _BY_IDEMPOTENCY_KEY.get(existing_key)
            if existing_id is not None:
                return _duplicate(_DISPOSITIONS[existing_id])
            return _new_disposition(
                row,
                source="manual",
                operation=action,
                previous=current,
                target=current,
                linked_disposition_id=applied_id,
                idempotency_key=existing_key,
            )

        disposition = _new_disposition(
            row,
            source="manual",
            operation=action,
            previous=current,
            target=target,
            linked_disposition_id=applied_id,
        )
        _apply(row, disposition)
        return disposition


def reset_quality_registry() -> None:
    """仅测试使用：清空处置流水，避免跨用例复用历史编号。"""
    with _QUALITY_LOCK:
        _DISPOSITIONS.clear()
        _BY_IDEMPOTENCY_KEY.clear()
        _LOCATION_HISTORY.clear()
        global _SEQUENCE
        _SEQUENCE = itertools.count(1)
