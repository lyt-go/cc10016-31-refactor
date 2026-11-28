"""位置质量处置与设备信号检查的写入归属测试。

覆盖：
  - 普通低电量设备检查的既有返回字段与异常点结果
  - 设备扫描与人工清洗并发时不吃旧快照、仍继续处理剩余点位
  - 同一点位同时清洗与设备标注，状态三件套只来自一笔已兑现处置
  - 设备检查并发重发只记首次成功的异常处置
  - 重采样与首次异常处置的关联，以及已标异常计数与真实改动对应
"""
from __future__ import annotations

import copy
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.cross_module import check_device_signal_for_locations
from app.services.location_quality import (
    apply_device_signal_to_location,
    get_disposition,
    location_quality_history,
    reset_quality_registry,
)
from app.services.location_record import LocationRecordService
from app.store import store

DEVICE_CODE = "TRAC-LOW-001"
LOCATION_MODULE = "location_record"


class LocationQualityCase(unittest.TestCase):
    """为每个用例准备独立的设备与位置数据，并在结束后还原仓库。"""

    def setUp(self) -> None:
        self._device_rows = store.rows("tracking_device")
        self._location_rows = store.rows(LOCATION_MODULE)
        self._device_backup = copy.deepcopy(self._device_rows)
        self._location_backup = copy.deepcopy(self._location_rows)

        reset_quality_registry()
        self._device_rows[:] = [{
            "id": 90,
            "status": "已部署",
            "pending": True,
            "abnormal": False,
            "设备编号": DEVICE_CODE,
            "设备类型": "追踪设备",
            "佩戴对象": "测试个体",
            "信号频率": "正常",
            "电池续航": "低电量",
            "部署日期": "2026-09-01",
            "负责人": "测试员",
            "备注说明": "低电量检查用例",
        }]
        self._location_rows[:] = [
            {
                "id": index,
                "status": "已接收",
                "pending": True,
                "abnormal": False,
                "设备编号": DEVICE_CODE,
                "经纬度": f"30.0{index},120.0{index}",
                "海拔高度": "1200",
                "移动速度": "0.4",
                "温度读数": "12",
                "记录时间": f"2026-09-0{index}",
                "数据来源": "设备回传",
                "备注说明": f"点位{index}",
            }
            for index in range(1, 4)
        ]
        self.service = LocationRecordService()

    def tearDown(self) -> None:
        self._device_rows[:] = self._device_backup
        self._location_rows[:] = self._location_backup
        reset_quality_registry()

    def _row(self, location_id: int) -> dict:
        return store.find(LOCATION_MODULE, location_id)


class TestOrdinaryLowBatteryCheck(LocationQualityCase):
    def test_result_fields_and_abnormal_points(self):
        result = check_device_signal_for_locations(DEVICE_CODE)

        for key in ("device_status", "linked_locations", "marked_abnormal", "signal_issue"):
            self.assertIn(key, result)
        self.assertEqual(result["device_status"], "已部署")
        self.assertEqual(result["linked_locations"], 3)
        self.assertFalse(result["signal_issue"])
        self.assertEqual(result["marked_abnormal"], 3)

        for location_id in (1, 2, 3):
            row = self._row(location_id)
            self.assertEqual(row["status"], "异常数据")
            self.assertTrue(row["abnormal"])
            self.assertFalse(row["pending"])
            self.assertEqual(row["quality_source"], "device_signal")
            self.assertIn(row["quality_disposition_id"], result["applied_disposition_ids"])

        # 计数与确实执行过的改动一一对应。
        self.assertEqual(result["marked_abnormal"], len(result["applied_disposition_ids"]))
        self.assertEqual(result["marked_abnormal"], len(result["marked_location_ids"]))
        for disposition_id in result["applied_disposition_ids"]:
            disposition = get_disposition(disposition_id)
            self.assertTrue(disposition["applied"])
            self.assertTrue(disposition["changed"])
            self.assertEqual(disposition["status"], "异常数据")

    def test_no_signal_issue_leaves_pending_points_actionable(self):
        self._device_rows[0]["电池续航"] = "电量充足"
        result = check_device_signal_for_locations(DEVICE_CODE)

        self.assertEqual(result["marked_abnormal"], 0)
        self.assertEqual(result["applied_disposition_ids"], [])
        self.assertEqual(result["pending_location_ids"], [1, 2, 3])

        entry, message = self.service.run_action(1, "清洗数据")
        self.assertIsNotNone(entry)
        self.assertEqual(self._row(1)["status"], "已清洗")
        self.assertEqual(self._row(1)["quality_source"], "manual")


class TestConcurrentManualAndDevice(LocationQualityCase):
    def test_stale_device_snapshot_skips_cleaned_point_and_keeps_going(self):
        # 设备端已经读到的旧快照：三个点都还是“已接收”。
        stale_snapshot = [dict(row) for row in self._location_rows]

        # 现场端先完成点位 1 的清洗。
        entry, _ = self.service.run_action(1, "清洗数据")
        self.assertEqual(entry["status"], "已清洗")

        # 设备扫描拿着旧快照处理点位 1：必须跳过，不能覆盖清洗结果。
        decision = apply_device_signal_to_location(
            stale_snapshot[0],
            device_code=DEVICE_CODE,
            device_status="已部署",
            battery="低电量",
        )
        self.assertEqual(decision["decision"], "skipped_manual")
        self.assertFalse(decision["changed"])
        self.assertEqual(self._row(1)["status"], "已清洗")
        self.assertTrue(self._row(1)["pending"])
        self.assertFalse(self._row(1)["abnormal"])

        # 剩余点位继续办理，接办员仍能拿到有效重采依据。
        for index in (2, 3):
            decision = apply_device_signal_to_location(
                stale_snapshot[index - 1],
                device_code=DEVICE_CODE,
                device_status="已部署",
                battery="低电量",
            )
            self.assertEqual(decision["decision"], "marked_abnormal")
            self.assertTrue(decision["changed"])
            self.assertEqual(self._row(index)["status"], "异常数据")
            self.assertTrue(self._row(index)["abnormal"])
            self.assertFalse(self._row(index)["pending"])

    def test_cleaned_and_annotated_points_are_not_overwritten(self):
        self.service.run_action(1, "清洗数据")
        self.service.run_action(2, "标注异常")

        result = check_device_signal_for_locations(DEVICE_CODE)

        self.assertEqual(result["linked_locations"], 3)
        self.assertEqual(result["marked_abnormal"], 1)
        self.assertEqual(result["marked_location_ids"], [3])
        self.assertEqual(result["skipped_location_ids"], [1, 2])

        row1 = self._row(1)
        self.assertEqual(
            (row1["status"], row1["abnormal"], row1["pending"]),
            ("已清洗", False, True),
        )
        row2 = self._row(2)
        self.assertEqual(
            (row2["status"], row2["abnormal"], row2["pending"]),
            ("已标注", True, True),
        )
        self.assertEqual(row1["quality_disposition_id"], self._location_rows[0]["quality_disposition_id"])
        self.assertEqual(row2["quality_disposition_id"], self._location_rows[1]["quality_disposition_id"])

    def test_two_concurrent_operations_use_one_applied_disposition(self):
        """两条线程对同一点位同时操作，三件套仍来自同一笔已兑现处置。"""
        entry = self._row(1)
        barrier = threading.Barrier(2)
        outcomes: list[str] = []

        def manual_clean() -> None:
            barrier.wait()
            self.service.run_action(1, "清洗数据")

        def device_mark() -> None:
            barrier.wait()
            decision = apply_device_signal_to_location(
                entry,
                device_code=DEVICE_CODE,
                device_status="已部署",
                battery="低电量",
            )
            outcomes.append(decision["decision"])

        with ThreadPoolExecutor(max_workers=2) as pool:
            manual_future = pool.submit(manual_clean)
            device_future = pool.submit(device_mark)
            manual_future.result()
            device_future.result()

        row = self._row(1)
        self.assertEqual(row["quality_source"], "manual")
        self.assertEqual(row["status"], "已清洗")
        self.assertTrue(row["pending"])
        self.assertFalse(row["abnormal"])

        # 位置记录上的三件套必须整体对得上它所指向的那笔已兑现处置，
        # 不能出现设备扫描的 abnormal 与人工清洗的 status 拼在一起。
        applied = [
            item for item in location_quality_history(1)
            if item["applied"]
        ]
        self.assertGreaterEqual(len(applied), 1)
        applied_id = row["quality_disposition_id"]
        final_disposition = get_disposition(applied_id)
        self.assertTrue(final_disposition["applied"])
        self.assertEqual(
            (final_disposition["status"], final_disposition["abnormal"], final_disposition["pending"]),
            (row["status"], row["abnormal"], row["pending"]),
        )
        self.assertEqual(final_disposition["operation"], "清洗数据")
        self.assertEqual(row["quality_source"], final_disposition["source"])
        self.assertEqual(self._row(1)["quality_revision"], len(applied))


class TestResendAndResample(LocationQualityCase):
    def test_concurrent_resend_records_first_abnormal_disposition_only(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(
                lambda _: check_device_signal_for_locations(DEVICE_CODE),
                range(4),
            ))

        first_only_counts = [result["marked_abnormal"] for result in results]
        self.assertEqual(sorted(first_only_counts), [0, 0, 0, 3])

        applied_ids = [
            disposition["id"]
            for location_id in (1, 2, 3)
            for disposition in location_quality_history(location_id)
            if disposition["applied"]
        ]
        self.assertEqual(len(applied_ids), 3, "同一次设备检查重发不得重复落库存")

        for location_id in (1, 2, 3):
            row = self._row(location_id)
            self.assertEqual(row["status"], "异常数据")
            self.assertTrue(row["abnormal"])
            self.assertFalse(row["pending"])
            self.assertEqual(row["quality_revision"], 1)
            self.assertEqual(len(location_quality_history(location_id)), 1)

    def test_resample_links_to_first_device_disposition(self):
        first = check_device_signal_for_locations(DEVICE_CODE)
        device_disposition_id = self._row(1)["quality_disposition_id"]
        self.assertIn(device_disposition_id, first["applied_disposition_ids"])

        entry, message = self.service.run_action(1, "重采样数据")
        self.assertIsNotNone(entry)

        row = self._row(1)
        self.assertEqual(
            (row["status"], row["abnormal"], row["pending"]),
            ("异常数据", True, False),
        )
        self.assertEqual(row["quality_disposition_id"], device_disposition_id)

        event = entry["last_action_disposition"]
        self.assertFalse(event["changed"])
        self.assertFalse(event["applied"])
        self.assertEqual(event["linked_disposition_id"], device_disposition_id)

        # 再次重发设备检查：首次处置不重复记，重采仍关联那一笔。
        resent = check_device_signal_for_locations(DEVICE_CODE)
        self.assertEqual(resent["marked_abnormal"], 0)
        self.assertEqual(resent["duplicate_location_ids"], [1, 2, 3])
        self.assertEqual(self._row(1)["quality_disposition_id"], device_disposition_id)

        applied = [
            item for item in location_quality_history(1)
            if item["applied"]
        ]
        self.assertEqual(len(applied), 1)
        self.assertEqual(applied[0]["id"], device_disposition_id)


class TestManualQualityOwnership(LocationQualityCase):
    def test_clean_then_annotate_writes_whole_triplet_from_each_disposition(self):
        entry, _ = self.service.run_action(1, "清洗数据")
        clean_disposition = entry["last_action_disposition"]
        self.assertTrue(clean_disposition["applied"])
        self.assertEqual(
            (self._row(1)["status"], self._row(1)["abnormal"], self._row(1)["pending"]),
            ("已清洗", False, True),
        )

        entry, _ = self.service.run_action(1, "标注异常")
        annotate_disposition = entry["last_action_disposition"]
        self.assertTrue(annotate_disposition["applied"])
        self.assertNotEqual(annotate_disposition["id"], clean_disposition["id"])
        self.assertEqual(annotate_disposition["previous_status"], "已清洗")
        self.assertEqual(
            (self._row(1)["status"], self._row(1)["abnormal"], self._row(1)["pending"]),
            ("已标注", True, True),
        )
        self.assertEqual(self._row(1)["quality_disposition_id"], annotate_disposition["id"])

        # 每笔处置的前后状态自洽，不存在跨来源拼接。
        for disposition in (clean_disposition, annotate_disposition):
            self.assertEqual(disposition["abnormal"], disposition["status"] in ("已标注", "异常数据"))
            self.assertEqual(
                disposition["pending"],
                disposition["status"] != "异常数据",
            )

    def test_repeat_same_action_does_not_claim_new_change(self):
        self.service.run_action(1, "清洗数据")
        entry, message = self.service.run_action(1, "清洗数据")
        self.assertIsNotNone(entry)
        self.assertIn("未变", message)

        applied = [item for item in location_quality_history(1) if item["applied"]]
        self.assertEqual(len(applied), 1)
        self.assertEqual(self._row(1)["quality_revision"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
