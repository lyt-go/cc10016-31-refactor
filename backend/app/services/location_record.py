"""__NAME__领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.location_quality import apply_manual_location_quality


class LocationRecordService(BaseModuleService):
    MODULE = "location_record"
    ENTITY = "位置数据"
    OPERATION_TERM = "清洗数据"
    LIST_FIELDS = ["设备编号", "经纬度", "海拔高度", "移动速度", "温度读数", "记录时间", "数据来源", "备注说明"]
    REQUIRED_FIELDS = ["设备编号", "经纬度", "海拔高度"]
    STATUS_ORDER = ["已接收", "已清洗", "已标注", "异常数据"]
    ACTION_RULES = {"清洗数据": "已清洗", "标注异常": "已标注", "重采样数据": "异常数据"}
    NEGATIVE_ACTIONS = []

    def run_action(self, entry_id: int, action: str):
        """清洗与标注走位置质量处置，与设备信号检查共用同一判断。"""
        from app.store import store

        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        if action not in self.ACTION_RULES:
            return None, f"动作「{action}」不属于{self.MODULE}可执行范围"

        disposition = apply_manual_location_quality(entry, action)
        if disposition is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"

        # 返回给调用方的处置结论不写进仓库行，避免污染列表与导出数据；
        # 库里只保留处置编号、来源、操作和时间等可追溯字段。
        view = dict(entry)
        view["last_action_disposition"] = disposition
        if not disposition.get("applied"):
            return view, f"{self.ENTITY}已{action}，位置状态未变"
        return view, f"{self.ENTITY}已{action}"
