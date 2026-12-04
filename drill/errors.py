"""领域异常与 HTTP 状态映射。"""


class DrillError(Exception):
    """所有演练领域错误的基类。"""

    http_status = 400
    code = "DRILL_ERROR"


class ValidationError(DrillError):
    http_status = 400
    code = "VALIDATION_ERROR"


class ConflictError(DrillError):
    http_status = 409
    code = "CONFLICT"


class NotFoundError(DrillError):
    http_status = 404
    code = "NOT_FOUND"


class RetirementStateError(DrillError):
    """退役操作状态不允许当前动作。"""

    http_status = 409
    code = "RETIREMENT_STATE"


class SwitchBusy(DrillError):
    """切换窗口内短等超时，增量尚未入账，客户端可重试。"""

    http_status = 503
    code = "SWITCH_IN_PROGRESS"

    def __init__(self, wait_timeout_ms: int):
        super().__init__(
            f"分片切换仍在进行，短等 {wait_timeout_ms}ms 后仍未完成；"
            "本次上报未入账，请稍后用同一 event_id 重试"
        )
        self.wait_timeout_ms = wait_timeout_ms


class RetirementFault(DrillError):
    """退役流程中注入或发生的可回滚故障。"""

    http_status = 500
    code = "RETIREMENT_FAULT"
