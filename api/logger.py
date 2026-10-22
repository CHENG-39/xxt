from contextlib import contextmanager
import threading
import sys

from loguru import logger
from tqdm import tqdm

tqdm_stream = sys.stderr

# 工作流日志前缀: 多课程列表并行时, 用 [W1]/[W2] 区分不同工作流的日志
_log_ctx = threading.local()


@contextmanager
def workflow_log_prefix(prefix: str):
    old = getattr(_log_ctx, "prefix", "")
    _log_ctx.prefix = prefix
    try:
        yield
    finally:
        _log_ctx.prefix = old


def _apply_prefix(record):
    # loguru 0.7 的 add() 没有 patch 参数, 用 filter 在调用线程同步改写 message
    if not record.get("_workflow_prefix_done"):
        prefix = getattr(_log_ctx, "prefix", "")
        if prefix:
            record["message"] = f"{prefix} {record['message']}"
        record["_workflow_prefix_done"] = True
    return True


def tqdm_sink(msg):
    tqdm.write(msg.rstrip(), file=tqdm_stream)
    tqdm_stream.flush()

logger.remove()
_console_handler_id = logger.add(tqdm_sink, colorize=True, enqueue=True, level="INFO", filter=_apply_prefix)
logger.add("chaoxing.log", rotation="10 MB", level="TRACE", filter=_apply_prefix)


def configure_console_logger(level: str = "INFO"):
    global _console_handler_id
    logger.remove(_console_handler_id)
    _console_handler_id = logger.add(tqdm_sink, colorize=True, enqueue=True, level=level, filter=_apply_prefix)
