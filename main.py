# -*- coding: utf-8 -*-
import argparse
import configparser
import enum
import re
import sys
import threading
import time
import traceback
from concurrent.futures.thread import ThreadPoolExecutor
from dataclasses import dataclass, field
from queue import PriorityQueue
from threading import RLock
from typing import Any

from tqdm import tqdm

from api.answer import Tiku
from api.base import Chaoxing, Account, StudyResult
from api.exceptions import LoginError, InputFormatError
from api.logger import configure_console_logger, logger, workflow_log_prefix
from api.notification import Notification
from api.live import Live
from api.live_process import LiveProcessor

# 工作流(课程列表)解析: | ; 分隔不同工作流, 逗号分隔组内课程
GROUP_SPLIT_RE = re.compile(r"[|；;\n]")
COURSE_SPLIT_RE = re.compile(r"[,，\s]+")

class ChapterResult(enum.Enum):
    SUCCESS=0,
    ERROR=1,
    NOT_OPEN=2,
    PENDING=3


def log_error(func):
    def wrapper(*args, **kwargs):
        try:
            func(*args, **kwargs)
        except BaseException as e:
            logger.error(f"Error in thread {threading.current_thread().name}: {e}")
            traceback.print_exception(type(e), e, e.__traceback__)
            raise

    return wrapper


def str_to_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on"}


def split_course_groups(value: str) -> list[list[str]]:
    """把 '111,222 | 333' 拆成 [['111', '222'], ['333']]

    一个分组 = 一个课程列表 = 一条并发工作流
    """
    if not value:
        return []
    groups: list[list[str]] = []
    for chunk in GROUP_SPLIT_RE.split(str(value)):
        courses = [item.strip() for item in COURSE_SPLIT_RE.split(chunk) if item.strip()]
        if courses:
            groups.append(courses)
    return groups


def normalize_course_lists(
    raw_groups: list[list[str]], allow_duplicate: bool = False
) -> tuple[list[list[str]], list[str]]:
    """去空、组内去重、跨组去重（保留首次出现位置）

    Returns:
        (工作流列表, 警告信息列表)
    """
    warnings: list[str] = []
    flows: list[list[str]] = []
    first_seen: dict[str, int] = {}

    for index, group in enumerate(raw_groups, 1):
        cleaned: list[str] = []
        local_seen: set[str] = set()
        for course_id in group:
            course_id = str(course_id).strip()
            if not course_id or course_id in local_seen:
                continue
            local_seen.add(course_id)
            owner = first_seen.get(course_id)
            if owner is not None and not allow_duplicate:
                warnings.append(
                    f"课程 {course_id} 已属于工作流 {owner}, 已从工作流 {index} 去重"
                )
                continue
            first_seen.setdefault(course_id, index)
            cleaned.append(course_id)
        if cleaned:
            flows.append(cleaned)
        elif group:
            warnings.append(f"工作流 {index} 去重后为空, 已跳过")

    return flows, warnings


def distribute_jobs(jobs: int, flow_count: int, total_limit: int = 0) -> list[int]:
    """把每条工作流的章节并发数分配到各工作流

    total_limit<=0 时不限制, 每条工作流各自使用 jobs
    """
    jobs = max(1, int(jobs or 1))
    flow_count = max(1, int(flow_count or 1))
    if total_limit and total_limit > 0:
        total = min(jobs * flow_count, int(total_limit))
        base, extra = divmod(total, flow_count)
        return [max(1, base + (1 if i < extra else 0)) for i in range(flow_count)]
    return [jobs for _ in range(flow_count)]


@dataclass
class WorkflowResult:
    index: int
    name: str
    courses_total: int = 0
    courses_ok: int = 0
    failed_chapters: int = 0
    failed_courses: list[str] = field(default_factory=list)
    error: str | None = None

    def summary(self) -> str:
        text = (
            f"[{self.name}] 课程 {self.courses_ok}/{self.courses_total} 完成, "
            f"失败章节 {self.failed_chapters}"
        )
        if self.failed_courses:
            text += f", 未完成课程: {', '.join(self.failed_courses)}"
        if self.error:
            text += f", 异常: {self.error}"
        return text


def parse_args():
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description="Samueli924/chaoxing",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument("--use-cookies", action="store_true", help="使用cookies登录")

    parser.add_argument(
        "-c", "--config", type=str, default=None, help="使用配置文件运行程序"
    )
    parser.add_argument("-u", "--username", type=str, default=None, help="手机号账号")
    parser.add_argument("-p", "--password", type=str, default=None, help="登录密码")
    parser.add_argument(
        "-l", "--list", type=str, action="append", default=None,
        help="要学习的课程ID列表, 以 , 分隔; 可重复传入, 每次传入 = 一条独立工作流, 也可用 | 分隔多个工作流"
    )
    parser.add_argument(
        "-s", "--speed", type=float, default=1.0, help="视频播放倍速 (默认1, 最大2)"
    )
    parser.add_argument(
        "-j", "--jobs", type=int, default=4, help="每条工作流同时进行的章节数 (默认4, 如果一个章节有多个任务点，不会限制同时处理任务点的数量)"
    )
    parser.add_argument(
        "--total-jobs-limit", type=int, default=0,
        help="所有工作流的总章节并发上限 (默认0=不限制, >0时自动按工作流数量均摊)"
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="只解析并打印工作流/课程分配, 不登录也不学习"
    )

    parser.add_argument(
        "-v",
        "--verbose",
        "--debug",
        action="store_true",
        help="启用调试模式, 输出DEBUG级别日志",
    )
    parser.add_argument(
        "-a", "--notopen-action", type=str, default="retry", 
        choices=["retry", "ask", "continue"],
        help="遇到关闭任务点时的行为: retry-重试, ask-询问, continue-继续"
    )

    parser.add_argument("--auto-sign", action="store_true", help="自动签到")

    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="关闭答题缓存：每一题都重新问题库/模型，且结果不写入 cache.json",
    )

    parser.add_argument(
        "--redo-finished",
        action="store_true",
        help="强制重新处理平台标记为已完成的章节（用于补救保存但未提交的测验）",
    )

    # 在解析之前捕获 -h 的行为
    if len(sys.argv) == 2 and sys.argv[1] in {"-h", "--help"}:
        parser.print_help()
        sys.exit(0)

    return parser.parse_args()


def load_config_from_file(config_path):
    """从配置文件加载设置"""
    config = configparser.ConfigParser()
    config.read(config_path, encoding="utf8")
    
    common_config: dict[str, Any] = {}
    tiku_config: dict[str, Any] = {}
    notification_config: dict[str, Any] = {}
    
    # 检查并读取common节
    if config.has_section("common"):
        common_config = dict(config.items("common"))

        # 处理课程列表, 支持三种写法:
        #   course_list = 111,222                (旧写法, = 工作流 1)
        #   course_list_2 = 333 / course_list_3  (每个键一条工作流)
        #   course_lists = 111,222 | 333         (| 分隔工作流)
        raw_groups: list[list[str]] = []
        if common_config.get("course_list"):
            raw_groups += split_course_groups(common_config["course_list"])
        numbered: list[tuple[int, str]] = []
        for key in common_config:
            matched = re.fullmatch(r"course_list_(\d+)", key)
            if matched:
                numbered.append((int(matched.group(1)), key))
        for _, key in sorted(numbered):
            raw_groups += split_course_groups(common_config[key])
        if common_config.get("course_lists"):
            raw_groups += split_course_groups(common_config["course_lists"])

        allow_duplicate = str_to_bool(common_config.get("allow_duplicate_course", "false"))
        flows, flow_warnings = normalize_course_lists(raw_groups, allow_duplicate)
        for warning in flow_warnings:
            logger.warning(warning)
        common_config["course_lists"] = flows
        common_config["course_list"] = flows[0] if flows else None
        common_config["allow_duplicate_course"] = allow_duplicate

        if "total_jobs_limit" in common_config:
            common_config["total_jobs_limit"] = int(common_config["total_jobs_limit"] or 0)
        # 处理speed，将字符串转换为浮点数
        if "speed" in common_config:
            common_config["speed"] = float(common_config["speed"])
        if "jobs" in common_config:
            common_config["jobs"] = int(common_config["jobs"])
        # 处理notopen_action，设置默认值为retry
        if "notopen_action" not in common_config:
            common_config["notopen_action"] = "retry"
        if "use_cookies" in common_config:
            common_config["use_cookies"] = str_to_bool(common_config["use_cookies"])
        if "username" in common_config and common_config["username"] is not None:
            common_config["username"] = common_config["username"].strip()
        if "password" in common_config and common_config["password"] is not None:
            common_config["password"] = common_config["password"].strip()
        if "verbose" in common_config:
            common_config["verbose"] = str_to_bool(common_config["verbose"])
        if "redo_finished" in common_config:
            common_config["redo_finished"] = str_to_bool(common_config["redo_finished"])
        if "no_cache" in common_config:
            common_config["no_cache"] = str_to_bool(common_config["no_cache"])

    # 检查并读取tiku节
    if config.has_section("tiku"):
        tiku_config = dict(config.items("tiku"))
        # 处理数值类型转换
        for key in ["delay", "cover_rate"]:
            if key in tiku_config:
                tiku_config[key] = float(tiku_config[key])

    # 检查并读取notification节
    if config.has_section("notification"):
        notification_config = dict(config.items("notification"))
    
    return common_config, tiku_config, notification_config


def build_config_from_args(args):
    """从命令行参数构建配置"""
    raw_groups: list[list[str]] = []
    for item in (args.list or []):
        raw_groups += split_course_groups(item)
    flows, flow_warnings = normalize_course_lists(raw_groups, allow_duplicate=False)
    for warning in flow_warnings:
        logger.warning(warning)

    common_config = {
        "use_cookies": args.use_cookies,
        "username": args.username,
        "password": args.password,
        "course_lists": flows,
        "course_list": flows[0] if flows else None,
        "allow_duplicate_course": False,
        "speed": args.speed if args.speed else 1.0,
        "jobs": args.jobs,
        "total_jobs_limit": args.total_jobs_limit or 0,
        "notopen_action": args.notopen_action if args.notopen_action else "retry",
        "verbose": args.verbose,
        "dry_run": args.dry_run,
        "redo_finished": args.redo_finished,
        "no_cache": args.no_cache,
    }
    return common_config, {}, {}


def init_config():
    """初始化配置"""
    args = parse_args()

    if args.config:
        common_config, tiku_config, notification_config = load_config_from_file(args.config)
        if args.verbose:
            common_config["verbose"] = True
        if args.dry_run:
            common_config["dry_run"] = True
        if args.total_jobs_limit:
            common_config["total_jobs_limit"] = args.total_jobs_limit
        # 用 -c 读配置文件时, 命令行上的开关同样优先(与 build_config_from_args 的键保持一致)
        if args.no_cache:
            common_config["no_cache"] = True
        if args.redo_finished:
            common_config["redo_finished"] = True
        return common_config, tiku_config, notification_config
    else:
        return build_config_from_args(args)



def init_account(common_config) -> Account:
    """初始化账号 (未提供账号密码且不使用 cookies 时交互输入)"""
    username = common_config.get("username", "")
    password = common_config.get("password", "")
    use_cookies = common_config.get("use_cookies", False)

    # 如果没有提供用户名密码，从命令行获取
    if (not username or not password) and not use_cookies:
        username = input("请输入你的手机号, 按回车确认\n手机号:")
        password = input("请输入你的密码, 按回车确认\n密码:")

    return Account(username, password)


def init_tiku(tiku_config, common_config: dict | None = None) -> Tiku:
    """初始化题库 (全进程共享一个实例, 缓存/限速/token 池因此统一)"""
    tiku = Tiku()
    tiku.config_set(tiku_config)  # 载入配置
    tiku = tiku.get_tiku_from_config()  # 载入题库
    tiku.init_tiku()  # 初始化题库
    # 关闭答题缓存: 优先级 common_config(CLI --no-cache / [common] no_cache) > [tiku] no_cache。
    # 必须用 str_to_bool 归一化, 否则配置文件里的 "false" 是 truthy 字符串, 会把缓存误关掉。
    _no_cache = None
    if common_config is not None:
        _no_cache = common_config.get("no_cache")
    if _no_cache is None:
        _no_cache = tiku_config.get("no_cache")
    if str_to_bool(_no_cache):
        tiku.USE_CACHE = False
        logger.warning("已关闭答题缓存（--no-cache）：每题都会重新查询，结果不写入 cache.json")

    # 检查大模型连接（如果使用的是大模型题库）
    # 根据配置文件中的 provider 判断是否为大模型题库
    provider = tiku_config.get('provider', '')
    provider_list = [name.strip() for name in provider.split(',') if name.strip()]
    if any(name in ['AI', 'SiliconFlow'] for name in provider_list):
        check_connection = tiku_config.get('check_llm_connection', 'true').lower() == 'true'
        if check_connection:
            logger.info(f'正在验证大模型配置 (provider={provider})...')
            if not tiku.check_llm_connection():
                logger.error('大模型连接检查失败')
                choice = input('大模型连接检查失败，无法准确答题，是否继续运行？(Y/n): ').strip().lower()
                # 直接回车默认继续运行
                if choice not in ('', 'y', 'yes'):
                    raise RuntimeError('用户取消运行')
                logger.info('用户选择继续运行...')

    return tiku


def build_chaoxing(account: Account, tiku: Tiku, config: dict, index: int = 0,
                   name: str | None = None) -> Chaoxing:
    """为一条工作流创建独立的 Chaoxing 实例 (独立限速器 / 回滚状态)"""
    chaoxing = Chaoxing(account=account, tiku=tiku, query_delay=config.get("delay", 0))
    # 多工作流并行时用于区分进度条位置与日志前缀
    chaoxing.tqdm_position = index
    chaoxing.workflow_name = name or f"W{index + 1}"
    # 强制重做已完成章节（补救"已保存未提交"的测验）
    chaoxing.force_redo = bool(config.get("redo_finished", False))
    if chaoxing.force_redo:
        logger.warning("已开启 --redo-finished：平台标记为已完成的章节也会重新处理")
    return chaoxing


def init_chaoxing(common_config, tiku_config):
    """初始化超星实例 (兼容旧调用方式, 等价于单工作流)"""
    account = init_account(common_config)
    tiku = init_tiku(tiku_config, common_config)
    # 搜题间隔来自 [tiku] delay, 合并进 common_config 供 build_chaoxing 读取
    common_config["delay"] = tiku_config.get("delay", 0)
    return build_chaoxing(account, tiku, common_config, index=0)

def process_job(chaoxing: Chaoxing, course: dict, job: dict, job_info: dict, speed: float) -> StudyResult:
    """处理单个任务点"""
    # 视频任务
    if job["type"] == "video":
        logger.trace(f"识别到视频任务, 任务章节: {course['title']} 任务ID: {job['jobid']}")
        # 超星的接口没有返回当前任务是否为Audio音频任务
        video_result = chaoxing.study_video(
            course, job, job_info, _speed=speed, _type="Video"
        )
        if video_result.is_failure():
            logger.warning("当前任务非视频任务, 正在尝试音频任务解码")
            video_result = chaoxing.study_video(
                course, job, job_info, _speed=speed, _type="Audio")
        if video_result.is_failure():
            logger.warning(
                f"出现异常任务 -> 任务章节: {course['title']} 任务ID: {job['jobid']}, 已跳过"
            )
        return video_result
    # 文档任务
    elif job["type"] == "document":
        logger.trace(f"识别到文档任务, 任务章节: {course['title']} 任务ID: {job['jobid']}")
        return chaoxing.study_document(course, job)
    # 测验任务
    elif job["type"] == "workid":
        logger.trace(f"识别到章节检测任务, 任务章节: {course['title']}")
        return chaoxing.study_work(course, job, job_info)
    # 阅读任务
    elif job["type"] == "read":
        logger.trace(f"识别到阅读任务, 任务章节: {course['title']}")
        return chaoxing.study_read(course, job, job_info)
    # 直播任务
    elif job["type"] == "live":
        logger.trace(f"识别到直播任务, 任务章节: {course['title']} 任务ID: {job['jobid']}")
        try:
            # 准备直播所需参数
            defaults = {
                "userid": chaoxing.get_uid(),
                "clazzId": course.get("clazzId"),
                "knowledgeid": job_info.get("knowledgeid")
            }
            
            # 创建直播对象
            live = Live(
                attachment=job,
                defaults=defaults,
                course_id=course.get("courseId")
            )
            
            # 启动直播处理线程
            thread = threading.Thread(
                target=LiveProcessor.run_live,
                args=(live, speed),
                daemon=True
            )
            thread.start()
            thread.join()  # 等待直播处理完成
            return StudyResult.SUCCESS
        except Exception as e:
            logger.error(f"处理直播任务时出错: {str(e)}")
            return StudyResult.ERROR

    logger.error(f"未知任务类型: {job['type']}")
    return StudyResult.ERROR


@dataclass(order=True)
class ChapterTask:
    index: int
    point: dict[str, Any] = field(compare=False)
    result: ChapterResult = field(default=ChapterResult.PENDING, compare=False)
    tries: int = field(default=0, compare=False)

class JobProcessor:
    STOP_POINT = {"__stop__": True}

    def __init__(self, chaoxing: Chaoxing, course: dict[str, Any], tasks: list[ChapterTask], config: dict[str, Any]):
        if "jobs" not in config or not config["jobs"]:
            config["jobs"] = 4
        
        self.chaoxing = chaoxing
        self.course = course
        self.speed = config["speed"]
        self.max_tries = 5
        self.tasks = tasks
        self.failed_tasks: list[ChapterTask] = []
        self.task_queue: PriorityQueue[ChapterTask] = PriorityQueue()
        self.retry_queue: PriorityQueue[ChapterTask] = PriorityQueue()
        self.wait_queue: PriorityQueue[ChapterTask] = PriorityQueue()
        self.threads: list[threading.Thread] = []
        self.retry_worker: threading.Thread | None = None
        self.worker_num = config["jobs"]
        self.config = config

    def _stop_task(self) -> ChapterTask:
        return ChapterTask(index=sys.maxsize, point=self.STOP_POINT)

    @staticmethod
    def _is_stop_task(task: ChapterTask) -> bool:
        return task.point.get("__stop__") is True

    def run(self):
        for task in self.tasks:
            self.task_queue.put(task)

        for i in range(self.worker_num):
            thread = threading.Thread(target=self.worker_thread, daemon=True)
            self.threads.append(thread)
            thread.start()

        self.retry_worker = threading.Thread(target=self.retry_thread, daemon=True)
        self.retry_worker.start()

        self.task_queue.join()

        self.retry_queue.put(self._stop_task())
        for _ in self.threads:
            self.task_queue.put(self._stop_task())

        for thread in self.threads:
            thread.join()
        if self.retry_worker:
            self.retry_worker.join()


    @log_error
    def worker_thread(self):
        # tqdm 的锁在 main() 中全局设置一次, 这里不再重复设置, 避免多工作流互相覆盖
        # 章节级日志产生在本线程, 需要带上所属工作流前缀
        prefix = getattr(self.chaoxing, "workflow_name", "")
        if prefix:
            with workflow_log_prefix(f"[{prefix}]"):
                self._worker_loop()
        else:
            self._worker_loop()

    def _worker_loop(self):
        while True:
            task = self.task_queue.get()
            if self._is_stop_task(task):
                self.task_queue.task_done()
                logger.debug("Queue worker stopped")
                return

            try:
                task.result = process_chapter(self.chaoxing, self.course, task.point, self.speed)
            except Exception as e:
                # 保证异常时也 task_done()，否则 task_queue.join() 会永久阻塞（例如题库 TOKEN 用完）
                logger.error(
                    "章节处理异常: {} -> {}: {}",
                    task.point.get("title", "未知章节"), type(e).__name__, e,
                )
                logger.debug(traceback.format_exc())
                self.failed_tasks.append(task)
                self.task_queue.task_done()
                continue

            match task.result:
                case ChapterResult.SUCCESS:
                    logger.debug("Task success: {}", task.point["title"])
                    self.task_queue.task_done()
                    logger.debug(f"unfinished task: {self.task_queue.unfinished_tasks}")

                case ChapterResult.NOT_OPEN:
                    if self.config["notopen_action"] == "continue":
                        logger.warning("章节未开启: {}, 正在跳过", task.point["title"])
                        self.task_queue.task_done()
                        continue

                    task.tries += 1
                    if task.tries >= self.max_tries:
                        logger.error(
                            "章节未开启: {} 可能由于上一章节的章节检测未完成, 也可能由于该章节因为时效已关闭，"
                            "请手动检查完成并提交再重试。或者在配置中配置(自动跳过关闭章节/开启题库并启用提交)"
                        , task.point["title"])
                        self.task_queue.task_done()
                        continue

                    # self.wait_queue.put(task)
                    self.retry_queue.put(task)

                case ChapterResult.ERROR:
                    task.tries += 1
                    logger.warning("Retrying task {} ({}/{} attempts)", task.point["title"], task.tries,
                                   self.max_tries)
                    if task.tries >= self.max_tries:
                        logger.error("Max retries reached for task: {}", task.point["title"])
                        self.failed_tasks.append(task)
                        self.task_queue.task_done()
                        continue
                    self.retry_queue.put(task)

                case _:
                    logger.error("Invalid task state {} for task {}", task.result, task.point["title"])
                    self.failed_tasks.append(task)
                    self.task_queue.task_done()

    @log_error
    def retry_thread(self):
        while True:
            task = self.retry_queue.get()
            if self._is_stop_task(task):
                self.retry_queue.task_done()
                return
            self.task_queue.put(task)
            # task_done is not called when a task failed and needs to be retried so if is reinserted into the queue,
            # the task num will increase by one and become more than the real task number
            self.task_queue.task_done()
            self.retry_queue.task_done()
            time.sleep(1) # TODO: Replace with a configurable wait time


def process_chapter(chaoxing: Chaoxing, course:dict[str, Any], point:dict[str, Any], speed:float) -> ChapterResult:
    """处理单个章节"""
    logger.info(f'当前章节: {point["title"]}')
    if point["has_finished"] and not getattr(chaoxing, "force_redo", False):
        logger.info(f'章节：{point["title"]} 已完成所有任务点')
        return ChapterResult.SUCCESS
    
    # 随机等待，避免请求过快
    chaoxing.rate_limiter.limit_rate(random_time=True,random_min=0, random_max=0.2)
    
    # 获取当前章节的所有任务点
    job_info = None
    jobs, job_info = chaoxing.get_job_list(course, point)

    # 发现未开放章节, 根据配置处理
    if job_info.get("notOpen", False):
        return ChapterResult.NOT_OPEN

    # 强制重做模式：已完成的章节只处理测验（workid），不重看视频/文档
    if getattr(chaoxing, "force_redo", False) and point["has_finished"]:
        work_jobs = [j for j in jobs if j.get("type") == "workid"]
        if not work_jobs:
            logger.info(f'章节：{point["title"]} 没有测验任务，跳过')
            return ChapterResult.SUCCESS
        logger.info(f'章节：{point["title"]} 发现 {len(work_jobs)} 个测验任务，开始重做')
        jobs = work_jobs

    # 已经默认处理空任务，此处不需要判断
    if not jobs:
        pass

    # TODO: 个别章节很恶心，多到5个点，可以并行处理，将来会让不同课程不同章节的所有任务点共享一个队列，从而实现全局并行
    job_results:list[StudyResult]=[]
    workflow_name = getattr(chaoxing, "workflow_name", "")

    def _process_one(job):
        # 任务点在 executor 的新线程里执行, 需要单独设置工作流日志前缀
        if workflow_name:
            with workflow_log_prefix(f"[{workflow_name}]"):
                return process_job(chaoxing, course, job, job_info, speed)
        return process_job(chaoxing, course, job, job_info, speed)

    with ThreadPoolExecutor(max_workers=5) as executor:
        for result in executor.map(_process_one, jobs):
            job_results.append(result)
    
    for result in job_results:
        if result.is_failure():
            return ChapterResult.ERROR

    return ChapterResult.SUCCESS



def process_course(chaoxing: Chaoxing, course:dict[str, Any], config: dict) -> int:
    """处理单个课程, 返回失败章节数

    全局 tqdm 设置(format_sizeof / set_lock)已移到 main() 中只设置一次,
    否则多条工作流并行时会互相覆盖。
    """
    logger.info(f"开始学习课程: {course['title']}")
    
    # 获取当前课程的所有章节
    point_list = chaoxing.get_course_point(
        course["courseId"], course["clazzId"], course["cpi"]
    )

    # 为了支持课程任务回滚, 采用下标方式遍历任务点
    tasks=[]

    for i, point in enumerate(point_list["points"]):
        task = ChapterTask(point=point, index=i)
        tasks.append(task)
    p = JobProcessor(chaoxing, course, tasks, config)
    p.run()

    failed_count = len(p.failed_tasks)
    if failed_count:
        logger.warning(f"课程 {course['title']} 存在 {failed_count} 个失败章节")
    return failed_count


def run_workflow(index: int, name: str, courses: list[dict[str, Any]],
                 chaoxing: Chaoxing, config: dict) -> WorkflowResult:
    """运行一条工作流(一个课程列表), 异常只影响本工作流"""
    result = WorkflowResult(index=index, name=name, courses_total=len(courses))
    # 防御性回写: 保证本工作流所有线程的日志前缀都指向正确的名称
    chaoxing.workflow_name = name
    with workflow_log_prefix(f"[{name}]"):
        logger.info(f"工作流启动, 课程数量: {len(courses)}")
        for course in courses:
            title = course.get("title", str(course.get("courseId", "")))
            try:
                failed = process_course(chaoxing, course, config)
            except Exception as e:
                logger.error(f"课程处理异常 {title}: {type(e).__name__}: {e}")
                logger.debug(traceback.format_exc())
                result.failed_courses.append(title)
                result.error = f"{type(e).__name__}: {e}"
                continue
            result.failed_chapters += failed
            if failed:
                result.failed_courses.append(title)
            else:
                result.courses_ok += 1
        logger.info(f"工作流结束, 完成 {result.courses_ok}/{result.courses_total}, "
                    f"失败章节 {result.failed_chapters}")
    return result

def filter_courses(all_course, course_list):
    """过滤要学习的课程"""
    if not course_list:
        # 手动输入要学习的课程ID列表
        print("*" * 10 + "课程列表" + "*" * 10)
        for course in all_course:
            print(f"ID: {course['courseId']} 课程名: {course['title']}")
        print("*" * 28)
        try:
            course_list = input(
                "请输入想要学习的课程列表,以逗号分隔,例: 2151141,189191,198198\n"
            ).split(",")
        except Exception as e:
            raise InputFormatError("输入格式错误") from e
    course_list = [str(course_id).strip() for course_id in course_list if str(course_id).strip()]
    if not course_list:
        logger.warning("未指定课程ID，将学习全部课程")
        return all_course

    # 筛选需要学习的课程
    course_task = []
    course_ids = []
    for course in all_course:
        if course["courseId"] in course_list and course["courseId"] not in course_ids:
            course_task.append(course)
            course_ids.append(course["courseId"])
    
    if not course_task:
        raise InputFormatError(f"未找到指定课程ID: {', '.join(course_list)}")
    
    return course_task


def format_time(num, suffix='', divisor=''):
    total_time = round(num)
    sec = total_time % 60
    mins = (total_time % 3600) // 60
    hrs = total_time // 3600

    if hrs > 0:
        return f"{hrs:02d}:{mins:02d}:{sec:02d}"

    return f"{mins:02d}:{sec:02d}"


def print_dry_run(flows: list[list[str]], config: dict):
    """--dry-run: 只打印解析出的工作流与并发分配"""
    print("课程列表解析结果（未登录、未执行）:")
    if not flows:
        print("  未配置任何课程列表: 启动后将交互输入单个课程列表 (= 1 条工作流)")
        return
    for i, group in enumerate(flows, 1):
        print(f"  工作流 {i}: {', '.join(group)}")
    jobs = int(config.get("jobs") or 4)
    limit = int(config.get("total_jobs_limit") or 0)
    per_jobs = distribute_jobs(jobs, len(flows), limit)
    detail = ", ".join(f"W{i + 1} 分到 {job} 章节并发" for i, job in enumerate(per_jobs))
    limit_text = f", total_jobs_limit={limit}" if limit else ""
    print(f"并发: {len(flows)} 条工作流, jobs={jobs}{limit_text} -> {detail}")


def plan_flows(all_course: list[dict], flows: list[list[str]]) -> list[tuple[int, list[dict]]]:
    """为每条工作流分别过滤课程, 单条工作流失败不影响其他工作流

    Returns:
        [(工作流编号(1-based), 课程列表), ...]
    """
    plans: list[tuple[int, list[dict]]] = []
    errors: list[str] = []
    for index, group in enumerate(flows, 1):
        try:
            courses = filter_courses(all_course, group)
        except InputFormatError as e:
            logger.error(f"工作流 {index} 课程过滤失败: {e}")
            errors.append(str(e))
            continue
        if courses:
            plans.append((index, courses))
    if not plans and errors:
        raise InputFormatError("; ".join(errors))
    return plans


def main():
    """主程序入口"""
    notification = None
    _tqdm_format_sizeof = None
    try:
        # 初始化配置
        common_config, tiku_config, notification_config = init_config()
        configure_console_logger("DEBUG" if common_config.get("verbose", False) else "INFO")
        
        # 强制播放按照配置文件调节
        common_config["speed"] = min(2.0, max(1.0, common_config.get("speed", 1.0)))
        common_config["notopen_action"] = common_config.get("notopen_action", "retry")

        flow_course_ids = common_config.get("course_lists") or []
        total_jobs_limit = int(common_config.get("total_jobs_limit") or 0)

        # 只解析配置, 不登录不学习
        if common_config.get("dry_run"):
            print_dry_run(flow_course_ids, common_config)
            return

        # 初始化账号与题库 (题库全进程共享一个实例)
        account = init_account(common_config)
        tiku = init_tiku(tiku_config, common_config)
        # 搜题间隔来自 [tiku] delay, 合并进 common_config 供 build_chaoxing 读取
        common_config["delay"] = tiku_config.get("delay", 0)

        # 第一条工作流复用主实例, 登录/课程列表也只在这里做一次
        chaoxing = build_chaoxing(account, tiku, common_config, index=0, name="W1")
        
        # 设置外部通知
        notification = Notification()
        notification.config_set(notification_config)
        notification = notification.get_notification_from_config()
        notification.init_notification()
        
        # 检查当前登录状态
        _login_state = chaoxing.login(login_with_cookies=common_config.get("use_cookies", False))
        if not _login_state["status"]:
            raise LoginError(_login_state["msg"])
        
        # 获取所有的课程列表
        all_course = chaoxing.get_course_list()

        # 每条工作流(课程列表)分别过滤课程; 未配置时保持原行为: 交互输入单个列表
        if flow_course_ids:
            flow_plans = plan_flows(all_course, flow_course_ids)
        else:
            flow_plans = [(1, filter_courses(all_course, None))]

        flow_count = len(flow_plans)
        per_jobs = distribute_jobs(common_config.get("jobs") or 4, flow_count, total_jobs_limit)

        # 全局 tqdm 设置只做一次 (多工作流并行时避免互相覆盖)
        tqdm.set_lock(RLock())
        _tqdm_format_sizeof = tqdm.format_sizeof
        tqdm.format_sizeof = format_time

        logger.info(
            f"课程列表过滤完毕, 工作流数量: {flow_count}, "
            f"课程任务总数量: {sum(len(courses) for _, courses in flow_plans)}"
        )
        logger.info("并发分配: " + ", ".join(
            f"W{flow_no} {len(flow_plans[position][1])}门课程/{per_jobs[position]}章节并发"
            for position, (flow_no, _) in enumerate(flow_plans)
        ))

        # 每条工作流一个线程, 各自独立的 Chaoxing 实例(独立限速器/回滚状态), 共享已登录会话与题库
        results: list[WorkflowResult] = []
        results_lock = threading.Lock()

        def _run(flow_no: int, courses: list[dict], flow_config: dict, flow_chaoxing: Chaoxing):
            result = run_workflow(flow_no, f"W{flow_no}", courses, flow_chaoxing, flow_config)
            with results_lock:
                results.append(result)

        threads: list[threading.Thread] = []
        for position, (flow_no, courses) in enumerate(flow_plans):
            name = f"W{flow_no}"
            flow_config = dict(common_config, jobs=per_jobs[position])
            if position == 0:
                flow_chaoxing = chaoxing
                flow_chaoxing.workflow_name = name
            else:
                # position 用作 tqdm 进度条行号, 保持连续; name 保持与配置中的工作流编号一致
                flow_chaoxing = build_chaoxing(account, tiku, flow_config, index=position, name=name)
            thread = threading.Thread(
                target=_run,
                args=(flow_no, courses, flow_config, flow_chaoxing),
                name=f"workflow-{flow_no}",
                daemon=True,
            )
            threads.append(thread)
            thread.start()

        for thread in threads:
            thread.join()

        results.sort(key=lambda item: item.index)
        summary = "\n".join(result.summary() for result in results)
        logger.info(f"所有课程学习任务已完成\n{summary}")
        notification.send("chaoxing : 所有课程学习任务已完成\n" + summary)
        
    except SystemExit as e:
        if e.code != 0:
            logger.error(f"错误: 程序异常退出, 返回码: {e.code}")
        sys.exit(e.code)
    except KeyboardInterrupt as e:
        logger.error(f"错误: 程序被用户手动中断, {e}")
    except BaseException as e:
        logger.error(f"错误: {type(e).__name__}: {e}")
        logger.error(traceback.format_exc())
        try:
            if notification is not None:
                notification.send(f"chaoxing : 出现错误 {type(e).__name__}: {e}\n{traceback.format_exc()}")
        except Exception:
            pass  # 如果通知发送失败，忽略异常
        raise e
    finally:
        if _tqdm_format_sizeof is not None:
            tqdm.format_sizeof = _tqdm_format_sizeof


if __name__ == "__main__":
    main()
