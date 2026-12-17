import asyncio
import json
import time
import uuid

from core.handle.intentHandler import speak_txt
from core.handle.sendAudioHandle import send_stt_message, send_tts_message
from core.providers.tools.device_mcp.mcp_handler import call_mcp_tool, send_mcp_message
from core.utils.util import remove_punctuation_and_length, sanitize_tool_name


TAG = __name__
CAMERA_TOOL = sanitize_tool_name("self.camera.take_photo")
START_COMMANDS = {"开始做作业", "开始写作业", "开启坐姿提醒"}
STOP_COMMANDS = {"结束作业", "停止坐姿提醒", "关闭坐姿提醒"}
QUESTION = (
    "判断画面里主要人物是否明显趴在桌上。正常低头写字属于正常。"
    "只返回以下一个词，不作补充：正常、明显趴桌、无人、看不清。"
    "如果头部或桌沿被遮挡、光线不足或无法确认姿势，返回看不清。"
)
REMINDER = "我们坐直一点，眼睛离本子远一点吧。"
DEFAULT_INTERVAL_SECONDS = 30
KEEPALIVE_SECONDS = 45
RECENT_VOICE_SECONDS = 2


class HomeworkPosture:
    def __init__(self, conn):
        self.conn = conn
        self.task = None

    @property
    def active(self):
        return self.task is not None and not self.task.done()

    async def stop(self):
        task = self.task
        if task is not None:
            self.task = None
            self.conn.last_activity_time = time.time() * 1000
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def handle_command(self, text):
        _, command = remove_punctuation_and_length(text)
        command = command.removeprefix("小智小智").removeprefix("小智")
        if command not in START_COMMANDS and command not in STOP_COMMANDS:
            return False

        conn = self.conn
        if command in STOP_COMMANDS:
            was_active = self.active
            await self.stop()
            reply = "好，坐姿提醒已结束。" if was_active else "坐姿提醒还没有开启。"
        else:
            reply = await self._start()

        if conn.tts is not None:
            await self._speak(reply, command)
        return True

    async def _start(self):
        conn = self.conn
        camera = getattr(conn, "mcp_client", None)
        if (
            camera is None
            or not await camera.is_ready()
            or not camera.has_tool(CAMERA_TOOL)
        ):
            return "摄像头还没准备好，暂时无法开启坐姿提醒。"
        if self.active:
            return "坐姿提醒已经开启了。"
        if conn.tts is None or conn.calling or conn.stop_event.is_set():
            return "现在无法开启坐姿提醒，请稍后再试。"

        settings = conn.config.get("homework_posture", {})
        if not isinstance(settings, dict):
            settings = {}
        interval_minutes = settings.get("interval_minutes")
        interval_seconds = DEFAULT_INTERVAL_SECONDS
        if type(interval_minutes) is int:
            interval_seconds = interval_minutes * 60
        duration = settings.get("duration_minutes", 30)
        if (
            type(duration) is not int
            or (interval_minutes is not None and type(interval_minutes) is not int)
            or not 0 < interval_seconds < duration * 60
        ):
            conn.logger.bind(tag=TAG).warning("坐姿提醒的间隔和时长配置无效，使用默认值")
            interval_seconds, duration = DEFAULT_INTERVAL_SECONDS, 30

        conn.close_after_chat = False
        self.task = asyncio.create_task(self._run(interval_seconds, duration * 60))
        minutes, seconds = divmod(interval_seconds, 60)
        interval_label = f"{interval_seconds}秒" if seconds else f"{minutes}分钟"
        return f"好，坐姿提醒已开启，每{interval_label}检查一次，{duration}分钟后自动结束。"

    async def _run(self, interval, duration):
        conn = self.conn
        loop = asyncio.get_running_loop()
        started = loop.time()
        deadline = started + duration
        next_check = started + interval
        next_keepalive = started + KEEPALIVE_SECONDS
        try:
            while not conn.stop_event.is_set():
                wake_at = min(deadline, next_check, next_keepalive)
                await asyncio.sleep(max(0, wake_at - loop.time()))
                now = loop.time()
                if now >= deadline:
                    return
                if now >= next_keepalive:
                    # 固件用收到的应用消息更新时间戳。保活消息不执行工具。
                    await send_mcp_message(conn, {
                        "jsonrpc": "2.0",
                        "method": "notifications/heartbeat",
                    })
                    next_keepalive = now + KEEPALIVE_SECONDS
                if now >= next_check:
                    try:
                        await self._check_posture(deadline)
                    except Exception as error:
                        conn.logger.bind(tag=TAG).warning(
                            f"坐姿检查失败: {type(error).__name__}"
                        )
                    # 网络慢或设备忙时，跳过错过的时间点。
                    next_check += interval * (int((loop.time() - next_check) / interval) + 1)
        finally:
            if self.task is asyncio.current_task():
                self.task = None
                conn.last_activity_time = time.time() * 1000

    def _device_busy(self, sentence_id):
        conn = self.conn
        return (
            conn.stop_event.is_set()
            or conn.calling
            or conn.client_is_speaking
            or time.time() * 1000 - conn.last_activity_time < RECENT_VOICE_SECONDS * 1000
            or conn.sentence_id != sentence_id
        )

    async def _check_posture(self, deadline):
        sentence_id = self.conn.sentence_id
        loop = asyncio.get_running_loop()
        if self._device_busy(sentence_id) or not await self._is_slumped(deadline):
            return
        if loop.time() < deadline and not self._device_busy(sentence_id):
            await self._speak(REMINDER)

    async def _is_slumped(self, deadline):
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            return False
        conn = self.conn
        raw = await call_mcp_tool(
            conn,
            conn.mcp_client,
            CAMERA_TOOL,
            {"question": QUESTION},
            timeout=min(30, remaining),
        )
        result = json.loads(raw)
        if not isinstance(result, dict) or result.get("success") is not True:
            return False
        answer = result.get("response")
        return isinstance(answer, str) and answer.strip().rstrip("。！.! ") == "明显趴桌"

    async def _speak(self, text, command=None):
        conn = self.conn
        sentence_id = uuid.uuid4().hex
        conn.sentence_id = sentence_id
        conn.client_abort = False
        conn.client_is_speaking = True
        if command is None:
            await send_tts_message(conn, "start")
        else:
            await send_stt_message(conn, command)
        if conn.sentence_id == sentence_id and not conn.client_abort:
            speak_txt(conn, text, add_to_dialogue=False)
