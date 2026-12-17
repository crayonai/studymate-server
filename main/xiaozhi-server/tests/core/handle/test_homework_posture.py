import asyncio
import json
import queue
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from core.handle.homeworkPosture import HomeworkPosture, REMINDER
from core.handle.receiveAudioHandle import no_voice_close_connect, startToChat
from core.providers.tools.device_mcp.mcp_client import MCPClient
from core.providers.tools.device_mcp.mcp_handler import handle_mcp_message


class HomeworkPostureTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.messages = []
        self.answers = iter(())
        self.camera_requested = asyncio.Event()
        self.tts = Mock(tts_text_queue=queue.Queue())
        self.conn = SimpleNamespace(
            config={},
            logger=Mock(),
            tts=self.tts,
            websocket=SimpleNamespace(send=self._send),
            features={"mcp": True},
            mcp_client=MCPClient(),
            calling=False,
            client_is_speaking=False,
            client_listen_mode="manual",
            need_bind=False,
            max_output_size=0,
            introduced_speakers=set(),
            headers={},
            close_after_chat=False,
            stop_event=asyncio.Event(),
            last_activity_time=0,
            session_id="test-device-session",
            sentence_id=None,
        )
        self.mode = self.conn.homework_posture = HomeworkPosture(self.conn)
        await self.conn.mcp_client.add_tool({"name": "self.camera.take_photo"})
        await self.conn.mcp_client.set_ready(True)
        self.addAsyncCleanup(self.mode.stop)

    async def _send(self, message):
        message = json.loads(message)
        self.messages.append(message)
        if message["type"] != "mcp" or message["payload"]["method"] != "tools/call":
            return

        self.camera_requested.set()
        answer = next(self.answers, None)
        if answer is not None:
            text = json.dumps({"success": True, "action": "RESPONSE", "response": answer})
            await handle_mcp_message(self.conn, self.conn.mcp_client, {
                "id": message["payload"]["id"],
                "result": {"content": [{"type": "text", "text": text}]},
            })

    async def test_voice_commands_control_a_single_task_and_suspend_idle_close(self):
        with patch.object(self.mode, "_run", wraps=self.mode._run) as run:
            await startToChat(self.conn, '{"speaker":"test", "content":"小智，开始做作业。"}')
            run.assert_called_once_with(30, 30 * 60)
        original_task = self.mode.task
        self.assertTrue(self.mode.active)
        self.tts.store_tts_text.assert_called_once_with(
            self.conn.sentence_id, "好，坐姿提醒已开启，每30秒检查一次，30分钟后自动结束。"
        )
        await startToChat(self.conn, "开始写作业")
        self.assertIs(self.mode.task, original_task)
        self.conn.last_activity_time = 1
        await no_voice_close_connect(self.conn, have_voice=False)
        self.assertFalse(self.conn.close_after_chat)
        await startToChat(self.conn, "结束作业")
        self.assertFalse(self.mode.active)
        self.assertTrue(original_task.cancelled())

    async def test_missing_camera_prevents_start(self):
        await self.conn.mcp_client.set_ready(False)
        self.assertTrue(await self.mode.handle_command("开始做作业"))
        self.assertFalse(self.mode.active)

    async def test_reminds_as_soon_as_one_photo_confirms_slumping(self):
        self.answers = iter(("明显趴桌。", "正常"))
        deadline = asyncio.get_running_loop().time() + 1
        await self.mode._check_posture(deadline)
        calls = [message["payload"] for message in self.messages if message["type"] == "mcp"]
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["params"]["name"], "self.camera.take_photo")
        self.tts.store_tts_text.assert_called_once_with(self.conn.sentence_id, REMINDER)

    async def test_only_clear_slumping_triggers_a_reminder(self):
        for answer in ("正常", "看不清", "无人"):
            with self.subTest(answer=answer):
                self.answers = iter((answer,))
                await self.mode._check_posture(asyncio.get_running_loop().time() + 1)
                self.tts.store_tts_text.assert_not_called()

    async def test_cancels_pending_camera_request(self):
        self.mode.task = asyncio.create_task(self.mode._run(0.01, 2))
        await asyncio.wait_for(self.camera_requested.wait(), timeout=1)
        self.assertTrue(self.conn.mcp_client.call_results)
        await self.mode.stop()
        self.assertFalse(self.conn.mcp_client.call_results)
        self.tts.store_tts_text.assert_not_called()

    async def test_keepalive_lasts_until_deadline(self):
        with patch("core.handle.homeworkPosture.KEEPALIVE_SECONDS", 0.01):
            self.mode.task = asyncio.create_task(self.mode._run(1, 0.04))
            await asyncio.wait_for(self.mode.task, timeout=1)
        self.assertFalse(self.mode.active)
        self.assertFalse(self.camera_requested.is_set())
        self.assertTrue(self.messages)
        self.assertTrue(all(
            message["payload"]["method"] == "notifications/heartbeat"
            for message in self.messages
        ))
