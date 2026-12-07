"""在独立解释器中验证真实管理接口，避免加载本机配置及污染其他测试的模块桩。"""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = r'''
import asyncio, json, os, sqlite3, sys
from html.parser import HTMLParser
from collections import Counter
from unittest.mock import AsyncMock, patch
sys.path.insert(0, sys.argv[1])
import main, model_loader
from fastapi.testclient import TestClient
from call_tracker import CallTraceTracker
from live_tracker import live_tracker
from metrics_store import metrics_store
from models import OpenAIRequest
from resumable import DetachedRequest, pump_stream, resumable_store

async def seed():
    records = []
    for name in ('fixture-one', 'fixture-two'):
        buf, _ = await resumable_store.create_if_absent(name, model='本地测试模型')
        async def body():
            await asyncio.Event().wait()
            yield 'data: [DONE]\n\n'
        task = asyncio.create_task(pump_stream(buf, body()))
        resumable_store.register_pump(buf.id, task, expected=buf)
        records.append(buf.meta())
    return records

with patch.object(model_loader, 'refresh_models_config_cache', AsyncMock(return_value=True)):
    with TestClient(main.app) as client:
        assert client.get('/api/tasks').status_code == 401
        assert client.post('/api/live/missing/abort').status_code == 401
        assert client.get('/api/records').status_code == 401
        assert client.post('/api/records/clear').status_code == 401
        assert client.post('/api/tasks/fixture-one/cancel', json={'attempt_id': 'unknown'}).status_code == 401
        assert client.post('/api/login', json={'password': os.environ['API_KEY']}).status_code == 200
        assert client.get('/api/records').json()['records'] == []
        html = client.get('/').text
        class DashboardParser(HTMLParser):
            def __init__(self):
                super().__init__()
                self.ids, self.tabs = [], []
            def handle_starttag(self, tag, attrs):
                attrs = dict(attrs)
                if attrs.get('id'):
                    self.ids.append(attrs['id'])
                if attrs.get('data-tab'):
                    self.tabs.append(attrs['data-tab'])
        parser = DashboardParser()
        parser.feed(html)
        assert parser.tabs == ['overview', 'channel', 'params', 'tasks', 'logs'] * 2
        assert all(count == 1 for count in Counter(parser.ids).values()), '控制台存在重复控件 ID'
        assert '后台任务' in html and 'panel-tasks' in parser.ids
        assert '调用记录' in html and 'logsSubTerminal' in parser.ids
        assert 'prefill_cot_guard' in parser.ids
        assert 'express_priority_paygo_enabled' in parser.ids
        timeout_key = 'resumable_upstream_timeout_seconds'
        assert timeout_key in parser.ids
        assert client.get('/static/app.js').status_code == 200
        assert '首包产出前若前端主动停止' not in html
        first, second = client.portal.call(seed)
        original = client.portal.call(resumable_store.get, first['id'])
        original_deadline = original._deadline
        assert client.get('/api/settings').json()[timeout_key] == original._timeout_seconds == 750
        updated = client.post('/api/settings', json={timeout_key: 1200.5})
        assert updated.status_code == 200 and updated.json()[timeout_key] == 1200.5
        for invalid in (0, -1, '', 'Infinity', 'NaN', True, None, {}):
            assert client.post('/api/settings', json={timeout_key: invalid}).status_code == 422
        assert client.get('/api/settings').json()[timeout_key] == 1200.5
        assert original._deadline == original_deadline and original._timeout_seconds == 750
        async def add_private_error():
            buf = await resumable_store.get(first['id'])
            buf.error = '不应出现在任务列表的异常正文或凭据'
        client.portal.call(add_private_error)
        response = client.get('/api/tasks')
        assert response.status_code == 200
        data = response.json()
        assert data['enabled'] is True and len(data['tasks']) == 2
        assert '不应出现' not in json.dumps(data, ensure_ascii=False)
        assert all('attempt_id' in task and 'phase' in task for task in data['tasks'])
        assert client.post('/api/tasks/fixture-one/cancel', json={'attempt_id': 'stale'}).status_code == 409
        assert client.post('/api/tasks/missing/cancel', json={'attempt_id': 'unknown'}).status_code == 404
        cancelled = client.post('/api/tasks/fixture-one/cancel', json={'attempt_id': first['attempt_id']})
        assert cancelled.status_code == 200 and cancelled.json()['status'] == 'cancelled'
        again = client.post('/api/tasks/fixture-one/cancel', json={'attempt_id': first['attempt_id']})
        assert again.json()['status'] == 'finished'
        tasks = {task['id']: task for task in client.get('/api/tasks').json()['tasks']}
        assert tasks[first['id']]['status_code'] == 499
        assert tasks[second['id']]['status'] == 'running'
        replacement, created = client.portal.call(resumable_store.create_if_absent, first['id'])
        assert created and replacement.attempt_id != first['attempt_id']
        assert replacement._timeout_seconds == 1200.5
        stale = client.post('/api/tasks/fixture-one/cancel', json={'attempt_id': first['attempt_id']})
        assert stale.status_code == 409 and replacement.status == 'running'

        async def bind_live(identity):
            buf = await resumable_store.get(identity)
            tracker = CallTraceTracker(OpenAIRequest(model=buf.model, messages=[]), 'express')
            detached = DetachedRequest(None, buf)
            live_tracker.register_cancel_callback(tracker.req_id, detached.cancel_from_console)
            return tracker

        tracker = client.portal.call(bind_live, second['id'])
        assert client.post(f'/api/live/{tracker.req_id}/abort').status_code == 200
        assert client.post(f'/api/live/{tracker.req_id}/abort').status_code == 404
        stopped = {task['id']: task for task in client.get('/api/tasks').json()['tasks']}
        assert stopped[second['id']]['status_code'] == 499
        assert stopped[first['id']]['status'] == 'running'
        tracker.finalize_error(502, '敏感异常原文示例')
        records = client.get('/api/records').json()['records']
        with sqlite3.connect(metrics_store.db_path) as db:
            payload, = db.execute('SELECT payload_json FROM call_records').fetchone()
        assert '敏感异常原文示例' not in payload
        assert '敏感异常原文示例' not in json.dumps(records, ensure_ascii=False)
        assert 'HTTP 502' in payload

        from types import SimpleNamespace
        from api_helpers import execute_unified_completion
        from google.genai import types
        used_keys = []

        async def seed_retry():
            first_waiting = asyncio.Event()
            first_closed = asyncio.Event()
            second_waiting = asyncio.Event()
            finish_second = asyncio.Event()
            pool = [{'key': key, 'project_id': 'fixture'} for key in ('fixture-a', 'fixture-b')]
            manager = SimpleNamespace(get_ordered_express_records=lambda: pool)
            owner = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(express_key_manager=manager)))
            model = 'gemini-4-neon'
            buf, _ = await resumable_store.create_if_absent('fixture-retry', model=model)
            detached = DetachedRequest(owner, buf)

            def chunk(text, reason=None):
                return types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(role='model', parts=[types.Part(text=text)]),
                    finish_reason=reason)])

            async def stream_a():
                first_waiting.set()
                try:
                    await asyncio.Event().wait()
                    yield chunk('旧响应')
                finally:
                    first_closed.set()

            async def stream_b():
                yield chunk('新响应', 'CONTINUATION')
                second_waiting.set()
                await finish_second.wait()
                yield chunk('继续', 'STOP')

            def build_spec(ctx, record, *, location_override=None):
                used_keys.append(record['key'])
                gen = stream_a if record['key'] == 'fixture-a' else stream_b
                sdk = SimpleNamespace(generate_content_stream=AsyncMock(side_effect=lambda **_: gen()))
                return {
                    'client': SimpleNamespace(aio=SimpleNamespace(models=sdk)),
                    'model_to_call': model, 'fallback_model': None, 'fallback_client_factory': None
                }

            upstream = SimpleNamespace(
                prepare_express_context=lambda req: ({'request_obj': req, 'prompt_func': lambda _: [],
                                                       'gen_config_dict': {}, 'prefill_text': ''}, None),
                build_key_call_spec=build_spec)
            cookie = SimpleNamespace(check_cookie_ready=lambda: (False, '', '', '', 401, ''))
            request = OpenAIRequest(model=model, messages=[], stream=True)
            response = await execute_unified_completion(request, detached, express_upstream=upstream, cookie_upstream=cookie)
            task = asyncio.create_task(pump_stream(buf, response.body_iterator))
            resumable_store.register_pump(buf.id, task, expected=buf)
            await asyncio.wait_for(first_waiting.wait(), timeout=3)
            return buf, task, first_closed, second_waiting, finish_second

        buf, task, first_closed, second_waiting, finish_second = client.portal.call(seed_retry)
        deadline = buf._deadline
        active = client.get('/api/live').json()['active'][0]
        assert active['can_retry']
        live_id = active['req_id']
        assert client.post(f'/api/live/{live_id}/retry').status_code == 200

        async def wait_for_second():
            await asyncio.wait_for(second_waiting.wait(), timeout=3)
            assert first_closed.is_set(), '重发应当关闭等待中的旧迭代器'
        client.portal.call(wait_for_second)
        assert used_keys == ['fixture-a', 'fixture-b']
        assert client.get('/api/live').json()['active'][0]['can_retry'] is False
        assert client.post(f'/api/live/{live_id}/retry').status_code == 409

        async def finish_retry():
            finish_second.set()
            await asyncio.wait_for(task, timeout=3)
            assert await resumable_store.get(buf.id) is buf and buf._deadline == deadline
            assert buf.status == 'done' and buf.status_code == 200
            frames = ''.join(buf.events)
            assert '旧响应' not in frames and '新响应' in frames and '继续' in frames
            assert frames.count('[DONE]') == 1
            finish_reasons = []
            for line in frames.splitlines():
                if line.startswith('data: {'):
                    choices = json.loads(line[len('data: '):]).get('choices', [])
                    finish_reasons.extend(c['finish_reason'] for c in choices if c.get('finish_reason'))
            assert finish_reasons == ['stop'], finish_reasons
        client.portal.call(finish_retry)
        assert client.post(f'/api/live/{live_id}/retry').status_code == 404
print('管理接口鉴权、按轮次停止、实况重发和统计落盘检查通过。')
'''


class BackgroundTasksApiTests(unittest.TestCase):
    def test_管理接口鉴权和逐轮次停止真实集成(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix="vertex2openai-task-api-") as temp:
            env = dict(os.environ, PYTHONUTF8="1", STATE_DIR=temp, API_KEY="local-task-test-key",
                       VERTEX_EXPRESS_API_KEY="", GOOGLE_COOKIE="", GOOGLE_PROJECT_ID="", PROXY_URL="",
                       RESUMABLE_UPSTREAM_TIMEOUT_SECONDS="750")
            result = subprocess.run([sys.executable, "-c", SCRIPT, str(root / "app")],
                                    cwd=temp, env=env, capture_output=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
