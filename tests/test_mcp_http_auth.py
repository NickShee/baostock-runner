import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mcp.server.fastmcp import FastMCP
from starlette.testclient import TestClient

from baostock_runner.http_app import build_http_app
from baostock_runner.storage import Storage


class McpHttpAuthTests(unittest.TestCase):
    def make_app(self, path, token, dev_mode=False):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        storage = Storage(tmp.name + '/data.sqlite3', tmp.name + '/audit.jsonl')
        mcp = FastMCP('auth-test', streamable_http_path=path, stateless_http=True, json_response=True)
        with patch.dict(os.environ, {'BAOSTOCK_HTTP_TOKEN': token,
                                     'BAOSTOCK_HTTP_DEV_MODE': str(dev_mode)}):
            return build_http_app(mcp, SimpleNamespace(storage=storage), None, None)

    def test_token_required_on_configured_transport(self):
        for path in ('/mcp', '/custom/transport/'):
            app = self.make_app(path, 'test-secret')
            with TestClient(app, base_url='http://127.0.0.1:8000', follow_redirects=False) as client:
                for url in (path.rstrip('/'), path.rstrip('/') + '/'):
                    for method in ('GET', 'POST', 'DELETE'):
                        for headers in ({}, {'Authorization': 'Bearer incorrect'}):
                            with self.subTest(url=url, method=method, headers=headers):
                                response = client.request(method, url, headers=headers)
                                self.assertEqual(response.status_code, 401)
                                self.assertEqual(response.headers['WWW-Authenticate'], 'Bearer')
                response = client.post(path, json={'jsonrpc': '2.0', 'id': 1, 'method': 'ping'},
                                       headers={'Authorization': 'Bearer test-secret',
                                                'Accept': 'application/json, text/event-stream'})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()['result'], {})

    def test_missing_server_token_and_loopback_dev_mode(self):
        for dev_mode in (False, True):
            app = self.make_app('/mcp', '', dev_mode)
            with TestClient(app, client=('127.0.0.1', 5000)) as client:
                self.assertEqual(client.post('/mcp').status_code, 503)
                self.assertEqual(client.get('/api/stocks').status_code, 200 if dev_mode else 503)
