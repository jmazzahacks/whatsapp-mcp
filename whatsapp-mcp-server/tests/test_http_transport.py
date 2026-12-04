"""Exercise the MCP HTTP stack in-process, without a bridge or external traffic."""

import json
import unittest
from unittest.mock import patch

import httpx

import main


class HTTPTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_initialize_list_call_and_host_validation(self) -> None:
        requests = [
            {"method": "initialize", "params": {
                "protocolVersion": "2025-03-26", "capabilities": {},
                "clientInfo": {"name": "local-test", "version": "1"},
            }},
            {"method": "tools/list"},
            {"method": "tools/call", "params": {
                "name": "search_contacts", "arguments": {"query": "fixture"},
            }},
        ]
        app = main.mcp.streamable_http_app()
        # AnyIO's lifespan must enter and exit in the same asyncio task.
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8000",
            headers={"Accept": "application/json, text/event-stream"},
        ) as client:
            with patch.object(main, "whatsapp_search_contacts", return_value=[]) as search:
                for request_id, request in enumerate(requests, start=1):
                    response = await client.post("/mcp", json={
                        "jsonrpc": "2.0", "id": request_id, **request,
                    })
                    self.check_response(response, request_id)
                search.assert_called_once_with("fixture")
            response = await client.post(
                "/mcp", headers={"Host": "foreign.invalid"},
                json={"jsonrpc": "2.0", "id": 4, "method": "tools/list"},
            )
            self.assertEqual(response.status_code, 421)

    def check_response(self, response: httpx.Response, request_id: int) -> None:
        self.assertEqual(response.status_code, 200, response.text)
        self.assertIn("text/event-stream", response.headers["content-type"])
        messages = [json.loads(line[6:]) for line in response.text.splitlines()
                    if line.startswith("data: ")]
        self.assertEqual(len(messages), 1)
        message = messages[0]
        self.assertEqual(message["id"], request_id)
        self.assertNotIn("error", message)
        result = message["result"]
        if request_id == 1:
            self.assertEqual(result["serverInfo"]["name"], "whatsapp")
        elif request_id == 2:
            names = {tool["name"] for tool in result["tools"]}
            self.assertIn("send_file", names)
            self.assertIn("search_contacts", names)
        else:
            self.assertFalse(result.get("isError", False))
            self.assertEqual(result["content"], [])


if __name__ == "__main__":
    unittest.main()
