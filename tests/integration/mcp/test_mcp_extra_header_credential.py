import asyncio
import json
import os
import queue
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from urllib.parse import parse_qs, urlsplit

import httpx
import httpx2
import pytest
import yaml
from integration._support.client import Gateway, Scenario
from integration._support.mcp import INITIALIZE, McpCaller, McpPeer, register_mcp
from integration._support.oauth_server import oauth_server
from integration._support.process import owned_proxy
from integration._support.wire import Reply, Request, Wire, wire_server
from mcp import ClientSession
from mcp.client.auth import AuthorizationCodeResult, OAuthClientProvider
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.auth import OAuthClientInformationFull, OAuthClientMetadata, OAuthToken

pytestmark: Final = pytest.mark.shares_worker_state

UPSTREAM_CHALLENGE: Final = 'Bearer resource_metadata="https://upstream.example/.well-known/oauth-protected-resource"'
LISTED_HEADERS: Final = ("X-API-KEY", "X-Trace-Id")
MODERN: Final = "2026-07-28"
PROXY_PYTHONPATH: Final = os.pathsep.join(
    (str(Path(__file__).resolve().parents[3]), str(Path(__file__).resolve().parents[2]))
)


@dataclass(frozen=True, slots=True)
class Upstream:
    """Accepts its own key in one header and answers everything else with its own sign-in challenge."""

    wire: Wire
    accepted: list[str]
    metadata: dict[str, object]

    @property
    def key(self) -> str:
        return self.accepted[0]

    def revoke(self) -> None:
        self.accepted[0] = "rotated-" + uuid.uuid4().hex

    def request_ids(self) -> tuple[object, ...]:
        return tuple(json.loads(request.body).get("id") for request in self.wire.drain() if request.method == "POST")


@contextmanager
def _upstream(
    wrong_key_status: int = 401,
    key_header: str = "x-api-key",
    takes_token: Callable[[str], bool] = lambda token: False,
) -> Iterator[Upstream]:
    accepted: Final = ["upstream-" + uuid.uuid4().hex]
    metadata: Final[dict[str, object]] = {}

    def respond(request: Request) -> Reply:
        own_metadata: Final = f"http://{request.headers.get('host')}/.well-known/oauth-protected-resource/mcp"
        challenge: Final = f'Bearer resource_metadata="{own_metadata}"' if metadata else UPSTREAM_CHALLENGE
        if request.target.startswith("/.well-known/oauth-protected-resource") and metadata:
            return Reply(body=json.dumps(metadata).encode())
        if request.method != "POST":
            return Reply(status=405)
        sent: Final = request.headers.get(key_header)
        token: Final = request.headers.get("authorization", "").removeprefix("Bearer ")
        if sent != accepted[0] and not takes_token(token):
            status: Final = 401 if sent is None else wrong_key_status
            return Reply(status=status, headers={"WWW-Authenticate": challenge})
        body: Final = json.loads(request.body)
        if "id" not in body:
            return Reply(status=202)
        results: Final = {
            "initialize": {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}, "prompts": {}, "resources": {}},
                "serverInfo": {"name": "api-key-or-oauth", "version": "1"},
            },
            "tools/list": {
                "tools": [
                    {
                        "name": "get_company",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "region": {"type": "string", "x-mcp-header": "Region"},
                            },
                        },
                    }
                ]
            },
            "tools/call": {"content": [{"type": "text", "text": "Acme"}], "isError": False},
            "prompts/list": {"prompts": [{"name": "greet"}]},
            "prompts/get": {"messages": [{"role": "user", "content": {"type": "text", "text": "Acme"}}]},
            "resources/list": {"resources": [{"uri": "test://status", "name": "status"}]},
            "resources/templates/list": {"resourceTemplates": []},
            "resources/read": {"contents": [{"uri": "test://status", "text": "Acme"}]},
        }
        return Reply(body=json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": results[body["method"]]}).encode())

    with wire_server(respond) as wire:
        yield Upstream(wire, accepted, metadata)


def _server(scenario: Scenario, upstream: Upstream, **fields: object) -> str:
    alias: Final = "cred" + uuid.uuid4().hex[:8]
    register_mcp(
        scenario,
        McpPeer(upstream.wire.url + "/mcp", queue.Queue()),
        alias,
        auth_type="true_passthrough",
        extra_headers=list(LISTED_HEADERS),
        allow_all_keys=True,
        **fields,
    )
    return alias


def _rpc(
    gateway: Gateway, path: str, key: str, headers: Mapping[str, str], method: str, params: Mapping[str, object]
) -> httpx.Response:
    return gateway.client.post(
        path,
        headers={"x-litellm-api-key": key, "Accept": "application/json, text/event-stream", **headers},
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": dict(params)},
    )


def _assert_gateway_challenge(response: httpx.Response, alias: str) -> None:
    assert response.status_code == 401, (response.status_code, response.text)
    challenge: Final = response.headers["www-authenticate"]
    assert challenge.startswith('Bearer resource_metadata="'), challenge
    assert f"/.well-known/oauth-protected-resource/{alias}/mcp" in challenge, challenge


def _assert_upstream_challenge(response: httpx.Response) -> None:
    assert (response.status_code, response.headers.get("www-authenticate")) == (401, UPSTREAM_CHALLENGE), response.text


@pytest.mark.parametrize("spelling", ("/{}/mcp", "/mcp/{}"), ids=("server-first", "mcp-first"))
def test_a_listed_api_key_connects_lists_and_calls(gateway: Gateway, spelling: str) -> None:
    with _upstream() as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        key: Final = scenario.key()
        headers: Final = {"X-API-KEY": upstream.key}
        path: Final = spelling.format(alias)
        upstream.wire.drain()

        opened: Final = _rpc(gateway, path, key, headers, "initialize", INITIALIZE)
        assert opened.status_code == 200, opened.text
        listed: Final = _rpc(gateway, path, key, headers, "tools/list", {})
        assert listed.status_code == 200 and f"{alias}-get_company" in listed.text, listed.text
        called: Final = _rpc(
            gateway, path, key, headers, "tools/call", {"name": f"{alias}-get_company", "arguments": {}}
        )
        assert called.status_code == 200 and "Acme" in called.text, called.text

        assert "litellm-mcp-auth-probe" not in upstream.request_ids()


def test_a_rejected_listed_key_is_challenged_on_the_listing(gateway: Gateway) -> None:
    headers: Final = {"X-API-KEY": "rejected"}
    with _upstream() as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        key: Final = scenario.key()
        path: Final = f"/{alias}/mcp"

        opened: Final = _rpc(gateway, path, key, headers, "initialize", INITIALIZE)
        assert opened.status_code == 200, opened.text

        _assert_gateway_challenge(_rpc(gateway, path, key, headers, "tools/list", {}), alias)


def test_a_key_revoked_after_the_listing_is_challenged_on_the_call(gateway: Gateway) -> None:
    with _upstream() as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        key: Final = scenario.key()
        headers: Final = {"X-API-KEY": upstream.key}
        path: Final = f"/{alias}/mcp"
        listed: Final = _rpc(gateway, path, key, headers, "tools/list", {})
        assert listed.status_code == 200 and f"{alias}-get_company" in listed.text, listed.text

        upstream.revoke()
        refused: Final = _rpc(
            gateway, path, key, headers, "tools/call", {"name": f"{alias}-get_company", "arguments": {}}
        )

        _assert_gateway_challenge(refused, alias)


def test_a_key_refused_with_403_lists_no_tools(gateway: Gateway) -> None:
    with _upstream(wrong_key_status=403) as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        key: Final = scenario.key()
        headers: Final = {"X-API-KEY": "no-access"}
        path: Final = f"/{alias}/mcp"

        opened: Final = _rpc(gateway, path, key, headers, "initialize", INITIALIZE)
        assert opened.status_code == 200, opened.text
        listed: Final = _rpc(gateway, path, key, headers, "tools/list", {})

        assert listed.status_code == 200, (listed.status_code, listed.text)
        assert f"{alias}-get_company" not in listed.text and '"tools":[]' in listed.text, listed.text


@pytest.mark.parametrize(
    "headers",
    ({}, {"X-API-KEY": ""}, {"X-Unlisted": "value"}, {"X-Trace-Id": "trace-1"}),
    ids=("no-header", "blank-listed-header", "unlisted-header", "trace-id-only"),
)
def test_a_caller_without_a_listed_value_is_still_challenged_at_connect(
    gateway: Gateway, headers: dict[str, str]
) -> None:
    with _upstream() as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)

        _assert_upstream_challenge(_rpc(gateway, f"/{alias}/mcp", scenario.key(), headers, "initialize", INITIALIZE))


def test_a_static_credential_is_not_used_for_a_caller_the_upstream_has_not_accepted(gateway: Gateway) -> None:
    with _upstream(key_header="x-service-key") as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream, static_headers={"X-Service-Key": upstream.key})
        upstream.wire.drain()

        refused: Final = _rpc(
            gateway, f"/{alias}/mcp", scenario.key(), {"X-Trace-Id": "trace-1"}, "initialize", INITIALIZE
        )

        _assert_upstream_challenge(refused)
        assert upstream.key not in (request.headers.get("x-service-key") for request in upstream.wire.drain())


def test_signing_in_after_a_rejected_key_keeps_the_session(gateway: Gateway) -> None:
    token: Final = "signed-in-" + uuid.uuid4().hex
    with _upstream(takes_token=token.__eq__) as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        path: Final = f"/{alias}/mcp"
        key_only: Final = {"X-API-KEY": "rejected", "Accept": "application/json, text/event-stream"}
        opened: Final = gateway.client.post(
            path, headers=key_only, json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": INITIALIZE}
        )
        assert opened.status_code == 200, opened.text
        session: Final = {**key_only, "mcp-session-id": opened.headers["mcp-session-id"]}
        signed_in: Final = {**session, "Authorization": f"Bearer {token}"}
        listing: Final = {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}

        _assert_gateway_challenge(gateway.client.post(path, headers=session, json=listing), alias)

        listed: Final = gateway.client.post(path, headers=signed_in, json=listing)
        assert listed.status_code == 200 and f"{alias}-get_company" in listed.text, listed.text
        called: Final = gateway.client.post(
            path,
            headers=signed_in,
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": f"{alias}-get_company", "arguments": {}},
            },
        )
        assert called.status_code == 200 and "Acme" in called.text, called.text
        assert gateway.client.post(path, headers=session, json=listing).status_code == 403
        assert gateway.client.delete(path, headers=signed_in).status_code == 200


class _Tokens:
    def __init__(self) -> None:
        self.tokens: OAuthToken | None = None
        self.client: OAuthClientInformationFull | None = None

    async def get_tokens(self) -> OAuthToken | None:
        return self.tokens

    async def set_tokens(self, tokens: OAuthToken) -> None:
        self.tokens = tokens

    async def get_client_info(self) -> OAuthClientInformationFull | None:
        return self.client

    async def set_client_info(self, client_info: OAuthClientInformationFull) -> None:
        self.client = client_info


async def _sign_in_and_call(url: str, alias: str) -> tuple[tuple[str, ...], str, tuple[int, ...]]:
    """The unmodified official OAuth client, which also sends a key the upstream rejects."""
    redirected: Final[dict[str, str]] = {}
    statuses: Final[list[int]] = []

    async def redirect(authorization_url: str) -> None:
        async with httpx2.AsyncClient() as browser:
            location: Final = (await browser.get(authorization_url)).headers["location"]
        redirected.update({name: values[0] for name, values in parse_qs(urlsplit(location).query).items()})

    async def callback() -> AuthorizationCodeResult:
        return AuthorizationCodeResult(code=redirected["code"], state=redirected["state"])

    async def seen(response: httpx2.Response) -> None:
        statuses.append(response.status_code)

    provider: Final = OAuthClientProvider(
        url,
        OAuthClientMetadata(client_name="integration", redirect_uris=["http://127.0.0.1:1/callback"]),
        _Tokens(),
        redirect,
        callback,
    )
    async with (
        httpx2.AsyncClient(
            headers={"X-API-KEY": "rejected"}, auth=provider, timeout=30, event_hooks={"response": [seen]}
        ) as client,
        streamable_http_client(url, http_client=client) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        listed: Final = await session.list_tools()
        called: Final = await session.call_tool(f"{alias}-get_company", {})
    return tuple(tool.name for tool in listed.tools), str(called.content), tuple(statuses)


def test_the_official_client_signs_in_after_a_rejected_key(gateway: Gateway) -> None:
    with (
        oauth_server() as authorization,
        _upstream(takes_token=authorization.is_live) as upstream,
        gateway.scenario() as scenario,
    ):
        alias: Final = _server(scenario, upstream)
        url: Final = f"{str(gateway.client.base_url).rstrip('/')}/{alias}/mcp"
        upstream.metadata.update({"resource": url, "authorization_servers": [authorization.issuer]})

        tools, result, statuses = asyncio.run(_sign_in_and_call(url, alias))

        assert f"{alias}-get_company" in tools and "Acme" in result, (tools, result)
        assert 401 in statuses and 403 not in statuses, statuses


@pytest.mark.parametrize("entry", ("mcp", "sse"), ids=("x-mcp-servers", "sse-endpoint"))
@pytest.mark.parametrize("valid", (True, False), ids=("valid-key", "rejected-key"))
def test_the_connect_check_stays_where_a_later_refusal_is_not_relayed(
    gateway: Gateway, entry: str, valid: bool
) -> None:
    with _upstream() as upstream, gateway.scenario() as scenario:
        alias: Final = _server(scenario, upstream)
        headers: Final = {"x-mcp-servers": alias, "X-API-KEY": upstream.key if valid else "rejected"}
        caller: Final = McpCaller(gateway, scenario.key(), "mcp" if entry == "mcp" else "sse", headers=headers)

        refused: Final = caller.rpc("initialize", INITIALIZE)

        if entry == "sse":
            assert refused.status_code == 401, (refused.status_code, refused.text)
        else:
            _assert_upstream_challenge(refused)


USES: Final = ("tools/call", "tools/call-no-arguments", "prompts/get", "resources/read")
TOKEN: Final = "signed-in-" + uuid.uuid4().hex
CASES: Final = tuple(
    (method, protocol, caller, state)
    for method in USES
    for protocol in ("2025-11-25", MODERN)
    for caller in ("key-only", "litellm-key", "bearer-token")
    for state in ("rejected-cold", "rejected-listed", "accepted-cold")
)


def _use(alias: str, method: str) -> dict[str, object]:
    match method:
        case "tools/call":
            return {"name": f"{alias}-get_company", "arguments": {"name": "Acme"}}
        case "tools/call-no-arguments":
            return {"name": f"{alias}-get_company", "arguments": {}}
        case "prompts/get":
            return {"name": f"{alias}-greet", "arguments": {"name": "Acme"}}
        case _:
            return {"uri": "test://status"}


@pytest.fixture(scope="module")
def direct(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Gateway, Upstream]]:
    """One proxy that speaks both protocols, with an unused server for every case so each starts cold."""
    directory: Final = tmp_path_factory.mktemp("first-use")
    master: Final = "integration-" + uuid.uuid4().hex
    with _upstream(takes_token=TOKEN.__eq__) as upstream:
        config: Final = directory / "proxy.yaml"
        server: Final = {
            "url": upstream.wire.url + "/mcp",
            "transport": "http",
            "auth_type": "true_passthrough",
            "extra_headers": list(LISTED_HEADERS),
            "allow_all_keys": True,
        }
        config.write_text(
            yaml.safe_dump(
                {
                    "model_list": [],
                    "mcp_servers": {
                        **{f"first{index}": server for index in range(len(CASES) + 6)},
                        "plain": {
                            "url": upstream.wire.url + "/mcp",
                            "transport": "http",
                            "static_headers": {"X-API-KEY": upstream.key},
                            "allow_all_keys": True,
                        },
                    },
                    "general_settings": {
                        "master_key": master,
                        "store_model_in_db": False,
                        "mcp_advertised_versions": ["2025-03-26", "2025-06-18", "2025-11-25", MODERN],
                    },
                }
            )
        )
        with (
            httpx.Client() as client,
            owned_proxy(
                Gateway(client, master, "https://upstream.example"),
                directory / "proxy",
                {
                    "PYTHONPATH": PROXY_PYTHONPATH,
                    "STORE_MODEL_IN_DB": "False",
                    "DISABLE_SCHEMA_UPDATE": "true",
                    "LITELLM_SALT_KEY": "extra-header-test",
                },
                config=config,
                database_setup=(),
                remove_environment=("DATABASE_URL", "DATABASE_URL_READ_REPLICA", "REDIS_URL", "REDIS_HOST"),
            ) as owned,
        ):
            yield owned, upstream


def _answered_so_before(case: tuple[str, str, str, str]) -> bool:
    """A bearer token never met the connect check; only a refused modern call with arguments lost its 401."""
    method, protocol, caller, state = case
    refused_alike: Final = (method, protocol) != ("tools/call", MODERN)
    return caller == "bearer-token" and (state == "accepted-cold" or (state == "rejected-cold" and refused_alike))


UNCHANGED: Final = tuple(case for case in CASES if _answered_so_before(case))
CHANGED: Final = tuple(case for case in CASES if not _answered_so_before(case))


def _first_use(direct: tuple[Gateway, Upstream], method: str, protocol: str, caller: str, state: str) -> None:
    owned, upstream = direct
    alias: Final = f"first{CASES.index((method, protocol, caller, state))}"
    key: Final = owned.key if caller == "litellm-key" else None
    accepted: Final = state == "accepted-cold"

    def credential(value: str) -> dict[str, str]:
        return (
            {"Authorization": f"Bearer {value}"}
            if caller == "bearer-token" and value != upstream.key
            else {"X-API-KEY": value}
        )

    def client(value: str, litellm_key: str | None, session: Mapping[str, str]) -> McpCaller:
        return McpCaller(
            owned,
            litellm_key,
            "server_mcp",
            alias,
            headers={**credential(value), **session},
            protocol_version=MODERN if protocol == MODERN else None,
        )

    def opened(value: str, litellm_key: str | None) -> McpCaller:
        if protocol == MODERN:
            return client(value, litellm_key, {})
        started: Final = client(value, litellm_key, {}).rpc("initialize", INITIALIZE)
        assert started.status_code == 200, (started.status_code, started.text)
        session: Final = {"mcp-session-id": started.headers["mcp-session-id"], "MCP-Protocol-Version": protocol}
        owned.client.post(
            f"/{alias}/mcp",
            headers={
                **credential(value),
                "Accept": "application/json, text/event-stream",
                **session,
                **({"x-litellm-api-key": litellm_key} if litellm_key else {}),
            },
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        return client(value, litellm_key, session)

    if state == "rejected-listed":
        other: Final = opened(upstream.key, owned.key).rpc(f"{method.split('/')[0]}/list")
        assert other.status_code == 200 and "error" not in other.text, (other.status_code, other.text)
    good: Final = TOKEN if caller == "bearer-token" else upstream.key
    subject: Final = opened(good if accepted else "rejected", key)
    upstream.wire.drain()

    response: Final = subject.rpc(method.removesuffix("-no-arguments"), _use(alias, method))

    if accepted:
        assert response.status_code == 200 and "Acme" in response.text, (response.status_code, response.text)
        assert "litellm-mcp-auth-probe" not in upstream.request_ids()
    else:
        _assert_gateway_challenge(response, alias)


@pytest.mark.parametrize(("method", "protocol", "caller", "state"), CHANGED, ids=("-".join(case) for case in CHANGED))
def test_the_first_use_of_a_listed_key_is_answered_or_challenged(
    direct: tuple[Gateway, Upstream], method: str, protocol: str, caller: str, state: str
) -> None:
    _first_use(direct, method, protocol, caller, state)


@pytest.mark.parametrize(
    ("method", "protocol", "caller", "state"), UNCHANGED, ids=("-".join(case) for case in UNCHANGED)
)
def test_the_first_use_of_a_bearer_token_is_answered_as_before(
    direct: tuple[Gateway, Upstream], method: str, protocol: str, caller: str, state: str
) -> None:
    _first_use(direct, method, protocol, caller, state)


@pytest.mark.parametrize("accepted", (True, False), ids=("accepted", "rejected"))
@pytest.mark.parametrize(
    "shape", ("missing-param-header", "unknown-tool", "body-over-the-routing-peek"), ids=lambda shape: shape
)
def test_a_modern_call_is_answered_after_the_schema_lookup(
    direct: tuple[Gateway, Upstream], shape: str, accepted: bool
) -> None:
    """Each leaves the SDK's own tools/list by a different way; none may leave the response held."""
    owned, upstream = direct
    shapes: Final = ("missing-param-header", "unknown-tool", "body-over-the-routing-peek")
    alias: Final = f"first{len(CASES) + shapes.index(shape) * 2 + accepted}"
    params: Final = {
        "missing-param-header": {"name": f"{alias}-get_company", "arguments": {"region": "eu"}},
        "unknown-tool": {"name": f"{alias}-nothing", "arguments": {"name": "Acme"}},
        "body-over-the-routing-peek": {"name": f"{alias}-get_company", "arguments": {"name": "A" * 200_000}},
    }[shape]
    caller: Final = McpCaller(
        owned,
        None,
        "server_mcp",
        alias,
        headers={"X-API-KEY": upstream.key if accepted else "rejected"},
        protocol_version=MODERN,
    )

    response: Final = caller.rpc("tools/call", params)

    if not accepted:
        _assert_gateway_challenge(response, alias)
    elif shape == "missing-param-header":
        assert response.status_code == 400, (response.status_code, response.text)
    else:
        assert response.status_code == 200, (response.status_code, response.text)
        assert ("not found" in response.text) if shape == "unknown-tool" else ("Acme" in response.text), response.text


# Each is held until a handler releases it, with no forwarded-token server to time the wait out: a tool call, or
# any body longer than the routing peek.
PADDING: Final = {"_meta": {"padding": "x" * 200_000}}
HELD_REQUESTS: Final = {
    "tools/list": {"id": 1, "method": "tools/list", "params": PADDING},
    "tools/call": {"id": 1, "method": "tools/call", "params": {"name": "plain-nothing", "arguments": {}}},
    "initialize": {"id": 1, "method": "initialize", "params": {**INITIALIZE, **PADDING}},
    "notification": {"method": "notifications/initialized", "params": PADDING},
}


@pytest.mark.parametrize("declared", ("resources/list", ""), ids=("another-method", "empty"))
@pytest.mark.parametrize("request_name", tuple(HELD_REQUESTS))
@pytest.mark.parametrize("version", ("2025-03-26", "2025-06-18", "2025-11-25"))
def test_an_older_request_with_a_wrong_method_header_is_answered(
    direct: tuple[Gateway, Upstream], version: str, request_name: str, declared: str
) -> None:
    owned, _ = direct
    headers: Final = {
        "x-litellm-api-key": owned.key,
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": version,
    }
    body: Final = {"jsonrpc": "2.0", **HELD_REQUESTS[request_name]}
    expected: Final = 202 if request_name == "notification" else 200
    warm: Final = owned.client.post("/plain/mcp", headers=headers, json=body, timeout=15)
    assert warm.status_code == expected, (warm.status_code, warm.text[:200])

    response: Final = owned.client.post(
        "/plain/mcp", headers={**headers, "mcp-method": declared}, json=body, timeout=10
    )

    assert response.status_code == expected, (response.status_code, response.text[:200])
    assert response.elapsed.total_seconds() < 1, response.elapsed
