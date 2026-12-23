from types import SimpleNamespace
from typing import Final

import pytest
from fastapi import HTTPException

from litellm.proxy._types import LitellmUserRoles, UserAPIKeyAuth
from litellm.proxy.mcp_server.mcp_server_manager import global_mcp_server_manager
from litellm.proxy.mcp_server.role_toolsets import check_role_toolset_name

HOLDER: Final = UserAPIKeyAuth(user_id="u", user_role=LitellmUserRoles.INTERNAL_USER)


@pytest.fixture(autouse=True)
def _configured_group(monkeypatch: pytest.MonkeyPatch) -> None:
    server: Final = SimpleNamespace(access_groups=["from-config"])
    monkeypatch.setattr(global_mcp_server_manager, "config_mcp_servers", {"one": server})


async def test_a_role_may_not_take_the_name_of_an_access_group_from_the_config_file() -> None:
    with pytest.raises(HTTPException) as refused:
        await check_role_toolset_name(None, "from-config", HOLDER)

    assert (refused.value.status_code, refused.value.detail) == (
        409,
        {"error": "An MCP access group already uses this name."},
    )


@pytest.mark.parametrize(
    "name, caller",
    [(None, HOLDER), ("from-config", UserAPIKeyAuth(user_role=LitellmUserRoles.PROXY_ADMIN))],
    ids=["no-new-name", "proxy-admin"],
)
async def test_nothing_is_looked_up_without_a_name_or_for_a_proxy_admin(
    name: str | None, caller: UserAPIKeyAuth
) -> None:
    assert await check_role_toolset_name(None, name, caller) is None
