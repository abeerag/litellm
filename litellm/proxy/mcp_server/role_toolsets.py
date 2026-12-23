"""What a role may name a toolset."""

from typing import TYPE_CHECKING, Final

from fastapi import HTTPException, status

from litellm.proxy._types import LitellmUserRoles, UserAPIKeyAuth
from litellm.repositories.table_repositories import MCPServerRepository

if TYPE_CHECKING:
    from litellm.proxy.utils import PrismaClient


async def check_role_toolset_name(prisma_client: "PrismaClient", name: str | None, caller: UserAPIKeyAuth) -> None:
    """A toolset is resolved before an access group of the same name, so only a proxy admin may take one's name."""
    from litellm.proxy.mcp_server.mcp_server_manager import global_mcp_server_manager

    if caller.user_role == LitellmUserRoles.PROXY_ADMIN or not name:
        return
    configured: Final = global_mcp_server_manager.config_mcp_servers.values()
    if any(name in (server.access_groups or ()) for server in configured) or await MCPServerRepository(
        prisma_client, use_writer=True
    ).table.find_first(where={"mcp_access_groups": {"has": name}}):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail={"error": "An MCP access group already uses this name."}
        )
