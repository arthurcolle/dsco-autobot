"""Wire the repository's real IntegrationServer and stock HTTP adapter to a local test worker."""
import os
from tool_management.integrations.integration_server import IntegrationServer
from tool_management.integrations.mcp_adapter import MCPAdapter, MCPServerConfig

server = IntegrationServer()
server.add_adapter(MCPAdapter(MCPServerConfig(name="weather", url=os.environ["WEATHER_URL"])))
app = server.create_app()
