from mcp.server.fastmcp import FastMCP

mcp = FastMCP("adapter-acceptance")

@mcp.tool()
def double_number(number: int) -> int:
    """Double the integer."""
    return number * 2

if __name__ == "__main__":
    mcp.run(transport="stdio")
