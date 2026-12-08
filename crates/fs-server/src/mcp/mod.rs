pub mod protocol;
pub mod tools;
pub mod transport;

pub use protocol::{JsonRpcError, JsonRpcRequest, JsonRpcResponse, McpToolDef, McpToolResult};
pub use tools::{call_tool, list_tools};
pub use transport::{
    handle_jsonrpc_message, mcp_http_handler, mcp_sse_handler, run_mcp_stdio,
};
