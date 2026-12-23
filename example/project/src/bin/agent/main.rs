//! One local copy editor. The listener is loopback-only and has no default token.
mod access;
mod editor;
mod extensions;
mod work;

use access::LocalAccess;
use editor::Editor;
use extensions::{Count, Highlight, Palette};
use raep_reference::{AgentId, Principal, ReferenceDomain, SubjectId, ViewId};
use raep_server::{OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig};
use std::{env, error::Error, io::Write, sync::Arc};
use tokio::net::TcpListener;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let token = env::var("RAEP_DEMO_TOKEN")?;
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("provide a nonempty ASCII bearer token".into());
    }
    let owner = Principal {
        subject: SubjectId::new("editor-user")?,
        tenant: None,
    };
    let agent = AgentId::new("copy-editor")?;
    let host = Arc::new(Editor::new(owner.clone(), agent.clone()));

    // These handlers belong to this application, not to a protocol registry
    // supplied by a fixture. A view may point at the same discovered contract.
    let mut catalog = OperationRegistry::<ReferenceDomain>::new(2, 16_384, 16_384);
    let count = extensions::descriptor("editor.count", "Count Unicode characters")?;
    let highlight = extensions::highlight_contract()?;
    let policy = LocalAccess {
        token,
        owner,
        agent,
        contracts: [count.id.clone(), highlight.id.clone()],
    };
    let palette = Palette {
        id: ViewId::generate(),
        action: count.id.clone(),
    };
    catalog.register(Count(count))?;
    catalog.register_dynamic(Highlight(highlight))?;

    let runtime = RuntimeBinding::new(
        host.clone(), // agent discovery
        host.clone(), // sessions
        host.clone(), // submission and cancellation
        host.clone(), // observable execution checkpoints
        host.clone(), // interaction answers
        host,         // resource visibility
        catalog,
    )
    .with_presentation(Arc::new(palette));
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime)?;
    let state = raep_http::shared_state(server, policy.clone(), policy, 8)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    println!("http://{}", listener.local_addr()?);
    std::io::stdout().flush()?;
    axum::serve(listener, raep_http::router(state)).await?;
    Ok(())
}
