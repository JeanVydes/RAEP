//! A separate process using only the public network, client and wire APIs.
mod conversation;

use raep_client::{Client, Correlated, Delivery, Processed};
use raep_net::{Endpoint, NetworkCarrier};
use raep_reference::MessageAssembler;
use raep_reference::*;
use serde_json::json;
use std::{
    env,
    error::Error,
    num::NonZeroUsize,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Connection = Client<ReferenceDomain, NetworkCarrier<ReferenceDomain>>;

fn timestamp() -> Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}
fn request(message: Request) -> Result<Envelope<Request>> {
    Ok(Envelope::new(
        FrameId::generate(),
        timestamp()?,
        (),
        message,
    ))
}

#[derive(Clone, Copy)]
enum Binding {
    WebSocket,
    HttpSse,
}
impl Binding {
    async fn open(self, endpoint: &Endpoint) -> Result<NetworkCarrier<ReferenceDomain>> {
        Ok(match self {
            Self::WebSocket => endpoint.websocket::<ReferenceDomain>().await?,
            Self::HttpSse => endpoint.http_sse::<ReferenceDomain>().await?,
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let origin = args.next().ok_or("usage: client ORIGIN ws|sse")?;
    let binding = match args.next().as_deref() {
        Some("ws") => Binding::WebSocket,
        Some("sse") => Binding::HttpSse,
        _ => return Err("choose ws or sse".into()),
    };
    let endpoint = Endpoint::new(&origin, &env::var("RAEP_DEMO_TOKEN")?)?;
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity()?,
        capabilities: vec![AdvertisedCapability::Known(
            StandardCapability::Presentation,
        )],
    };
    let mut client = Client::connect(binding.open(&endpoint).await?, offer, 32).await?;
    let result = tokio::time::timeout(
        Duration::from_secs(45),
        walkthrough(&mut client, binding, &endpoint),
    )
    .await;
    // Release the server connection even on a failed application assertion.
    client.shutdown().await?;
    result??;
    println!("Walkthrough complete.");
    Ok(())
}

async fn receive(client: &mut Connection) -> Result<Processed<ReferenceDomain>> {
    let incoming = client.receive().await?.ok_or("unexpected end of stream")?;
    if let Frame::Response(reply) = &incoming.frame {
        if let Response::Rejected(error) = &reply.message {
            return Err(format!("request rejected: {:?}", error.code).into());
        }
    }
    if matches!(
        incoming.delivery,
        Delivery::ReplayExpired { .. } | Delivery::Interrupted | Delivery::Gap { .. }
    ) {
        return Err("delivery interrupted; rebuild at an authorized position".into());
    }
    Ok(incoming)
}

// Only for calls made with no running execution. Live invocations below
// handle events and correlated replies independently, in either order.
async fn reply(client: &mut Connection, id: FrameId) -> Result<Response> {
    let item = receive(client).await?;
    if matches!(item.correlation,Correlated::Answer{request,..} if request==id) {
        if let Frame::Response(answer) = item.frame {
            return Ok(answer.message);
        }
    }
    Err("expected a correlated reply".into())
}
async fn call(client: &mut Connection, message: Request) -> Result<Response> {
    let id = client.send(request(message)?).await?;
    reply(client, id).await
}

async fn walkthrough(
    client: &mut Connection,
    transport: Binding,
    endpoint: &Endpoint,
) -> Result<()> {
    if !client
        .handshake()
        .welcome
        .capabilities
        .contains(StandardCapability::Presentation)
    {
        return Err("this example requires semantic presentation".into());
    }
    let Response::Discovery(catalog) = call(client, Request::Discover(DiscoverRequest {})).await?
    else {
        return Err("missing catalog".into());
    };
    let agent = catalog.agents.first().ok_or("no visible agent")?;
    let create = AttachRequest {
        target: SessionTarget::Create(agent.agent.id.clone()),
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    };
    let Response::Attached(binding) = call(client, Request::Attach(create)).await? else {
        return Err("missing session".into());
    };
    println!("Created a session with {}.", agent.agent.name);
    extensions(client, &catalog, &binding).await?;
    let mut output = MessageAssembler::new(
        &binding,
        None,
        NonZeroUsize::new(8).ok_or("invalid capacity")?,
        NonZeroUsize::new(16_384).ok_or("invalid byte limit")?,
    );

    conversation::edit(client, &binding, &mut output).await?;
    let unconfirmed = conversation::cancel(client, &binding, &mut output).await?;
    let cursor = client.cursor().ok_or("no confirmed prefix")?;

    // Read the same session as an observer. reconnect supplies the last
    // confirmed position; no second submission or takeover is involved.
    let attach = AttachRequest {
        target: SessionTarget::Existing(binding.session.clone()),
        access: AttachAccess::Observe,
        after: None,
        invocation: InvocationId::generate(),
    };
    let id = client
        .reconnect(transport.open(endpoint).await?, attach, timestamp()?)
        .await?;
    let Response::Attached(resumed) = reply(client, id).await? else {
        return Err("reattach failed".into());
    };
    if resumed.stream != binding.stream || client.cursor() != Some(cursor) {
        return Err("wrong stream or recovery position".into());
    }
    let replay = receive(client).await?;
    if replay.frame != unconfirmed || !matches!(replay.delivery, Delivery::Deliver { .. }) {
        return Err("expected precisely the unconfirmed terminal observation".into());
    }
    if output.apply(&replay)?.is_some() {
        return Err("terminal fabricated a message".into());
    }
    client.confirm_processed(&replay)?;
    client
        .acknowledge_confirmed(timestamp()?)
        .await?
        .ok_or("missing final ACK")?;
    println!("Reconnected, replayed the cancellation and acknowledged it.");
    Ok(())
}

async fn extensions(
    client: &mut Connection,
    catalog: &DiscoveryResult,
    binding: &Attachment,
) -> Result<()> {
    let contract = |name: &str| {
        catalog
            .operations
            .iter()
            .find(|op| op.id.name.as_str() == name && op.id.version.as_str() == "1")
            .map(|op| op.id.clone())
            .ok_or("missing operation version")
    };
    let count = contract("editor.count")?;
    let highlight = contract("editor.highlight")?;
    let target = ResourceRef::Session(binding.session.clone());
    let query = ResourceRequest {
        attachment: binding.attachment.clone(),
        resource: target.clone(),
    };
    let Response::Presentation(view) = call(client, Request::Presentation(query)).await? else {
        return Err("missing editor actions".into());
    };
    let view = ValidatedView::new(view, &PresentationLimits::default())?;
    if !view.operations().iter().any(|reference| {
        reference.contract == count
            && reference.resource == ResourceRef::Session(binding.session.clone())
    }) {
        return Err("missing count action".into());
    }
    for (contract, input, expected) in [
        (count, json!("café"), json!(4)),
        (highlight, json!({"text":"café"}), json!("«café»")),
    ] {
        let invoke = InvokeRequest {
            attachment: binding.attachment.clone(),
            resource: target.clone(),
            invocation: InvocationId::generate(),
            contract,
            input,
        };
        if call(client, Request::Invoke(invoke)).await?
            != Response::Invoked(InvocationOutcome::Returned(expected))
        {
            return Err("operation result mismatch".into());
        }
    }
    println!("Validated a semantic action and invoked typed and dynamic operations.");
    Ok(())
}
