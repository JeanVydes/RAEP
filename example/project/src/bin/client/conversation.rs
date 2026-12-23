//! The observation may arrive before the request receipt. Never lose it.
use super::{receive, request, timestamp, Connection, Result};
use raep_client::Delivery;
use raep_reference::MessageAssembler;
use raep_reference::*;

async fn question(
    client: &mut Connection,
    binding: &Attachment,
    output: &mut MessageAssembler,
) -> Result<(ExecutionId, InteractionId)> {
    let submit = Request::Submit(SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("café".into())])?,
        },
    });
    let id = client.send(request(submit)?).await?;
    let mut accepted = None;
    let mut challenge = None;
    loop {
        let item = receive(client).await?;
        match &item.frame {
            Frame::Response(answer) if answer.header.metadata.request == id => {
                let Response::Accepted(receipt) = &answer.message else {
                    return Err("not admitted".into());
                };
                accepted = Some(receipt.execution.clone());
            }
            Frame::Event(event) if matches!(item.delivery, Delivery::Deliver { .. }) => {
                if output.apply(&item)?.is_some() {
                    return Err("unexpected early output".into());
                }
                match &event.message {
                    Event::Execution(observed) if !event.message.is_terminal() => {
                        println!("Execution: {:?}", observed.observation)
                    }
                    Event::Interaction(Observed {
                        execution,
                        value: InteractionEvent::Opened(opened),
                    }) => {
                        let InteractionRequest::Approval(prompt) = &opened.request else {
                            return Err("not an approval".into());
                        };
                        if prompt != "Convert this line to uppercase?" {
                            return Err("unexpected approval prompt".into());
                        }
                        challenge = Some((execution.clone(), opened.id.clone()));
                    }
                    _ => return Err("unexpected observation before approval".into()),
                }
                client.confirm_processed(&item)?;
            }
            _ => return Err("unexpected frame during submission".into()),
        }
        if let (Some(run), Some((execution, interaction))) = (&accepted, &challenge) {
            if execution != run {
                return Err("challenge belongs to a different execution".into());
            }
            client
                .acknowledge_confirmed(timestamp()?)
                .await?
                .ok_or("expected ACK for challenge")?;
            return Ok((run.clone(), interaction.clone()));
        }
    }
}

// Only the application owns the input policy. Keep one reader and one
// mutable client. The UI thread never owns the connection or protocol state.
async fn decide(
    client: &mut Connection,
    command: Request,
    expected: &'static str,
) -> Result<FrameId> {
    let (ui, decision) = tokio::sync::oneshot::channel();
    if std::env::var_os("RAEP_DEMO_INTERACTIVE").is_some() {
        use std::io::Write;
        println!("Convert café to uppercase? Type {expected} for this walkthrough.");
        std::io::stdout().flush()?;
        std::thread::Builder::new().spawn(move || {
            use std::io::{BufRead, Read};
            let mut line = String::new();
            let read = std::io::stdin().lock().take(32).read_line(&mut line);
            if read.is_ok() && line.trim() == expected {
                let _ = ui.send(command);
            }
        })?;
    } else {
        // Script the very same two choices in unattended runs.
        tokio::spawn(async move {
            let _ = ui.send(command);
        });
    }

    // This editor stays silent at the challenge. If the host instead expires
    // or revokes it, stop rather than act on a stale decision. A live UI can
    // process progress here and keep selecting with the same decision future.
    let command = tokio::select! {
        frame = client.receive_selectable() => {
            let item = frame?.ok_or("connection lost while deciding")?;
            return Err(format!("draft changed before user input: {:?}", item.delivery).into());
        },
        result = decision => result.map_err(|_| "walkthrough stopped; no command sent")?,
    };
    // The read has relinquished its borrow. Never race a write against input.
    Ok(client.send(request(command)?).await?)
}

pub(super) async fn edit(
    client: &mut Connection,
    binding: &Attachment,
    output: &mut MessageAssembler,
) -> Result<()> {
    let (execution, interaction) = question(client, binding, output).await?;
    // Local policy for this harmless, exact transformation only.
    let response = Request::RespondInteraction(InteractionResponse {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        interaction: interaction.clone(),
        answer: InteractionAnswer::Approval(ApprovalDecision::Approve),
    });
    let id = decide(client, response, "approve").await?;
    let mut receipt = false;
    let mut text = None;
    let mut complete = false;
    while !receipt || !complete {
        let item = receive(client).await?;
        match &item.frame {
            Frame::Response(r)
                if r.header.metadata.request == id
                    && r.message == Response::InteractionReceived(interaction.clone()) =>
            {
                receipt = true
            }
            Frame::Event(event)
                if event.message.execution() == Some(&execution)
                    && matches!(item.delivery, Delivery::Deliver { .. }) =>
            {
                if let Some(assembled) = output.apply(&item)? {
                    text = Some(assembled.value.content);
                }
                if let Event::Execution(ExecutionObservationPayload {
                    observation:
                        ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled { outcome }),
                    ..
                }) = &event.message
                {
                    if !matches!(outcome, ExecutionOutcome::Completed { .. }) {
                        return Err("edit did not complete".into());
                    }
                    complete = true;
                }
                client.confirm_processed(&item)?;
            }
            _ => return Err("unexpected frame while editing".into()),
        }
    }
    let content = text.ok_or("no assembled output")?;
    let [ContentPart::Text(line)] = content.as_slice() else {
        return Err("expected text".into());
    };
    if line != "→ CAFÉ" {
        return Err("unexpected edit".into());
    }
    println!("Approved edit: {line}");
    client
        .acknowledge_confirmed(timestamp()?)
        .await?
        .ok_or("missing output ACK")?;
    Ok(())
}

pub(super) async fn cancel(
    client: &mut Connection,
    binding: &Attachment,
    output: &mut MessageAssembler,
) -> Result<Frame> {
    let (execution, _) = question(client, binding, output).await?;
    let cancel = Request::Cancel(CancelRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        execution: execution.clone(),
    });
    let id = decide(client, cancel, "cancel").await?;
    let mut receipt = false;
    let mut terminal = None;
    while !receipt || terminal.is_none() {
        let item = receive(client).await?;
        match &item.frame {
            Frame::Response(r)
                if r.header.metadata.request == id
                    && r.message == Response::CancellationRequested(execution.clone()) =>
            {
                receipt = true
            }
            Frame::Event(event)
                if event.message.execution() == Some(&execution)
                    && matches!(item.delivery, Delivery::Deliver { .. }) =>
            {
                if event.message.is_terminal() {
                    if !matches!(
                        &event.message,
                        Event::Execution(ExecutionObservationPayload {
                            observation: ExecutionObservation::Lifecycle(
                                ExecutionLifecycle::Settled {
                                    outcome: ExecutionOutcome::Cancelled
                                }
                            ),
                            ..
                        })
                    ) {
                        return Err("cancellation lost the race".into());
                    }
                    // Simulate a disconnect between reception and application.
                    // Do not advance either the assembler or confirmed cursor.
                    terminal = Some(item.frame);
                } else {
                    if output.apply(&item)?.is_some() {
                        return Err("cancelled draft produced a message".into());
                    }
                    client.confirm_processed(&item)?;
                    client.acknowledge_confirmed(timestamp()?).await?;
                }
            }
            _ => return Err("unexpected cancellation frame".into()),
        }
    }
    terminal.ok_or_else(|| "no observed cancellation".into())
}
