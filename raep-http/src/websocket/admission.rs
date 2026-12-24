//! Bound the receive window and release ordered commands at admission.
use super::*;
impl<D: Domain, A, U> Owner<D, A, U>
where
    A: Authorizer<D::Resource> + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    pub(super) fn enqueue(&mut self, frame: Frame<D>) -> Option<Frame<D>> {
        let id = frame.id().clone();
        let urgent = matches!(
            &frame,
            Frame::Control(_)
                | Frame::Request(Envelope {
                    message: Request::Cancel(_),
                    ..
                })
        );
        let max = if urgent {
            REQUEST_SLOTS + CONTROL_RESERVE
        } else {
            REQUEST_SLOTS
        };
        if self.commands.len() >= max {
            return Some(reject(
                id,
                failure(Code::ResourceExhausted, "request window full"),
            ));
        }
        // The owner is the only writer. Pause its pull synchronously before
        // any command can change this attachment's cursor. An already-finished
        // task is ignored by drive unless its handle is still current.
        let replay = match &frame {
            Frame::Control(Envelope {
                message: Control::Replay(r),
                ..
            }) => {
                let Some(stream) = self.readers.get_mut(&r.attachment) else {
                    return Some(reject(
                        id,
                        failure(
                            Code::InvalidPrecondition,
                            "no active stream; reattach required",
                        ),
                    ));
                };
                let Some(pull) = stream.pull.take() else {
                    return Some(reject(
                        id,
                        failure(Code::Conflict, "replay already pending"),
                    ));
                };
                pull.abort();
                Some(r.attachment.clone())
            }
            _ => None,
        };
        let (tx, rx) = oneshot::channel();
        let before = self.tail.replace(rx);
        let state = Arc::clone(&self.state);
        let context = self.context.clone();
        self.commands.spawn(async move {
            if let Some(previous) = before {
                let _ = previous.await;
            }
            let release = AdmissionBarrier::new(move || {
                let _ = tx.send(());
            });

            let (answer, delivery) = match frame {
                Frame::Request(request) => {
                    let (response, delivery) = state
                        .server
                        .dispatch_ordered_with_delivery(
                            &context,
                            request,
                            &state.authorizer,
                            now(),
                            Some(release),
                        )
                        .await;
                    (Some(Frame::Response(response)), delivery)
                }
                Frame::Control(control) => {
                    let result = state
                        .server
                        .control(&context, control, &state.authorizer, now())
                        .await;
                    drop(release);
                    (
                        match result {
                            Ok(()) => None,
                            Err(e) => Some(reject(id, e)),
                        },
                        None,
                    )
                }
                Frame::Response(_) | Frame::Event(_) => (
                    Some(reject(
                        id,
                        failure(Code::ProtocolViolation, "unexpected message direction"),
                    )),
                    None,
                ),
            };
            Completion {
                answer,
                replay,
                delivery,
            }
        });
        None
    }
}
