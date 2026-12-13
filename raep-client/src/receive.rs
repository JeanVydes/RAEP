//! Consumer-side application of correlated responses and ordered events.
mod interruption;
use crate::*;
use raep_types::*;

enum ReadMode {
    Exclusive,
    Selectable,
}

impl<C: Carrier> Client<C> {
    /// Receive one frame and inspect its delivery before processing. The client
    /// stops reading at the confirmation window; an event never settles a request.
    /// EOF returns None. Cancellation or invalid peer state requires reconnection.
    ///
    /// # Errors
    /// Returns transport failures, invalid correlation, stream mismatch,
    /// conflicting duplicates or local backpressure.
    pub async fn receive(&mut self) -> Result<Option<Processed>, NextError<C::Error>> {
        self.read_frame(ReadMode::Exclusive).await
    }

    /// Race one read against local work. Dropping this future while pending
    /// leaves the connection, requests and confirmation window intact. Once
    /// ready, process the result: dropping a returned frame is not cancellation.
    /// This never makes a concurrent write or a cancelled send safe.
    ///
    /// # Errors
    /// As for [Self::receive]. EOF, carrier errors and invalid frames still
    /// require reconnection. Local backpressure occurs before carrier I/O.
    pub async fn receive_selectable(&mut self) -> Result<Option<Processed>, NextError<C::Error>>
    where
        C: CancelSafeRead,
    {
        self.read_frame(ReadMode::Selectable).await
    }

    async fn read_frame(
        &mut self,
        mode: ReadMode,
    ) -> Result<Option<Processed>, NextError<C::Error>> {
        self.ready()?;
        if self.tracker.pending_confirmations() >= self.capacity {
            return Err(ClientError::ConfirmationBackpressure.into());
        }
        if matches!(mode, ReadMode::Exclusive) {
            self.state = State::Disconnected;
        }
        let next = self
            .carrier
            .as_mut()
            .ok_or(ClientError::NotConnected)?
            .recv()
            .await;
        self.state = State::Disconnected;
        let Some(frame) = next.map_err(NextError::Carrier)? else {
            self.carrier = None;
            return Ok(None);
        };
        self.check_capability(frame.frame_kind())?;
        let (correlation, delivery) = match &frame {
            Frame::Event(event) => self.observation(event)?,
            Frame::Response(response) => self.answer(response)?,
            Frame::Control(Envelope {
                message: Control::Heartbeat(_),
                ..
            }) => (Correlated::Event, Delivery::Unsequenced),
            Frame::Control(Envelope {
                message: Control::DeliveryInterrupted(notice),
                ..
            }) => (Correlated::Event, self.interrupt(notice)?),
            Frame::Request(_) | Frame::Control(_) => return Err(ClientError::Protocol.into()),
        };
        self.state = State::Open;
        Ok(Some(Processed {
            frame,
            correlation,
            delivery,
            generation: self.tracker.generation(),
        }))
    }

    fn observation(
        &mut self,
        event: &Envelope<Event>,
    ) -> Result<(Correlated, Delivery), ClientError> {
        if self.interrupted {
            return Err(ClientError::Attachment);
        }
        let binding = self.binding.as_ref().ok_or(ClientError::Attachment)?;
        if event.header.metadata.session != binding.session
            || event.header.metadata.position.stream != binding.stream
        {
            return Err(ClientError::StreamReplaced);
        }
        if matches!(
            &event.message,
            Event::Interaction(Observed {
                value: InteractionEvent::Opened(InteractionOpened {
                    request: InteractionRequest::ClientTool(_),
                    ..
                }),
                ..
            })
        ) && !self
            .handshake
            .welcome
            .capabilities
            .contains(StandardCapability::ClientTools)
        {
            return Err(ClientError::CapabilityRequired);
        }
        let delivery = self.tracker.accept(event, self.tracker.generation())?;
        Ok((self.requests.related(event), delivery))
    }

    fn answer(
        &mut self,
        response: &Envelope<Response>,
    ) -> Result<(Correlated, Delivery), ClientError> {
        let id = &response.header.metadata.request;
        let gap = if let Response::Rejected(error) = &response.message {
            if self.replay.as_ref() == Some(id) {
                let binding = self.binding.as_ref().ok_or(ClientError::Attachment)?;
                Self::validate_gap(
                    error,
                    Some(&binding.stream),
                    self.tracker.confirmed_cursor(),
                )?
            } else if let Some(Request::Attach(attach)) =
                self.requests.pending.get(id).map(Unanswered::request)
            {
                Self::validate_gap(
                    error,
                    attach.after.as_ref().map(|p| &p.stream),
                    attach.after.as_ref().map_or(0, |p| p.sequence.get()),
                )?
            } else {
                false
            }
        } else {
            false
        };
        let Some(pending) = self.requests.pending.get(id) else {
            let delivery = if self.replay.as_ref() == Some(id) && gap {
                self.replay = None;
                self.expired()?
            } else {
                Delivery::Unsequenced
            };
            return Ok((
                Correlated::UnknownReference {
                    reference: id.clone(),
                },
                delivery,
            ));
        };
        if !answers(pending.request(), &response.message) {
            return Err(ClientError::Protocol);
        }
        let attach = matches!(pending.request(), Request::Attach(_));
        match (pending.request(), &response.message) {
            (Request::Attach(request), Response::Attached(binding)) => {
                self.tracker.bind(binding, request.after.as_ref())?;
                self.binding = Some(binding.clone());
                self.interrupted = false;
                self.draining = false;
                self.last_ack = request.after.clone();
                self.replay = None;
            }
            (Request::Close(close), Response::Closed(session)) => {
                if pending.session() != Some(session) {
                    return Err(ClientError::Protocol);
                }
                // Closing admission does not retire the delivery reader.
                // Already accepted executions may still publish terminal events.
                if self
                    .binding
                    .as_ref()
                    .is_some_and(|b| b.attachment == close.attachment)
                {
                    self.draining = true;
                }
            }
            (_, Response::Detached(id))
                if self.binding.as_ref().is_some_and(|b| &b.attachment == id) =>
            {
                self.binding = None;
                self.interrupted = false;
                self.draining = false;
                self.replay = None;
                self.tracker.replace_stream()?;
            }
            (_, Response::Discovery(catalog)) => {
                self.contracts.clear();
                for contract in catalog.operations.iter().take(self.capacity) {
                    if self
                        .contracts
                        .insert(contract.id.clone(), contract.idempotency)
                        .is_some()
                    {
                        return Err(ClientError::Protocol);
                    }
                }
            }
            _ => {}
        }
        self.requests.pending.remove(id);
        let delivery = if attach && gap {
            self.expired()?
        } else {
            Delivery::Unsequenced
        };
        Ok((
            Correlated::Answer {
                request: id.clone(),
                answer: response.header.id.clone(),
            },
            delivery,
        ))
    }

    fn expired(&mut self) -> Result<Delivery, ClientError> {
        self.tracker.mark_discontinuity()?;
        Ok(Delivery::ReplayExpired {
            resume_from: self.tracker.confirmed_cursor(),
        })
    }

    /// Confirm only a delivery from this stream generation, in contiguous order.
    /// Confirmation does not transmit an acknowledgement.
    ///
    /// # Errors
    /// Rejects stale, altered, duplicate-delivery, non-event or out-of-order frames.
    pub fn confirm_processed(&mut self, processed: &Processed) -> Result<(), ClientError> {
        let (Frame::Event(event), Delivery::Deliver { sequence }) =
            (&processed.frame, &processed.delivery)
        else {
            return Err(ClientError::NotPendingConfirmation);
        };
        if processed.generation != self.tracker.generation()
            || event.header.metadata.position.sequence.get() != *sequence
        {
            return Err(ClientError::NotPendingConfirmation);
        }
        self.tracker.check_pending(event)?;
        self.tracker.confirm(*sequence)
    }

    /// Send a cumulative acknowledgement for newly confirmed observations.
    /// Positive ACKs require no reply and never consume a pending request slot.
    /// # Errors
    /// Requires an open attachment; transport failures require reconnection.
    pub async fn acknowledge_confirmed(
        &mut self,
        timestamp: i64,
    ) -> Result<Option<FrameId>, SendError<C::Error>> {
        self.ready()?;
        if self.interrupted {
            return Err(ClientError::Attachment.into());
        }
        let binding = self.binding.as_ref().ok_or(ClientError::Attachment)?;
        let Some(position) = self.tracker.cursor() else {
            return Ok(None);
        };
        if self.last_ack.as_ref() == Some(&position) {
            return Ok(None);
        }
        let id = FrameId::generate();
        let ack = Ack {
            attachment: binding.attachment.clone(),
            position: position.clone(),
        };
        self.write(Envelope::new(id.clone(), timestamp, (), Control::Ack(ack)).into())
            .await?;
        self.last_ack = Some(position);
        Ok(Some(id))
    }

    /// Request retransmission after the application-confirmed position.
    /// Outstanding unconfirmed deliveries are invalidated, not acknowledged.
    /// # Errors
    /// Requires an active binding, a fresh generation and successful I/O.
    pub async fn replay(&mut self, timestamp: i64) -> Result<FrameId, SendError<C::Error>> {
        self.ready()?;
        if self.interrupted {
            return Err(ClientError::Attachment.into());
        }
        let binding = self.binding.as_ref().ok_or(ClientError::Attachment)?;
        let request = Replay {
            attachment: binding.attachment.clone(),
            after: self.cursor(),
        };
        self.tracker.mark_discontinuity()?;
        let id = FrameId::generate();
        self.write(Envelope::new(id.clone(), timestamp, (), Control::Replay(request)).into())
            .await?;
        self.replay = Some(id.clone());
        Ok(id)
    }
}
