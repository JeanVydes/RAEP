//! Dispatch with a carrier handoff binding issued only for admitted invocations.
use crate::{
    bounds::ReplyLimit,
    connection::ConnectionContext,
    dispatch::{AdmissionBarrier, RequestClock},
    server::ProtocolServer,
    InvocationDelivery, ServerError,
};
use raep_ports::Authorizer;
use raep_types::{Correlation, Domain, Envelope, FrameId, Request, Response};

impl<D: Domain> ProtocolServer<D> {
    /// Dispatch and return a handoff binding for an admitted invocation.
    /// The carrier must recheck the binding immediately before handing off the response.
    pub async fn dispatch_ordered_with_delivery<A: Authorizer<D::Resource> + Sync>(
        &self,
        connection: &ConnectionContext,
        frame: Envelope<Request<D>>,
        authorizer: &A,
        now_millis: i64,
        barrier: Option<AdmissionBarrier>,
    ) -> (Envelope<Response<D>>, Option<InvocationDelivery<D>>) {
        let read = crate::request_policy::is_query_only(&frame.message);
        let reply = ReplyLimit::new(
            frame.header.id,
            usize::try_from(self.config().connection.frame_bytes.get()).unwrap_or(usize::MAX),
        );
        let clock = RequestClock::new(now_millis);
        let delivery = self.invocation_delivery_authority(&frame.message);
        let result = self
            .dispatch_request(
                connection,
                frame.message,
                authorizer,
                &clock,
                &reply,
                barrier,
            )
            .await;
        let delivery = if result.is_ok() { delivery } else { None };
        let result = self
            .finish_invocation_delivery(authorizer, connection, delivery.as_ref(), &clock, result)
            .await;
        // Reject a connection released or expired while the runtime was working.
        let result = result.and_then(|response| {
            self.validate_connection(connection, clock.now()?)?;
            Ok(response)
        });
        let delivery = if result.is_ok() { delivery } else { None };
        let response = result.unwrap_or_else(|error| Response::Rejected(error.protocol_error()));
        let mut output = Envelope::new(
            FrameId::generate(),
            clock.now().unwrap_or(now_millis),
            Correlation {
                request: reply.request,
            },
            response,
        );
        let mut delivery = delivery;
        if crate::encoded_size(&output, reply.bytes).is_none() {
            let error = if read {
                ServerError::TaskLimit
            } else {
                ServerError::Indeterminate
            };
            output.message = Response::Rejected(error.protocol_error());
            delivery = None;
        }
        (output, delivery)
    }
}
