use super::*;
/// An INVITE session created or restored by a managed layer.
#[derive(Clone)]
pub struct InviteDialog(pub(super) crate::dialog::invite_dialog::InviteDialog);
impl InviteDialog {
    pub fn id(&self) -> DialogId {
        self.0.id()
    }
    pub fn role(&self) -> TransactionRole {
        self.0.role()
    }
    pub fn state(&self) -> DialogState {
        DialogState::from_core(self.0.state())
    }
    pub fn initial_request(&self) -> Request {
        self.0.initial_request()
    }
    pub fn last_remote_ack(&self) -> Option<Request> {
        self.0.last_remote_ack()
    }
    pub fn snapshot(&self) -> DialogSnapshot {
        self.0.snapshot()
    }
    pub fn persistence_status(&self) -> Option<DialogPersistenceStatus> {
        self.0.persistence_status()
    }
    pub fn persistence_barrier(&self) -> PersistenceBarrier {
        self.0.persistence_barrier()
    }
    pub fn session_timer_status(&self) -> Option<SessionTimerStatus> {
        self.0.session_timer_status()
    }
    pub fn start_request(
        &self,
        method: Method,
        headers: Option<Vec<Header>>,
        body: Option<Vec<u8>>,
    ) -> core::result::Result<DialogOperation, AdmissionError> {
        self.0
            .admit_request(method, headers, body)
            .map(DialogOperation)
    }
    pub fn start_reinvite(
        &self,
        headers: Option<Vec<Header>>,
        body: Option<Vec<u8>>,
        options: ReinviteOptions,
    ) -> core::result::Result<DialogOperation, AdmissionError> {
        self.0
            .admit_reinvite(headers, body, options)
            .map(DialogOperation)
    }
    pub fn start_late_answer_cleanup(
        &self,
        completion: &OperationCompletion,
        headers: Option<Vec<Header>>,
    ) -> core::result::Result<DialogOperation, AdmissionError> {
        self.0
            .admit_late_answer_cleanup(&completion.inner, headers)
            .map(DialogOperation)
    }
    pub fn start_response(
        &self,
        status: StatusCode,
        headers: Option<Vec<Header>>,
        body: Option<Vec<u8>>,
    ) -> core::result::Result<ResponseReceipt, ResponseError> {
        self.0.start_response(status, headers, body)
    }
    pub fn start_incoming_request(
        &self,
        transaction: Transaction,
    ) -> crate::Result<IncomingRequestOperation> {
        self.0.start_incoming_request(transaction)
    }
    pub fn start_cancel(&self) -> crate::Result<CancelOperation> {
        self.0.start_cancel()
    }
    pub fn start_termination(
        &self,
        options: TerminationOptions,
    ) -> core::result::Result<TerminationOperation, AdmissionError> {
        self.0.admit_termination(options).map(TerminationOperation)
    }
}
