//! Managed events never expose legacy response handles.
pub use super::dialog_layer::Dialog;
use super::*;
pub use crate::dialog::dialog::{
    DialogSnapshot, DialogSnapshotState, ReferStatus, SessionIdState, TerminatedReason,
};
use crate::platform::{mpsc, CancellationToken};

/// Response admission for one incoming request. Observe transmission via its receipt.
#[derive(Clone, Debug)]
pub struct TransactionHandle(pub(super) crate::dialog::dialog::TransactionHandle);
impl TransactionHandle {
    pub fn start_response(
        &self,
        status: StatusCode,
        headers: Option<Vec<Header>>,
        body: Option<Vec<u8>>,
    ) -> core::result::Result<ResponseReceipt, ResponseError> {
        self.0.start_response(status, headers, body)
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.0.cancellation()
    }
    pub fn finished(&self) -> CancellationToken {
        self.0.finished()
    }
    pub async fn wait_ack(&self) -> crate::Result<Request> {
        self.0.wait_ack().await
    }
}

#[derive(Clone, Debug)]
pub enum DialogState {
    Calling(DialogId),
    Trying(DialogId),
    Early(DialogId, crate::sip::Response),
    WaitAck(DialogId, crate::sip::Response),
    Confirmed(DialogId, crate::sip::Response),
    Updated(DialogId, crate::sip::Request, TransactionHandle),
    Publish(DialogId, crate::sip::Request, TransactionHandle),
    Notify(DialogId, crate::sip::Request, TransactionHandle),
    Refer(DialogId, crate::sip::Request, TransactionHandle),
    Message(DialogId, crate::sip::Request, TransactionHandle),
    Info(DialogId, crate::sip::Request, TransactionHandle),
    Options(DialogId, crate::sip::Request, TransactionHandle),
    Terminated(DialogId, TerminatedReason),
}

impl DialogState {
    pub fn id(&self) -> &DialogId {
        match self {
            DialogState::Calling(id)
            | DialogState::Trying(id)
            | DialogState::Early(id, _)
            | DialogState::WaitAck(id, _)
            | DialogState::Confirmed(id, _)
            | DialogState::Updated(id, _, _)
            | DialogState::Publish(id, _, _)
            | DialogState::Notify(id, _, _)
            | DialogState::Info(id, _, _)
            | DialogState::Options(id, _, _)
            | DialogState::Refer(id, _, _)
            | DialogState::Message(id, _, _)
            | DialogState::Terminated(id, _) => id,
        }
    }

    pub fn can_cancel(&self) -> bool {
        matches!(
            self,
            DialogState::Calling(_) | DialogState::Trying(_) | DialogState::Early(_, _)
        )
    }
    pub fn is_confirmed(&self) -> bool {
        matches!(self, DialogState::Confirmed(_, _))
    }
    pub fn is_terminated(&self) -> bool {
        matches!(self, DialogState::Terminated(_, _))
    }
    pub fn waiting_ack(&self) -> bool {
        matches!(self, DialogState::WaitAck(_, _))
    }
}

impl DialogState {
    pub(super) fn from_core(state: crate::dialog::dialog::DialogState) -> Self {
        use crate::dialog::dialog::DialogState as Core;
        match state {
            Core::Calling(id) => Self::Calling(id),
            Core::Trying(id) => Self::Trying(id),
            Core::Early(id, value) => Self::Early(id, value),
            Core::WaitAck(id, value) => Self::WaitAck(id, value),
            Core::Confirmed(id, value) => Self::Confirmed(id, value),
            Core::Updated(id, value, handle) => Self::Updated(id, value, TransactionHandle(handle)),
            Core::Publish(id, value, handle) => Self::Publish(id, value, TransactionHandle(handle)),
            Core::Notify(id, value, handle) => Self::Notify(id, value, TransactionHandle(handle)),
            Core::Refer(id, value, handle) => Self::Refer(id, value, TransactionHandle(handle)),
            Core::Message(id, value, handle) => Self::Message(id, value, TransactionHandle(handle)),
            Core::Info(id, value, handle) => Self::Info(id, value, TransactionHandle(handle)),
            Core::Options(id, value, handle) => Self::Options(id, value, TransactionHandle(handle)),
            Core::Terminated(id, value) => Self::Terminated(id, value),
        }
    }
}
/// The sender is intentionally opaque; applications cannot inject protocol state.
#[derive(Clone)]
pub struct DialogStateSender(pub(super) crate::dialog::dialog::DialogStateSender);
pub struct DialogStateReceiver(crate::dialog::dialog::DialogStateReceiver);
impl DialogStateReceiver {
    pub async fn recv(&mut self) -> Option<DialogState> {
        self.0.recv().await.map(DialogState::from_core)
    }
}
/// Create a channel without a forwarding task or a second event queue.
pub fn dialog_state_channel() -> (DialogStateSender, DialogStateReceiver) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (DialogStateSender(sender), DialogStateReceiver(receiver))
}

impl core::fmt::Display for DialogState {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            DialogState::Calling(id) => write!(f, "{}(Calling)", id),
            DialogState::Trying(id) => write!(f, "{}(Trying)", id),
            DialogState::Early(id, _) => write!(f, "{}(Early)", id),
            DialogState::WaitAck(id, _) => write!(f, "{}(WaitAck)", id),
            DialogState::Confirmed(id, _) => write!(f, "{}(Confirmed)", id),
            DialogState::Updated(id, _, _) => write!(f, "{}(Updated)", id),
            DialogState::Publish(id, _, _) => write!(f, "{}(Publish)", id),
            DialogState::Notify(id, _, _) => write!(f, "{}(Notify)", id),
            DialogState::Info(id, _, _) => write!(f, "{}(Info)", id),
            DialogState::Options(id, _, _) => write!(f, "{}(Options)", id),
            DialogState::Refer(id, _, _) => write!(f, "{}(Refer)", id),
            DialogState::Message(id, _, _) => write!(f, "{}(Message)", id),
            DialogState::Terminated(id, reason) => write!(f, "{}(Terminated {:?})", id, reason),
        }
    }
}
