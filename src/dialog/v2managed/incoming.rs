use super::*;
/// An owned incoming INVITE exchange, including logical early branches.
#[derive(Clone)]
pub struct IncomingInvite(pub(super) crate::dialog::incoming::IncomingInvite);
impl IncomingInvite {
    pub fn dialog(&self) -> InviteDialog {
        InviteDialog(self.0.dialog())
    }
    pub fn branch(&self) -> core::result::Result<InviteDialog, ResponseError> {
        self.0.branch().map(InviteDialog)
    }
    pub fn cancellation(&self) -> crate::platform::CancellationToken {
        self.0.cancellation()
    }
    pub async fn wait(&self) -> core::result::Result<(), OperationError> {
        self.0.wait().await
    }
}

pub use crate::dialog::incoming::IncomingRequestOperation;
