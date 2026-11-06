use super::*;
use crate::{sip::Uri, transaction::endpoint::EndpointInnerRef};

/// A registry owned by this API. It cannot share live handles with a legacy layer.
pub struct DialogLayer(Arc<crate::dialog::dialog_layer::DialogLayer>);
impl DialogLayer {
    pub fn new(endpoint: EndpointInnerRef) -> Self {
        Self(Arc::new(crate::dialog::dialog_layer::DialogLayer::new(
            endpoint,
        )))
    }
    pub fn new_dialog_state_channel(&self) -> (DialogStateSender, DialogStateReceiver) {
        dialog_state_channel()
    }
    pub fn set_lifecycle_events(&self, sender: Option<DialogLifecycleSender>) {
        self.0.set_lifecycle_events(sender);
    }
    pub fn set_persistence(&self, config: Option<DialogPersistenceConfig>) -> crate::Result<()> {
        self.0.set_persistence(config)
    }
    pub fn set_reliable_provisional(&self, config: Option<ReliableProvisionalConfig>) {
        self.0.set_reliable_provisional(config);
    }
    pub fn set_session_timer(&self, config: Option<SessionTimerConfig>) -> crate::Result<()> {
        self.0.set_session_timer(config)
    }
    pub fn start_invite(
        &self,
        options: InviteOption,
        states: DialogStateSender,
    ) -> crate::Result<(InviteDialog, InitialInviteOperation)> {
        self.0
            .start_invite(options, states.0)
            .map(|(dialog, operation)| (InviteDialog(dialog), InitialInviteOperation(operation)))
    }
    pub fn start_incoming_invite(
        &self,
        transaction: Transaction,
        states: DialogStateSender,
        contact: Option<Uri>,
    ) -> crate::Result<IncomingInvite> {
        self.0
            .start_incoming_invite(transaction, states.0, contact)
            .map(IncomingInvite)
    }
    pub fn start_recovery_termination(
        &self,
        snapshot: DialogSnapshot,
        states: DialogStateSender,
        credential: Option<Credential>,
        headers: Option<Vec<Header>>,
    ) -> crate::Result<DialogOperation> {
        self.0
            .start_recovery_termination(snapshot, states.0, credential, headers)
            .map(DialogOperation)
    }
    pub fn restore_from_snapshot_detailed(
        &self,
        snapshot: DialogSnapshot,
        states: DialogStateSender,
        credential: Option<Credential>,
    ) -> core::result::Result<RestoreOutcome, RestoreError> {
        self.0
            .restore_from_snapshot_detailed(snapshot, states.0, credential)
    }
    pub fn get_dialog(&self, id: &DialogId) -> Option<Dialog> {
        self.0.get_dialog(id).and_then(Dialog::from_core)
    }
    pub fn match_dialog(&self, tx: &Transaction) -> Option<Dialog> {
        self.0.match_dialog(tx).and_then(Dialog::from_core)
    }
    pub fn get_client_dialog_by_call_id(&self, call_id: &str) -> Vec<InviteDialog> {
        self.0
            .get_client_dialog_by_call_id(call_id)
            .into_iter()
            .map(InviteDialog)
            .collect()
    }
    pub fn remove_dialog(&self, id: &DialogId) {
        self.0.remove_dialog(id);
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn dialog_ids(&self) -> Vec<DialogId> {
        self.0.dialog_ids()
    }
}

/// Managed INVITE usages. Other dialog usages have not acquired an owned API yet.
#[derive(Clone)]
#[non_exhaustive]
pub enum Dialog {
    Invite(InviteDialog),
}
impl Dialog {
    fn from_core(dialog: crate::dialog::dialog::Dialog) -> Option<Self> {
        match dialog {
            crate::dialog::dialog::Dialog::Invite(dialog) => {
                Some(Self::Invite(InviteDialog(dialog)))
            }
            _ => None,
        }
    }
    pub fn id(&self) -> DialogId {
        match self {
            Self::Invite(d) => d.id(),
        }
    }
    pub fn state(&self) -> DialogState {
        match self {
            Self::Invite(d) => d.state(),
        }
    }
    pub fn snapshot(&self) -> DialogSnapshot {
        match self {
            Self::Invite(d) => d.snapshot(),
        }
    }
    pub fn start_incoming_request(
        &self,
        tx: Transaction,
    ) -> crate::Result<IncomingRequestOperation> {
        match self {
            Self::Invite(d) => d.start_incoming_request(tx),
        }
    }
}
