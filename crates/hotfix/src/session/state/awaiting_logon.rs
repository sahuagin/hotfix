use crate::Application;
use crate::config::SessionRole;
use crate::message::logon::{Logon, ResetSeqNumConfig};
use crate::message::resend_request::ResendRequest;
use crate::message::verification::VerificationFlags;
use crate::session::ctx::{PreProcessDecision, SessionCtx, TransitionResult, VerificationResult};
use crate::session::error::{InternalSendResultExt, SessionOperationError};
use crate::session::inbound::{self, VerificationOutcome};
use crate::session::outbound;
use crate::session::state::{AwaitingResendState, SessionState};
use crate::transport::writer::WriterRef;
use hotfix_message::Part;
use hotfix_message::message::Message;
use hotfix_message::session_fields::{HEART_BT_INT, MSG_TYPE, RESET_SEQ_NUM_FLAG};
use hotfix_store::MessageStore;
use tokio::time::Instant;
use tracing::debug;

pub(crate) struct AwaitingLogonState {
    /// The writer's reference to send messages to the counterparty
    pub(crate) writer: WriterRef,
    /// Indicates whether we have sent Logon - safeguards against accidental double sends
    pub(crate) logon_sent: bool,
    /// When we are expecting the Logon response at the latest. `None` once
    /// the timeout has fired and the disconnect is under way: the session
    /// loop's peer-timer arm sleeps until this deadline, so an elapsed one
    /// left in place would fire again on every iteration until the reader's
    /// Disconnected event arrives.
    pub(crate) logon_timeout: Option<Instant>,
}

fn is_logon(message: &Message) -> bool {
    message
        .header()
        .get::<&str>(MSG_TYPE)
        .is_ok_and(|t| t == Logon::MSG_TYPE)
}

impl AwaitingLogonState {
    pub(crate) fn pre_process_inbound(&self, message: Message) -> PreProcessDecision {
        if is_logon(&message) {
            PreProcessDecision::Accept(message)
        } else {
            PreProcessDecision::Disconnect
        }
    }

    pub(crate) async fn on_peer_logon<A: Application, S: MessageStore>(
        &self,
        ctx: &mut SessionCtx<A, S>,
        message: &Message,
    ) -> Result<TransitionResult, SessionOperationError> {
        let heartbeat_interval = self.establish(ctx, message).await?;
        ctx.store.increment_target_seq_number().await?;
        Ok(TransitionResult::TransitionTo(SessionState::new_active(
            self.writer.clone(),
            heartbeat_interval,
        )))
    }

    /// The peer's Logon establishes the session: an acceptor answers it, and the
    /// application hears `on_logon`. Returns the heartbeat interval the session
    /// runs on from here. Sequence accounting is the caller's: a Logon in
    /// sequence is counted, one above the expected number is covered by the
    /// resend it triggers.
    async fn establish<A: Application, S: MessageStore>(
        &self,
        ctx: &mut SessionCtx<A, S>,
        message: &Message,
    ) -> Result<u64, SessionOperationError> {
        // The logon asymmetry lives here. An acceptor answers the peer's
        // Logon before going Active: per spec it adopts the initiator's
        // HeartBtInt(108), and a 141=Y request is acknowledged with 141=Y
        // (the store was already reset before verification — see
        // `process_message`). `logon_sent` guards the initiator path, whose
        // own Logon went out on connect. The initiator keeps timing
        // heartbeats off its configured interval, unchanged.
        let heartbeat_interval = if ctx.config.role == SessionRole::Acceptor {
            message
                .get(HEART_BT_INT)
                .unwrap_or(ctx.config.heartbeat_interval)
        } else {
            ctx.config.heartbeat_interval
        };
        if ctx.config.role == SessionRole::Acceptor && !self.logon_sent {
            let reset_config = if message.get(RESET_SEQ_NUM_FLAG).unwrap_or(false) {
                ResetSeqNumConfig::Reset
            } else {
                ResetSeqNumConfig::NoReset(None)
            };
            outbound::send_message(
                ctx,
                &self.writer,
                Logon::new(heartbeat_interval, reset_config),
            )
            .await
            .with_send_context("logon reply")?;
        }
        ctx.application.on_logon().await;
        Ok(heartbeat_interval)
    }

    pub(crate) async fn handle_verification_issue<A: Application, S: MessageStore>(
        &self,
        ctx: &mut SessionCtx<A, S>,
        message: &Message,
        flags: VerificationFlags,
    ) -> Result<VerificationResult, SessionOperationError> {
        match inbound::verify_and_handle_errors(ctx, &self.writer, message, flags).await {
            VerificationOutcome::Ok => Ok(VerificationResult::Passed),
            VerificationOutcome::Handled(result) => Ok(VerificationResult::Issue(result)),
            VerificationOutcome::SequenceGap { expected, actual } => {
                // A Logon above the expected MsgSeqNum is still the logon (FIX
                // session rules: process it, then request the gap). The session
                // is established here, before the ResendRequest goes out;
                // AwaitingResend goes Active on its own once the gap is filled,
                // and the resend accounts for the Logon's own number. Without
                // this the Logon fell through: the engine reached Active by way
                // of the resend and the application never heard `on_logon`.
                if is_logon(message) {
                    self.establish(ctx, message).await?;
                }
                debug!(
                    "we are behind target (ours: {expected}, theirs: {actual}), requesting resend."
                );
                let awaiting_resend =
                    AwaitingResendState::new(self.writer.clone(), expected, actual);
                let request = ResendRequest::new(expected, actual);
                outbound::send_message(ctx, &self.writer, request)
                    .await
                    .with_send_context("resend request")?;
                Ok(VerificationResult::Issue(TransitionResult::TransitionTo(
                    SessionState::AwaitingResend(awaiting_resend),
                )))
            }
        }
    }
}
