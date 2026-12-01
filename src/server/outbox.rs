//! Messages queued for a client outside its own replies (pub/sub messages,
//! MONITOR lines). The queue is the client's output buffer: its size is
//! accounted on the client (CLIENT LIST omem) and limited by
//! client-output-buffer-limit, so a subscriber that stops reading is
//! disconnected instead of growing the queue without bound.

use std::sync::Arc;

use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::error::SendError;

use super::clients::ClientHandle;
use crate::protocol::RespValue;

/// Sending side of a client's message queue.
#[derive(Clone)]
pub struct Outbox {
    tx: UnboundedSender<RespValue>,
    /// The receiving client, for output-buffer accounting (`None` in unit
    /// tests).
    client: Option<Arc<ClientHandle>>,
}

impl Outbox {
    pub fn new(tx: UnboundedSender<RespValue>, client: Option<Arc<ClientHandle>>) -> Self {
        Self { tx, client }
    }

    /// Queue `msg`. A client over its output-buffer limit is killed and the
    /// message dropped (still `Ok`: the client counts as subscribed until
    /// its connection is gone). `Err` when the receiver is gone. O(1)
    /// besides the message's size estimate.
    pub fn send(&self, msg: RespValue) -> Result<(), SendError<RespValue>> {
        if let Some(client) = &self.client
            && !client.obuf_add(msg.size_hint())
        {
            if self.tx.is_closed() {
                return Err(SendError(msg));
            }
            return Ok(());
        }
        self.tx.send(msg)
    }
}
