//! Disconnecting clients when ACL changes require it (a user deleted or
//! replaced, or channel permissions revoked from subscribers), as Redis does.

use bytes::Bytes;

use super::SharedState;
use super::pubsub::SubKind;

impl crate::command::acl::ClientControl for SharedState {
    fn kill_clients_of(&self, users: &dyn Fn(&str) -> bool) {
        for h in self.clients.all() {
            if users(&h.user()) {
                h.kill();
            }
        }
    }

    fn kill_pubsub_clients_of(&self, user: &str, allowed: &dyn Fn(&[Bytes], &[Bytes]) -> bool) {
        let candidates: Vec<_> = self
            .clients
            .all()
            .into_iter()
            .filter(|h| h.is_pubsub() && h.user() == user)
            .collect();
        if candidates.is_empty() {
            return;
        }
        let pubsub = self.pubsub();
        for h in candidates {
            // Shard channels are checked like channels, as in Redis.
            let mut channels = pubsub.client_subscriptions(SubKind::Channel, h.id);
            channels.extend(pubsub.client_subscriptions(SubKind::Shard, h.id));
            let patterns = pubsub.client_subscriptions(SubKind::Pattern, h.id);
            if !allowed(&channels, &patterns) {
                h.kill();
            }
        }
    }
}
