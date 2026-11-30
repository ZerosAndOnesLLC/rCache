//! Disconnecting clients when ACL changes require it (a user deleted or
//! replaced, or channel permissions revoked from subscribers), as Redis does.

use bytes::Bytes;

use super::SharedState;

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
            let of_client =
                |m: &std::collections::HashMap<Bytes, std::collections::HashSet<u64>>| {
                    m.iter()
                        .filter(|(_, ids)| ids.contains(&h.id))
                        .map(|(c, _)| c.clone())
                        .collect::<Vec<Bytes>>()
                };
            let channels = of_client(&pubsub.channels);
            let patterns = of_client(&pubsub.patterns);
            if !allowed(&channels, &patterns) {
                h.kill();
            }
        }
    }
}
