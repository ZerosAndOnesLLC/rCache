//! Pub/sub registry: channels, patterns and shard channels (SSUBSCRIBE /
//! SPUBLISH), with a per-client index so counts and disconnects cost only
//! that client's own subscriptions.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use tokio::sync::mpsc::UnboundedSender;

use crate::protocol::RespValue;

/// The three subscription namespaces.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SubKind {
    /// SUBSCRIBE / PUBLISH.
    Channel,
    /// PSUBSCRIBE (glob patterns matched by PUBLISH).
    Pattern,
    /// SSUBSCRIBE / SPUBLISH (shard channels; independent of the others).
    Shard,
}

impl SubKind {
    /// Reply verb for (un)subscribing, e.g. `ssubscribe` / `sunsubscribe`.
    pub fn verb(self, subscribe: bool) -> &'static str {
        match (self, subscribe) {
            (SubKind::Channel, true) => "subscribe",
            (SubKind::Channel, false) => "unsubscribe",
            (SubKind::Pattern, true) => "psubscribe",
            (SubKind::Pattern, false) => "punsubscribe",
            (SubKind::Shard, true) => "ssubscribe",
            (SubKind::Shard, false) => "sunsubscribe",
        }
    }
}

/// One client's subscriptions and where to deliver its messages.
struct ClientSubs {
    sender: UnboundedSender<RespValue>,
    channels: HashSet<Bytes>,
    patterns: HashSet<Bytes>,
    shard: HashSet<Bytes>,
}

impl ClientSubs {
    fn set(&self, kind: SubKind) -> &HashSet<Bytes> {
        match kind {
            SubKind::Channel => &self.channels,
            SubKind::Pattern => &self.patterns,
            SubKind::Shard => &self.shard,
        }
    }

    fn set_mut(&mut self, kind: SubKind) -> &mut HashSet<Bytes> {
        match kind {
            SubKind::Channel => &mut self.channels,
            SubKind::Pattern => &mut self.patterns,
            SubKind::Shard => &mut self.shard,
        }
    }

    fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shard.is_empty()
    }
}

#[derive(Default)]
pub struct PubSubManager {
    /// channel -> subscribed client ids
    channels: HashMap<Bytes, HashSet<u64>>,
    /// pattern -> subscribed client ids
    patterns: HashMap<Bytes, HashSet<u64>>,
    /// shard channel -> subscribed client ids
    shard_channels: HashMap<Bytes, HashSet<u64>>,
    clients: HashMap<u64, ClientSubs>,
}

impl PubSubManager {
    pub fn new() -> Self {
        Self::default()
    }

    fn index_mut(&mut self, kind: SubKind) -> &mut HashMap<Bytes, HashSet<u64>> {
        match kind {
            SubKind::Channel => &mut self.channels,
            SubKind::Pattern => &mut self.patterns,
            SubKind::Shard => &mut self.shard_channels,
        }
    }

    /// Subscribe `client_id` to `name`. Returns false if it already was.
    pub fn subscribe(
        &mut self,
        kind: SubKind,
        client_id: u64,
        name: Bytes,
        sender: &UnboundedSender<RespValue>,
    ) -> bool {
        let client = self.clients.entry(client_id).or_insert_with(|| ClientSubs {
            sender: sender.clone(),
            channels: HashSet::new(),
            patterns: HashSet::new(),
            shard: HashSet::new(),
        });
        if !client.set_mut(kind).insert(name.clone()) {
            return false;
        }
        self.index_mut(kind)
            .entry(name)
            .or_default()
            .insert(client_id);
        true
    }

    /// Unsubscribe `client_id` from `name`. Returns false if it wasn't.
    pub fn unsubscribe(&mut self, kind: SubKind, client_id: u64, name: &Bytes) -> bool {
        let Some(client) = self.clients.get_mut(&client_id) else {
            return false;
        };
        if !client.set_mut(kind).remove(name) {
            return false;
        }
        if client.is_empty() {
            self.clients.remove(&client_id);
        }
        let index = self.index_mut(kind);
        if let Some(ids) = index.get_mut(name) {
            ids.remove(&client_id);
            if ids.is_empty() {
                index.remove(name);
            }
        }
        true
    }

    /// The client's subscriptions of one kind.
    pub fn client_subscriptions(&self, kind: SubKind, client_id: u64) -> Vec<Bytes> {
        self.clients
            .get(&client_id)
            .map(|c| c.set(kind).iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Drop every subscription of a client (disconnect, RESET).
    pub fn remove_client(&mut self, client_id: u64) {
        let Some(client) = self.clients.remove(&client_id) else {
            return;
        };
        for (kind, names) in [
            (SubKind::Channel, client.channels),
            (SubKind::Pattern, client.patterns),
            (SubKind::Shard, client.shard),
        ] {
            let index = self.index_mut(kind);
            for name in names {
                if let Some(ids) = index.get_mut(&name) {
                    ids.remove(&client_id);
                    if ids.is_empty() {
                        index.remove(&name);
                    }
                }
            }
        }
    }

    /// PUBLISH: deliver to channel subscribers and matching patterns. Returns
    /// the number of deliveries. Clients whose receiver is gone are dropped.
    pub fn publish(&mut self, channel: &Bytes, message: &Bytes) -> i64 {
        let mut count = 0i64;
        let mut dead: Vec<u64> = Vec::new();
        let mut send = |id: &u64, msg: RespValue| match self.clients.get(id) {
            Some(c) if c.sender.send(msg).is_ok() => count += 1,
            Some(_) => dead.push(*id),
            None => {}
        };

        if let Some(ids) = self.channels.get(channel) {
            for id in ids {
                send(
                    id,
                    RespValue::array(vec![
                        RespValue::bulk_string(Bytes::from_static(b"message")),
                        RespValue::bulk_string(channel.clone()),
                        RespValue::bulk_string(message.clone()),
                    ]),
                );
            }
        }
        if !self.patterns.is_empty() {
            let channel_str = String::from_utf8_lossy(channel);
            for (pattern, ids) in &self.patterns {
                if crate::storage::db::glob_match(&String::from_utf8_lossy(pattern), &channel_str) {
                    for id in ids {
                        send(
                            id,
                            RespValue::array(vec![
                                RespValue::bulk_string(Bytes::from_static(b"pmessage")),
                                RespValue::bulk_string(pattern.clone()),
                                RespValue::bulk_string(channel.clone()),
                                RespValue::bulk_string(message.clone()),
                            ]),
                        );
                    }
                }
            }
        }

        for id in dead {
            self.remove_client(id);
        }
        count
    }

    /// SPUBLISH: deliver to shard-channel subscribers only.
    pub fn spublish(&mut self, channel: &Bytes, message: &Bytes) -> i64 {
        let mut count = 0i64;
        let mut dead: Vec<u64> = Vec::new();
        if let Some(ids) = self.shard_channels.get(channel) {
            for id in ids {
                let msg = RespValue::array(vec![
                    RespValue::bulk_string(Bytes::from_static(b"smessage")),
                    RespValue::bulk_string(channel.clone()),
                    RespValue::bulk_string(message.clone()),
                ]);
                match self.clients.get(id) {
                    Some(c) if c.sender.send(msg).is_ok() => count += 1,
                    Some(_) => dead.push(*id),
                    None => {}
                }
            }
        }
        for id in dead {
            self.remove_client(id);
        }
        count
    }

    /// Active channels (with at least one subscriber) of a kind matching an
    /// optional glob (PUBSUB CHANNELS / SHARDCHANNELS).
    pub fn active(&self, kind: SubKind, pattern: Option<&str>) -> Vec<Bytes> {
        let index = match kind {
            SubKind::Channel => &self.channels,
            SubKind::Pattern => &self.patterns,
            SubKind::Shard => &self.shard_channels,
        };
        index
            .iter()
            .filter(|(_, ids)| !ids.is_empty())
            .filter(|(name, _)| {
                pattern.is_none_or(|p| {
                    crate::storage::db::glob_match(p, &String::from_utf8_lossy(name))
                })
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Subscribers of one channel (PUBSUB NUMSUB / SHARDNUMSUB).
    pub fn subscribers(&self, kind: SubKind, name: &Bytes) -> usize {
        let index = match kind {
            SubKind::Channel => &self.channels,
            SubKind::Pattern => &self.patterns,
            SubKind::Shard => &self.shard_channels,
        };
        index.get(name).map_or(0, HashSet::len)
    }

    /// Unique patterns with subscribers (PUBSUB NUMPAT).
    pub fn pattern_count(&self) -> usize {
        self.patterns.len()
    }

    /// Distinct channels / patterns / shard channels with subscribers (INFO).
    pub fn channel_count(&self, kind: SubKind) -> usize {
        match kind {
            SubKind::Channel => self.channels.len(),
            SubKind::Pattern => self.patterns.len(),
            SubKind::Shard => self.shard_channels.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rx() -> (
        UnboundedSender<RespValue>,
        tokio::sync::mpsc::UnboundedReceiver<RespValue>,
    ) {
        tokio::sync::mpsc::unbounded_channel()
    }

    #[test]
    fn shard_channels_are_a_separate_namespace() {
        let mut ps = PubSubManager::new();
        let (tx, mut r) = rx();
        let ch = Bytes::from_static(b"ch");
        assert!(ps.subscribe(SubKind::Shard, 1, ch.clone(), &tx));
        assert!(!ps.subscribe(SubKind::Shard, 1, ch.clone(), &tx));
        assert_eq!(ps.publish(&ch, &Bytes::from_static(b"x")), 0);
        assert_eq!(ps.spublish(&ch, &Bytes::from_static(b"y")), 1);
        let RespValue::Array(items) = r.try_recv().unwrap() else {
            panic!("expected an array")
        };
        assert_eq!(
            items[0],
            RespValue::bulk_string(Bytes::from_static(b"smessage"))
        );
        assert_eq!(ps.client_subscriptions(SubKind::Shard, 1).len(), 1);
        assert_eq!(ps.client_subscriptions(SubKind::Channel, 1).len(), 0);
    }

    #[test]
    fn remove_client_clears_every_index() {
        let mut ps = PubSubManager::new();
        let (tx, _r) = rx();
        let a = Bytes::from_static(b"a");
        ps.subscribe(SubKind::Channel, 7, a.clone(), &tx);
        ps.subscribe(SubKind::Pattern, 7, Bytes::from_static(b"a*"), &tx);
        ps.subscribe(SubKind::Shard, 7, a.clone(), &tx);
        ps.remove_client(7);
        assert_eq!(ps.subscribers(SubKind::Channel, &a), 0);
        assert_eq!(ps.subscribers(SubKind::Shard, &a), 0);
        assert_eq!(ps.pattern_count(), 0);
        assert!(ps.active(SubKind::Channel, None).is_empty());
    }

    #[test]
    fn unsubscribe_reports_membership() {
        let mut ps = PubSubManager::new();
        let (tx, _r) = rx();
        let a = Bytes::from_static(b"a");
        assert!(!ps.unsubscribe(SubKind::Channel, 1, &a));
        ps.subscribe(SubKind::Channel, 1, a.clone(), &tx);
        assert!(ps.unsubscribe(SubKind::Channel, 1, &a));
        assert_eq!(ps.client_subscriptions(SubKind::Channel, 1).len(), 0);
    }
}
