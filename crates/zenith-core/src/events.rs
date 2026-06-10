//! Typed event model and broadcast channel aliases.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::errors::{Result, SystemError, ZenithError};
use crate::types::{ByteSize, ChunkKey, NodeId, NodeState, PeerAddress};

/// Default capacity for the node-wide event broadcast channel.
pub const DEFAULT_EVENT_CHANNEL_CAPACITY: usize = 256;

/// Sender half of the Zenith event bus.
pub type EventSender = broadcast::Sender<ZenithEvent>;

/// Receiver half of the Zenith event bus.
pub type EventReceiver = broadcast::Receiver<ZenithEvent>;

/// All events emitted within a Zenith node, grouped by domain.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "domain", content = "payload", rename_all = "snake_case")]
pub enum ZenithEvent {
    Node(NodeEvent),
    Task(TaskEvent),
    Storage(StorageEvent),
}

/// Node lifecycle and cluster membership events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeEvent {
    Starting {
        node_id: NodeId,
        at: u64,
    },
    Started {
        node_id: NodeId,
        listen_addr: String,
        at: u64,
    },
    StateChanged {
        node_id: NodeId,
        from: NodeState,
        to: NodeState,
        at: u64,
    },
    PeerDiscovered {
        peer: PeerAddress,
        at: u64,
    },
    PeerLost {
        node_id: NodeId,
        reason: String,
        at: u64,
    },
    Stopping {
        node_id: NodeId,
        at: u64,
    },
    Stopped {
        node_id: NodeId,
        at: u64,
    },
}

/// Task scheduling and execution events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskEvent {
    Submitted {
        task_id: String,
        node_id: NodeId,
        at: u64,
    },
    Started {
        task_id: String,
        worker_node_id: NodeId,
        at: u64,
    },
    Progress {
        task_id: String,
        percent: u8,
        at: u64,
    },
    Completed {
        task_id: String,
        duration_ms: u64,
        at: u64,
    },
    Failed {
        task_id: String,
        reason: String,
        at: u64,
    },
    Cancelled {
        task_id: String,
        at: u64,
    },
}

/// Storage, chunk transfer, and replication events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StorageEvent {
    ChunkStored {
        key: ChunkKey,
        size: ByteSize,
        node_id: NodeId,
        at: u64,
    },
    ChunkDeleted {
        key: ChunkKey,
        node_id: NodeId,
        at: u64,
    },
    ChunkReplicated {
        key: ChunkKey,
        source: NodeId,
        target: NodeId,
        at: u64,
    },
    TransferStarted {
        key: ChunkKey,
        from: NodeId,
        to: NodeId,
        bytes: ByteSize,
        at: u64,
    },
    TransferCompleted {
        key: ChunkKey,
        from: NodeId,
        to: NodeId,
        duration_ms: u64,
        at: u64,
    },
    TransferFailed {
        key: ChunkKey,
        from: NodeId,
        to: NodeId,
        reason: String,
        at: u64,
    },
}

/// Marker trait for typed events that can be lifted into [`ZenithEvent`].
pub trait IntoZenithEvent {
    /// Converts this value into a [`ZenithEvent`].
    fn into_zenith_event(self) -> ZenithEvent;
}

impl IntoZenithEvent for NodeEvent {
    fn into_zenith_event(self) -> ZenithEvent {
        ZenithEvent::Node(self)
    }
}

impl IntoZenithEvent for TaskEvent {
    fn into_zenith_event(self) -> ZenithEvent {
        ZenithEvent::Task(self)
    }
}

impl IntoZenithEvent for StorageEvent {
    fn into_zenith_event(self) -> ZenithEvent {
        ZenithEvent::Storage(self)
    }
}

/// Creates a bounded broadcast channel for [`ZenithEvent`].
#[must_use]
pub fn event_channel(capacity: usize) -> (EventSender, EventReceiver) {
    broadcast::channel(capacity)
}

/// Creates a broadcast channel with [`DEFAULT_EVENT_CHANNEL_CAPACITY`].
#[must_use]
pub fn default_event_channel() -> (EventSender, EventReceiver) {
    event_channel(DEFAULT_EVENT_CHANNEL_CAPACITY)
}

/// Thin wrapper around a broadcast sender for publishing typed events.
#[derive(Debug, Clone)]
pub struct EventBus {
    sender: EventSender,
}

impl EventBus {
    /// Creates an event bus backed by a new channel with the given capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = event_channel(capacity);
        Self { sender }
    }

    /// Creates an event bus with the default channel capacity.
    #[must_use]
    pub fn with_default_capacity() -> Self {
        Self::new(DEFAULT_EVENT_CHANNEL_CAPACITY)
    }

    /// Wraps an existing broadcast sender.
    #[must_use]
    pub fn from_sender(sender: EventSender) -> Self {
        Self { sender }
    }

    /// Subscribes a new receiver to this bus.
    #[must_use]
    pub fn subscribe(&self) -> EventReceiver {
        self.sender.subscribe()
    }

    /// Returns a clone of the underlying sender.
    #[must_use]
    pub fn sender(&self) -> EventSender {
        self.sender.clone()
    }

    /// Publishes an event, returning the number of active subscribers notified.
    ///
    /// # Errors
    ///
    /// Returns [`ZenithError::System`] only when all receivers have been dropped
    /// (channel closed). Having zero subscribers is valid and returns `Ok(0)`.
    pub fn publish(&self, event: ZenithEvent) -> Result<usize> {
        match self.sender.send(event) {
            Ok(n) => Ok(n),
            Err(_) if self.sender.receiver_count() == 0 => Ok(0),
            Err(_) => Err(ZenithError::System(SystemError::ShuttingDown)),
        }
    }

    /// Publishes any value implementing [`IntoZenithEvent`].
    pub fn publish_typed<E: IntoZenithEvent>(&self, event: E) -> Result<usize> {
        self.publish(event.into_zenith_event())
    }

    /// Current number of active subscribers.
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

/// Receives events from the bus, surfacing lag as a structured error.
#[derive(Debug)]
pub struct EventSubscriber {
    receiver: EventReceiver,
}

impl EventSubscriber {
    /// Creates a subscriber from an existing receiver.
    #[must_use]
    pub fn new(receiver: EventReceiver) -> Self {
        Self { receiver }
    }

    /// Waits for the next event.
    ///
    /// # Errors
    ///
    /// Returns [`ZenithError::Cancelled`] if the channel is closed, or
    /// [`ZenithError::System`] with [`SystemError::EventChannelLagged`] if the
    /// consumer fell behind and missed events.
    pub async fn recv(&mut self) -> Result<ZenithEvent> {
        match self.receiver.recv().await {
            Ok(event) => Ok(event),
            Err(broadcast::error::RecvError::Lagged(n)) => {
                Err(ZenithError::System(SystemError::EventChannelLagged {
                    count: n,
                }))
            }
            Err(broadcast::error::RecvError::Closed) => Err(ZenithError::Cancelled),
        }
    }
}

/// Returns the current time as milliseconds since the Unix epoch.
#[must_use]
pub fn now_epoch_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_without_subscribers_succeeds() {
        let bus = EventBus::with_default_capacity();
        let n = bus
            .publish_typed(NodeEvent::Starting {
                node_id: crate::types::NodeId::new(),
                at: 0,
            })
            .expect("publish should not fail without subscribers");
        assert_eq!(n, 0);
    }

    #[test]
    fn subscriber_receives_published_event() {
        let bus = EventBus::with_default_capacity();
        let mut sub = EventSubscriber::new(bus.subscribe());

        let node_id = crate::types::NodeId::new();
        bus.publish_typed(NodeEvent::Starting { node_id, at: 42 })
            .expect("publish failed");

        let event = sub.receiver.try_recv().expect("event bekleniyor");
        assert_eq!(
            event,
            ZenithEvent::Node(NodeEvent::Starting { node_id, at: 42 })
        );
    }

    #[test]
    fn multiple_subscribers_all_receive() {
        let bus = EventBus::with_default_capacity();
        let mut sub1 = EventSubscriber::new(bus.subscribe());
        let mut sub2 = EventSubscriber::new(bus.subscribe());

        let node_id = crate::types::NodeId::new();
        let n = bus
            .publish_typed(NodeEvent::Starting { node_id, at: 0 })
            .expect("publish failed");

        assert_eq!(n, 2, "iki subscriber bildirilmeli");
        assert!(sub1.receiver.try_recv().is_ok(), "sub1 almalı");
        assert!(sub2.receiver.try_recv().is_ok(), "sub2 almalı");
    }

    #[test]
    fn subscriber_count_is_accurate() {
        let bus = EventBus::with_default_capacity();
        assert_eq!(bus.subscriber_count(), 0);

        let _sub1 = bus.subscribe();
        assert_eq!(bus.subscriber_count(), 1);

        let _sub2 = bus.subscribe();
        assert_eq!(bus.subscriber_count(), 2);

        drop(_sub1);
        assert_eq!(bus.subscriber_count(), 1);
    }

    #[tokio::test]
    async fn lagged_subscriber_gets_error() {
        // Kapasite 1 olan küçük bir bus — kolayca lag üretelim.
        let bus = EventBus::new(1);
        let mut sub = EventSubscriber::new(bus.subscribe());

        let node_id = crate::types::NodeId::new();

        // İki event gönder, kapasite 1 olduğu için subscriber lag'e düşer.
        bus.publish_typed(NodeEvent::Starting { node_id, at: 0 })
            .ok();
        bus.publish_typed(NodeEvent::Starting { node_id, at: 1 })
            .ok();

        // İlk recv lag hatası vermeli.
        let result = sub.recv().await;
        assert!(
            matches!(
                result,
                Err(ZenithError::System(SystemError::EventChannelLagged { .. }))
            ),
            "lag hatası bekleniyor, gelen: {result:?}"
        );
    }
}
