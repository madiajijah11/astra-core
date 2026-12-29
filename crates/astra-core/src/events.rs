use tokio::sync::broadcast;

/// Typed internal events. Payloads should remain small; large data belongs in storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreEvent {
    RuntimeStarted,
    RuntimeStopping,
    RuntimeStopped,
    TaskAccepted { task_id: String },
    TaskCompleted { task_id: String },
}

#[derive(Clone)]
pub struct EventBus {
    tx: broadcast::Sender<CoreEvent>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(1));
        Self { tx }
    }

    /// Publish an event and return the number of active receivers.
    /// Publishing with no subscribers is valid and returns zero.
    pub fn publish(&self, event: CoreEvent) -> usize {
        self.tx.send(event).unwrap_or_default()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<CoreEvent> {
        self.tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subscribers_receive_published_events() {
        let bus = EventBus::new(8);
        let mut receiver = bus.subscribe();

        assert_eq!(bus.publish(CoreEvent::RuntimeStarted), 1);
        assert_eq!(receiver.recv().await.unwrap(), CoreEvent::RuntimeStarted);
    }

    #[test]
    fn publishing_without_subscribers_is_not_an_error() {
        let bus = EventBus::new(8);

        assert_eq!(bus.publish(CoreEvent::RuntimeStarted), 0);
    }
}
