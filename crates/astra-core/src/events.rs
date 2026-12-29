use tokio::sync::broadcast;

/// Typed internal events. Payloads should remain small; large data belongs in storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreEvent {
    RuntimeStarted,
    RuntimeStopping,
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

    pub fn publish(&self, event: CoreEvent) {
        // No subscribers is a normal condition during early startup.
        let _ = self.tx.send(event);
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
        let mut rx = bus.subscribe();
        bus.publish(CoreEvent::RuntimeStarted);
        assert_eq!(rx.recv().await.unwrap(), CoreEvent::RuntimeStarted);
    }
}
