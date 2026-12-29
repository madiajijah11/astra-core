use crate::{AstraConfig, CoreEvent, EventBus};
use tracing::info;

#[derive(Clone)]
pub struct AstraRuntime {
    config: AstraConfig,
    events: EventBus,
}

impl AstraRuntime {
    pub fn new(config: AstraConfig) -> Self {
        Self {
            config,
            events: EventBus::new(256),
        }
    }

    pub fn config(&self) -> &AstraConfig {
        &self.config
    }

    pub fn events(&self) -> EventBus {
        self.events.clone()
    }

    pub fn start(&self) {
        info!(
            runtime = %self.config.runtime.name,
            environment = %self.config.runtime.environment,
            "Astra Core runtime started"
        );
        self.events.publish(CoreEvent::RuntimeStarted);
    }

    pub fn shutdown(&self) {
        info!("Astra Core runtime stopping");
        self.events.publish(CoreEvent::RuntimeStopping);
    }
}
