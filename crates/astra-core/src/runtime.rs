use crate::{AstraConfig, CoreEvent, EventBus};
use anyhow::{anyhow, Result};
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
};
use tracing::info;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RuntimeState {
    Created = 0,
    Running = 1,
    Stopping = 2,
    Stopped = 3,
}

impl RuntimeState {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Created,
            1 => Self::Running,
            2 => Self::Stopping,
            _ => Self::Stopped,
        }
    }
}

#[derive(Clone)]
pub struct AstraRuntime {
    config: Arc<AstraConfig>,
    events: EventBus,
    state: Arc<AtomicU8>,
}

impl AstraRuntime {
    pub fn new(config: AstraConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config: Arc::new(config),
            events: EventBus::new(256),
            state: Arc::new(AtomicU8::new(RuntimeState::Created as u8)),
        })
    }

    pub fn config(&self) -> &AstraConfig {
        &self.config
    }

    pub fn events(&self) -> EventBus {
        self.events.clone()
    }

    pub fn state(&self) -> RuntimeState {
        RuntimeState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// Transition the runtime from Created to Running exactly once.
    pub fn start(&self) -> Result<()> {
        self.state
            .compare_exchange(
                RuntimeState::Created as u8,
                RuntimeState::Running as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|actual| {
                let actual_state = RuntimeState::from_u8(actual);
                anyhow!("cannot start Astra Core from state {actual_state:?}")
            })?;

        info!(
            runtime = %self.config.runtime.name,
            environment = %self.config.runtime.environment,
            "Astra Core runtime started"
        );
        self.events.publish(CoreEvent::RuntimeStarted);
        Ok(())
    }

    /// Transition the runtime from Running through Stopping to Stopped.
    pub fn shutdown(&self) -> Result<()> {
        self.state
            .compare_exchange(
                RuntimeState::Running as u8,
                RuntimeState::Stopping as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|actual| {
                let actual_state = RuntimeState::from_u8(actual);
                anyhow!("cannot shut down Astra Core from state {actual_state:?}")
            })?;

        info!("Astra Core runtime stopping");
        self.events.publish(CoreEvent::RuntimeStopping);
        self.state
            .store(RuntimeState::Stopped as u8, Ordering::Release);
        self.events.publish(CoreEvent::RuntimeStopped);
        info!("Astra Core runtime stopped");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_transitions_and_emits_events() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        let mut receiver = runtime.events().subscribe();

        assert_eq!(runtime.state(), RuntimeState::Created);
        runtime.start().unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);
        assert_eq!(receiver.try_recv().unwrap(), CoreEvent::RuntimeStarted);

        runtime.shutdown().unwrap();
        assert_eq!(runtime.state(), RuntimeState::Stopped);
        assert_eq!(receiver.try_recv().unwrap(), CoreEvent::RuntimeStopping);
        assert_eq!(receiver.try_recv().unwrap(), CoreEvent::RuntimeStopped);
    }

    #[test]
    fn runtime_cannot_be_started_twice() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();

        runtime.start().unwrap();
        assert!(runtime.start().is_err());
    }

    #[test]
    fn runtime_cannot_be_shutdown_before_start() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();

        assert!(runtime.shutdown().is_err());
        assert_eq!(runtime.state(), RuntimeState::Created);
    }
}
