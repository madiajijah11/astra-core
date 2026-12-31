use crate::{AstraConfig, CoreEvent, EventBus};
use anyhow::{anyhow, Result};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{timeout_at, Instant},
};
use tracing::{error, info, warn};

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
    shutdown_tx: watch::Sender<bool>,
    managed_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl AstraRuntime {
    pub fn new(config: AstraConfig) -> Result<Self> {
        config.validate()?;
        let (shutdown_tx, _) = watch::channel(false);
        Ok(Self {
            config: Arc::new(config),
            events: EventBus::new(256),
            state: Arc::new(AtomicU8::new(RuntimeState::Created as u8)),
            shutdown_tx,
            managed_tasks: Arc::new(Mutex::new(Vec::new())),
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

    /// Subscribe to the runtime shutdown signal for managed services.
    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    /// Register a Tokio task under runtime ownership. The task must observe
    /// shutdown_receiver() and exit cooperatively.
    pub fn spawn_managed_task<F>(&self, name: &'static str, future: F) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        if self.state() != RuntimeState::Running {
            anyhow::bail!(
                "cannot register managed task '{name}' while runtime is {:?}",
                self.state()
            );
        }

        let handle = tokio::spawn(async move {
            if let Err(error) = future.await {
                error!(task = name, error = ?error, "Astra Core managed task stopped with an error");
            } else {
                info!(task = name, "Astra Core managed task stopped");
            }
        });

        let mut tasks = self
            .managed_tasks
            .lock()
            .map_err(|_| anyhow!("Astra Core managed task registry is poisoned"))?;
        if self.state() != RuntimeState::Running {
            handle.abort();
            anyhow::bail!("runtime began shutdown while registering managed task '{name}'");
        }
        tasks.push(handle);
        Ok(())
    }

    fn begin_shutdown(&self) -> Result<()> {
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
        let _ = self.shutdown_tx.send(true);
        Ok(())
    }

    fn finish_shutdown(&self) {
        self.state
            .store(RuntimeState::Stopped as u8, Ordering::Release);
        self.events.publish(CoreEvent::RuntimeStopped);
        info!("Astra Core runtime stopped");
    }

    /// Signal managed services and wait for them to exit. Tasks exceeding the
    /// shared deadline are aborted before the runtime reaches Stopped.
    pub async fn shutdown_and_wait(&self, timeout: Duration) -> Result<()> {
        if timeout.is_zero() {
            anyhow::bail!("managed task shutdown timeout must be greater than zero");
        }
        self.begin_shutdown()?;

        let registered = {
            let mut registry = self
                .managed_tasks
                .lock()
                .map_err(|_| anyhow!("Astra Core managed task registry is poisoned"))?;
            std::mem::take(&mut *registry)
        };
        let mut tasks = registered.into_iter().map(Some).collect::<Vec<_>>();
        let deadline = Instant::now() + timeout;
        let mut task_error = None;
        let mut timed_out = false;

        for index in 0..tasks.len() {
            let mut task = tasks[index]
                .take()
                .expect("managed task slot is populated before it is joined");
            match timeout_at(deadline, &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    task_error.get_or_insert_with(|| {
                        anyhow!("Astra Core managed task join failed: {error}")
                    });
                }
                Err(_) => {
                    timed_out = true;
                    warn!(
                        ?timeout,
                        "managed tasks exceeded graceful shutdown deadline; aborting"
                    );
                    task.abort();
                    for remaining in tasks.iter().flatten() {
                        remaining.abort();
                    }
                    let _ = task.await;
                    for remaining in tasks.into_iter().flatten() {
                        let _ = remaining.await;
                    }
                    break;
                }
            }
        }

        self.finish_shutdown();
        if timed_out {
            anyhow::bail!("one or more Astra Core managed tasks exceeded the shutdown timeout");
        }
        if let Some(error) = task_error {
            return Err(error);
        }
        Ok(())
    }

    /// Transition the runtime from Running through Stopping to Stopped.
    /// Synchronous shutdown for runtimes without active managed tasks.
    /// Use shutdown_and_wait when background services have been registered.
    pub fn shutdown(&self) -> Result<()> {
        let has_active_tasks = self
            .managed_tasks
            .lock()
            .map_err(|_| anyhow!("Astra Core managed task registry is poisoned"))?
            .iter()
            .any(|task| !task.is_finished());
        if has_active_tasks {
            anyhow::bail!("runtime has managed tasks; use shutdown_and_wait");
        }
        self.begin_shutdown()?;
        self.finish_shutdown();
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

    #[tokio::test]
    async fn managed_tasks_receive_shutdown_and_are_joined() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        runtime.start().unwrap();
        let mut shutdown = runtime.shutdown_receiver();
        let stopped = Arc::new(AtomicBool::new(false));
        let task_stopped = Arc::clone(&stopped);

        runtime
            .spawn_managed_task("test-worker", async move {
                loop {
                    if shutdown.changed().await.is_err() || *shutdown.borrow_and_update() {
                        break;
                    }
                }
                task_stopped.store(true, Ordering::Release);
                Ok(())
            })
            .unwrap();

        runtime
            .shutdown_and_wait(Duration::from_secs(1))
            .await
            .unwrap();

        assert!(stopped.load(Ordering::Acquire));
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[tokio::test]
    async fn managed_task_shutdown_timeout_aborts_remaining_tasks() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        runtime.start().unwrap();

        runtime
            .spawn_managed_task("uncooperative-worker", async move {
                std::future::pending::<()>().await;
                Ok(())
            })
            .unwrap();

        assert!(
            runtime
                .shutdown_and_wait(Duration::from_millis(10))
                .await
                .is_err()
        );
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[test]
    fn runtime_cannot_be_shutdown_before_start() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();

        assert!(runtime.shutdown().is_err());
        assert_eq!(runtime.state(), RuntimeState::Created);
    }
}
