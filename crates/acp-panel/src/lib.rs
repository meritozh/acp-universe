//! Single-conversation ACP v2 worker and serializable panel snapshots.
mod connection;
mod host;
mod model;
mod provenance;
mod spec;
use connection::{Connection, Turn};
pub use host::PanelHost;
use model::Model;
pub use model::{Choice, Item, PanelState, PermissionState, Status};
pub use provenance::*;
pub use spec::*;
use std::{
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};
use tokio::{
    runtime::Builder,
    sync::{Notify, mpsc, oneshot, watch},
    time::{sleep, timeout},
};

pub const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
pub const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);
pub const PUBLISH_INTERVAL: Duration = Duration::from_millis(50);
pub const QUIT_GRACE: Duration = Duration::from_millis(250);

struct Shared<H: PanelHost> {
    host: H,
    model: Mutex<Model>,
    dirty: Notify,
    snapshots: watch::Sender<PanelState>,
}

impl<H: PanelHost> Shared<H> {
    fn edit<T>(&self, f: impl FnOnce(&mut Model) -> T) -> T {
        let result = f(&mut self.model.lock().unwrap());
        self.dirty.notify_one();
        result
    }

    async fn publish(&self) {
        loop {
            self.dirty.notified().await;
            let snapshot = self.model.lock().unwrap().panel.clone();
            self.snapshots.send_replace(snapshot);
            sleep(PUBLISH_INTERVAL).await;
        }
    }
}

enum Command {
    Send(String, String, oneshot::Receiver<()>),
    Switch,
    Quit,
}

pub struct Handle<H: PanelHost> {
    shared: Arc<Shared<H>>,
    specs: Vec<AgentSpec>,
    worker: Mutex<Option<Worker>>,
}

struct Worker {
    tx: mpsc::UnboundedSender<Command>,
    quit: Arc<Notify>,
    thread: thread::JoinHandle<()>,
}

impl<H: PanelHost> Handle<H> {
    pub fn host(&self) -> &H {
        &self.shared.host
    }
    pub fn new(host: H, agents: impl Into<Vec<AgentSpec>>) -> Result<Self, String> {
        let specs = agents.into();
        let mut ids = std::collections::HashSet::new();
        if specs.is_empty()
            || specs
                .iter()
                .any(|s| s.info.id.trim().is_empty() || !ids.insert(&s.info.id))
        {
            return Err("Expected at least one agent with unique, non-empty IDs".into());
        }
        let model = Model::new(specs.iter().map(|s| s.info.clone()).collect());
        let shared = Arc::new(Shared {
            host,
            snapshots: watch::channel(model.panel.clone()).0,
            model: Mutex::new(model),
            dirty: Notify::new(),
        });
        Ok(Self {
            shared,
            specs,
            worker: Mutex::default(),
        })
    }

    fn spawn_worker(&self) -> Result<Worker, String> {
        let (tx, rx) = mpsc::unbounded_channel();
        let rt = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let state = self.shared.clone();
        let specs = self.specs.clone();
        let quit = Arc::new(Notify::new());
        let closing = quit.clone();
        let worker = thread::Builder::new()
            .name("acp-panel".into())
            .spawn(move || {
                rt.block_on(async {
                    tokio::select! {
                        _ = state.publish() => unreachable!(),
                        _ = run(&state, specs, rx) => {}
                        // Give pending Cancelled replies a chance to flush, even if the
                        // agent ignores session/cancel. Never wait ten seconds on quit.
                        _ = async {
                            closing.notified().await;
                            sleep(QUIT_GRACE).await;
                        } => {}
                    }
                });
            })
            .map_err(|e| e.to_string())?;
        Ok(Worker {
            tx,
            quit,
            thread: worker,
        })
    }

    /// nsh can mount a new engine after the previous engine quit in the same
    /// process. Keep its transcript, but never reuse a torn-down connection.
    pub fn remount(&self) {
        let mut m = self.shared.model.lock().unwrap();
        if m.closed {
            m.closed = false;
            if m.session.is_some() {
                m.disconnect();
                lost(&mut m);
            }
            m.panel.status = Status::Idle;
            m.panel.error = None;
            self.shared.snapshots.send_replace(m.panel.clone());
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<PanelState> {
        self.shared.snapshots.subscribe()
    }

    /// Reserve the turn before returning so even two Sends in the same UI frame cannot queue.
    pub fn send(&self, text: impl Into<String>) -> bool {
        let text = text.into();
        self.shared.edit(|m| {
            if text.trim().is_empty() || !m.ready() {
                return false;
            }
            let mut worker = self.worker.lock().unwrap();
            let worker = match worker.as_ref() {
                Some(w) => w,
                None => match self.spawn_worker() {
                    Ok(w) => worker.insert(w),
                    Err(error) => {
                        m.error(error);
                        self.shared.snapshots.send_replace(m.panel.clone());
                        return false;
                    }
                },
            };
            let (stop, rx) = oneshot::channel();
            if worker
                .tx
                .send(Command::Send(text.clone(), m.panel.agent.clone(), rx))
                .is_err()
            {
                return false;
            }
            m.stop = Some(stop);
            m.panel.status = Status::Starting;
            m.panel.error = None;
            m.panel.items.push(Item::User { text });
            true
        })
    }

    pub fn select(&self, agent: &str) -> bool {
        self.shared.edit(|m| {
            if !m.ready() || !self.specs.iter().any(|s| s.info.id == agent) {
                return false;
            }
            if agent != m.panel.agent {
                let worker = self.worker.lock().unwrap();
                if let Some(w) = worker.as_ref()
                    && w.tx.send(Command::Switch).is_err()
                {
                    return false;
                }
                m.panel = PanelState::fresh(agent.to_owned(), m.panel.agents.clone());
                m.disconnect();
                if worker.is_none() {
                    self.shared.snapshots.send_replace(m.panel.clone());
                }
            }
            true
        })
    }

    pub fn respond(&self, request_id: &str, option_id: &str) -> bool {
        self.shared.edit(|m| m.respond(request_id, option_id))
    }

    pub fn stop(&self) {
        // Serialized with acquire. Stop while starting must also prevent a later acquire.
        self.shared.edit(|m| {
            self.shared.host.on_stop();
            cancel(m);
        });
    }

    pub fn shutdown(&self) {
        self.shared.edit(|m| {
            if !m.closed {
                m.closed = true;
                if m.stop.is_some() {
                    self.shared.host.on_shutdown();
                    cancel(m);
                }
                if let Some(w) = self.worker.lock().unwrap().as_ref() {
                    let _ = w.tx.send(Command::Quit);
                    w.quit.notify_one();
                }
            }
        });
        let worker = self.worker.lock().unwrap().take();
        if let Some(worker) = worker {
            let _ = worker.thread.join();
        }
    }
}

impl<H: PanelHost> Drop for Handle<H> {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn cancel(m: &mut Model) {
    if let Some(stop) = m.stop.take() {
        m.panel.status = Status::Stopping;
        m.cancel_permissions();
        let _ = stop.send(());
    }
}

async fn run<H: PanelHost>(
    shared: &Arc<Shared<H>>,
    specs: Vec<AgentSpec>,
    mut rx: mpsc::UnboundedReceiver<Command>,
) {
    let mut live: Option<Connection<H>> = None;
    loop {
        let cmd = if let Some(conn) = &mut live {
            tokio::select! {
                biased;
                cmd = rx.recv() => cmd,
                error = &mut conn.driver => {
                    live = None;
                    shared.edit(|m| {
                        if m.session.is_some() {
                            m.disconnect();
                            if m.ready() { m.error(error); }
                            lost(m);
                        }
                    });
                    continue;
                }
            }
        } else {
            rx.recv().await
        };
        let (text, agent, mut stop) = match cmd {
            Some(Command::Send(text, agent, stop)) => (text, agent, stop),
            Some(Command::Switch) => {
                live = None;
                continue;
            }
            Some(Command::Quit) | None => break,
        };
        let spec = specs.iter().find(|s| s.info.id == agent).unwrap();
        let result = async {
            if live.is_none() {
                let setup = timeout(STARTUP_TIMEOUT, Connection::open(shared, spec));
                live = tokio::select! {
                    biased;
                    _ = &mut stop => return Ok(Turn::Finished),
                    result = setup => Some(result.map_err(|_| "Agent startup timed out")??),
                };
            }
            live.as_mut().unwrap().prompt(shared, text, stop).await
        }
        .await;
        let had_session = live.is_some();
        if result.is_err() {
            live = None;
        }
        shared.edit(|m| {
            m.stop = None;
            m.cancel_permissions();
            m.panel.status = Status::Idle;
            match result {
                Ok(Turn::Notice(text)) => m.panel.items.push(Item::Notice { text }),
                Ok(Turn::Busy(message)) => m.error(message),
                Ok(Turn::Finished) => {
                    if live.is_none() {
                        m.disconnect();
                    }
                }
                Err(error) => {
                    m.disconnect();
                    m.error(error);
                    if had_session {
                        lost(m);
                    }
                }
            }
        });
    }
}

fn lost(m: &mut Model) {
    m.panel.items.push(Item::Notice {
        text: "The previous conversation context was lost.".into(),
    });
}
