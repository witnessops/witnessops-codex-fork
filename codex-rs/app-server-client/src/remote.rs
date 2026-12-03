//! Attach the foreground callback owner to the shared wire client.
use crate::AppServerEvent;
use crate::AppServerRequestHandle;
use crate::SovereignCallbackSupervisor;
use crate::sovereign_supervisor;
use codex_app_server_protocol::JSONRPCRequest;
use codex_app_server_remote_client as wire;
use std::io::Error as IoError;
use std::io::Result as IoResult;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub use wire::RemoteAppServerConnectArgs;
pub use wire::RemoteAppServerEndpoint;
pub use wire::RemoteAppServerRequestHandle;
pub use wire::websocket_url_supports_auth_token;

struct Observer(sovereign_supervisor::WeakSovereignSlot);

impl wire::RemoteObserver for Observer {
    fn request(&self, request: &JSONRPCRequest) -> IoResult<Option<wire::ResponseObserver>> {
        let slot = self.0.clone();
        let owner = sovereign_supervisor::get(&slot);
        let execution = owner
            .as_ref()
            .and_then(|owner| owner.begin_execution(&request.method, request.params.as_ref()));
        if let Some(owner) = &owner {
            owner.check_method(&request.method, request.params.as_ref())?;
        }
        let method = request.method.clone();
        Ok(Some(Box::new(move |result| {
            Box::pin(async move {
                if let Some(owner) = owner.or_else(|| sovereign_supervisor::get(&slot)) {
                    owner.response(&method, &result, execution.as_ref()).await?;
                }
                result
            })
        })))
    }

    fn event(&self, event: &AppServerEvent) -> bool {
        sovereign_supervisor::get(&self.0).is_some_and(|owner| owner.feed_event(event))
    }

    fn disconnected(&self) {
        if let Some(owner) = sovereign_supervisor::get(&self.0) {
            owner.disconnected();
        }
    }
}

pub struct RemoteAppServerClient {
    inner: wire::RemoteAppServerClient,
    sovereign: sovereign_supervisor::SovereignSlot,
}

impl std::ops::Deref for RemoteAppServerClient {
    type Target = wire::RemoteAppServerClient;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl RemoteAppServerClient {
    pub async fn next_event(&mut self) -> Option<AppServerEvent> {
        self.inner.next_event().await
    }

    pub async fn connect(args: RemoteAppServerConnectArgs) -> IoResult<Self> {
        let sovereign = sovereign_supervisor::slot();
        let observer = Arc::new(Observer(Arc::downgrade(&sovereign)));
        let inner = wire::RemoteAppServerClient::connect_observed(args, Some(observer)).await?;
        Ok(Self { inner, sovereign })
    }

    #[cfg(windows)]
    pub async fn connect_local_daemon(args: RemoteAppServerConnectArgs) -> IoResult<Self> {
        let sovereign = sovereign_supervisor::slot();
        let observer = Arc::new(Observer(Arc::downgrade(&sovereign)));
        let inner =
            wire::RemoteAppServerClient::connect_local_daemon_observed(args, Some(observer))
                .await?;
        Ok(Self { inner, sovereign })
    }
    pub fn sovereign_callback_supervisor(&self) -> Option<SovereignCallbackSupervisor> {
        sovereign_supervisor::owner(&self.sovereign)
    }
    pub async fn enable_sovereign_read_head(&mut self, root: PathBuf) -> IoResult<()> {
        sovereign_supervisor::validate_native_root(&root)?;
        if !self.inner.server_supports_sovereign_read_head() {
            return Err(IoError::other(
                "remote server has not admitted Sovereign read_head mode",
            ));
        }
        let owner = SovereignCallbackSupervisor::start_durable(
            AppServerRequestHandle::Remote(self.request_handle()),
            root,
            self.inner.endpoint_identity().to_owned(),
            codex_core::config::find_codex_home()?.as_path(),
        )
        .await?;
        sovereign_supervisor::install(&self.sovereign, owner.clone())?;
        self.inner
            .retain_pending_events(|event| !owner.feed_event(event));
        Ok(())
    }
    pub async fn reattach_sovereign_read_head(
        &mut self,
        retained: SovereignCallbackSupervisor,
    ) -> IoResult<()> {
        retained.validate_native_binding()?;
        if !self.inner.server_supports_sovereign_read_head()
            || self.sovereign_callback_supervisor().is_some()
        {
            return Err(IoError::other(
                "remote Sovereign recovery admission refused",
            ));
        }
        retained
            .reconnect(
                self.inner.endpoint_identity(),
                AppServerRequestHandle::Remote(self.request_handle()),
            )
            .await?;
        sovereign_supervisor::install(&self.sovereign, retained.clone())?;
        self.inner
            .retain_pending_events(|event| !retained.feed_event(event));
        Ok(())
    }

    pub async fn shutdown(self) -> IoResult<()> {
        if let Some(owner) = self.sovereign_callback_supervisor()
            && let Err(error) = owner.drain().await
        {
            // HOLD must retain the live event route as well as the callback actor.
            // Keep this exact transport owned until cleanup-only recovery settles;
            // the caller receives a bounded error and may retain/reconnect the actor.
            tokio::spawn(async move {
                loop {
                    if owner.drain().await.is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                let _ = self.inner.shutdown().await;
                drop(self.sovereign);
            });
            return Err(error);
        }
        self.inner.shutdown().await
    }
}
