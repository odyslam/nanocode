pub(crate) mod storage;
mod wire;

use storage::ReplaceOutcome;
pub use storage::{SubscriptionStorage, SubscriptionStore};

use nanocode_digest::Sha256;
use nanocode_http::layer::Sender;
use nanocode_sync::{Atom, Signal, SingleFlight, SwapOption};
use nanocode_sys::base64::URL_SAFE_NO_PAD;
use nanocode_url::Url;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub const SUBSCRIPTION_REDIRECT_URI: &str = "https://antigravity.google/oauth-callback";
pub const SUBSCRIPTION_STATE_FILE: &str = "antigravity-subscription.json";
pub const SUBSCRIPTION_CLIENT_ID: &str =
    "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
const CLIENT_SECRET: &str = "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";
const AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/auth";
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const SCOPES: &str = "https://www.googleapis.com/auth/cloud-platform https://www.googleapis.com/auth/userinfo.email https://www.googleapis.com/auth/userinfo.profile https://www.googleapis.com/auth/cclog https://www.googleapis.com/auth/experimentsandconfigs https://www.googleapis.com/auth/aicode openid";
const REFRESH_MARGIN_SECONDS: u64 = 60;
const REFRESH_ATTEMPTS_MAX: u32 = 2;
const PERSIST_CAS_ATTEMPTS_MAX: u32 = 3;
const INVALID_GRANT_RECHECK_DELAYS_MS: [u64; 4] = [25, 75, 200, 500];
const STATE_RANDOM_BYTES: usize = 16;
const PKCE_RANDOM_BYTES: usize = 32;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionCredentials {
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at: u64,
    pub project: String,
}

impl fmt::Debug for SubscriptionCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionCredentials")
            .field("project", &self.project)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

impl SubscriptionCredentials {
    fn validate(&self) -> Result<(), String> {
        if self.access_token.trim().is_empty()
            || self.refresh_token.trim().is_empty()
            || self.expires_at == 0
        {
            return Err(
                "Antigravity subscription credentials are incomplete; sign in again".into(),
            );
        }
        Ok(())
    }

    fn fresh(&self) -> bool {
        self.expires_at.saturating_sub(now()) > REFRESH_MARGIN_SECONDS
    }
}

pub struct SubscriptionLogin {
    redirect_uri: String,
    state: String,
    verifier: String,
    exchanged: AtomicBool,
}

impl fmt::Debug for SubscriptionLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionLogin")
            .field("redirect_uri", &self.redirect_uri)
            .finish_non_exhaustive()
    }
}

impl SubscriptionLogin {
    pub fn new(redirect_uri: String) -> Result<Self, String> {
        if redirect_uri != SUBSCRIPTION_REDIRECT_URI {
            return Err(format!(
                "Antigravity OAuth requires redirect URI {SUBSCRIPTION_REDIRECT_URI}"
            ));
        }
        Ok(Self {
            redirect_uri,
            state: random_secret::<STATE_RANDOM_BYTES>()?,
            verifier: random_secret::<PKCE_RANDOM_BYTES>()?,
            exchanged: AtomicBool::new(false),
        })
    }

    pub fn authorization_url(&self) -> Result<String, String> {
        let mut url = Url::parse(AUTHORIZE_URL).map_err(|_| "invalid OAuth authorization URL")?;
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(self.verifier.as_bytes()));
        url.query_pairs_mut().extend_pairs([
            ("access_type", "offline"),
            ("client_id", SUBSCRIPTION_CLIENT_ID),
            ("code_challenge", challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("prompt", "consent"),
            ("redirect_uri", self.redirect_uri.as_str()),
            ("response_type", "code"),
            ("scope", SCOPES),
            ("state", self.state.as_str()),
        ]);
        Ok(url.into())
    }

    pub fn state(&self) -> &str {
        &self.state
    }

    pub fn redirect_uri(&self) -> &str {
        &self.redirect_uri
    }

    fn callback_code(&self, callback: &str) -> Result<String, String> {
        let callback = callback.trim();
        if callback.is_empty()
            || callback
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
        {
            return Err("paste the Antigravity authorization code or full callback URL".into());
        }
        if !callback.contains([':', '?', '#', '&', '=']) {
            return Ok(callback.to_owned());
        }
        let callback = Url::parse(callback)
            .map_err(|_| "paste the Antigravity authorization code or full callback URL")?;
        let redirect = Url::parse(&self.redirect_uri).map_err(|_| "invalid redirect URI")?;
        if callback.scheme() != redirect.scheme()
            || callback.host_str() != redirect.host_str()
            || callback.port_or_known_default() != redirect.port_or_known_default()
            || callback.path() != redirect.path()
            || !callback.username().is_empty()
            || callback.password().is_some()
            || callback.fragment().is_some()
        {
            return Err("the Antigravity callback URL does not match this login".into());
        }
        let mut state = None;
        let mut code = None;
        let mut error = None;
        for (key, value) in callback.query_pairs() {
            let field = match key.as_ref() {
                "state" => &mut state,
                "code" => &mut code,
                "error" => &mut error,
                _ => continue,
            };
            if field.replace(value.into_owned()).is_some() {
                return Err("the Antigravity callback contains duplicate OAuth parameters".into());
            }
        }
        if state.as_deref() != Some(self.state.as_str()) {
            return Err("Antigravity OAuth state mismatch; start a new login".into());
        }
        if error.is_some() {
            return Err("Google declined or cancelled the Antigravity OAuth login".into());
        }
        code.filter(|code| !code.trim().is_empty())
            .ok_or_else(|| "the Antigravity callback has no authorization code".into())
    }

    pub async fn exchange(
        &self,
        authorization_response: &str,
        sender: Arc<dyn Sender>,
    ) -> Result<SubscriptionCredentials, String> {
        let code = self.callback_code(authorization_response)?;
        if self.exchanged.swap(true, Ordering::AcqRel) {
            return Err("this Antigravity login was already exchanged or has an uncertain outcome; start a new login".into());
        }
        let started = now();
        let token = wire::token(
            sender.as_ref(),
            &[
                ("client_id", SUBSCRIPTION_CLIENT_ID),
                ("client_secret", CLIENT_SECRET),
                ("grant_type", "authorization_code"),
                ("code", &code),
                ("redirect_uri", &self.redirect_uri),
                ("code_verifier", &self.verifier),
            ],
        )
        .await
        .map_err(wire::WireError::into_message)?;
        let refresh_token = token
            .refresh_token
            .clone()
            .filter(|token| !token.trim().is_empty())
            .ok_or_else(|| {
                "Google returned no refresh token; start a new login with consent".to_owned()
            })?;
        let expires_at = token
            .expiry(started)
            .map_err(wire::WireError::into_message)?;
        let project = wire::discover_project(sender.as_ref(), &token.access_token).await?;
        let credentials = SubscriptionCredentials {
            access_token: token.access_token,
            refresh_token,
            expires_at,
            project,
        };
        credentials.validate()?;
        Ok(credentials)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ResolvedAuth {
    pub(crate) access_token: String,
    pub(crate) project: String,
}

impl ResolvedAuth {
    fn from_credentials(credentials: &SubscriptionCredentials) -> Self {
        Self {
            access_token: credentials.access_token.clone(),
            project: credentials.project.clone(),
        }
    }
}

#[derive(Clone)]
enum TokenState {
    Ready(SubscriptionCredentials),
    Rejected(SubscriptionCredentials),
    Refreshing(SubscriptionCredentials),
    Unsaved {
        previous: SubscriptionCredentials,
        credentials: SubscriptionCredentials,
    },
    Failed {
        credentials: SubscriptionCredentials,
        error: String,
    },
}

enum ResolveAction {
    Ready(ResolvedAuth),
    Refresh {
        credentials: SubscriptionCredentials,
        rejected_access_token: Option<String>,
    },
    Retry,
}

enum PersistOutcome {
    Token(ResolvedAuth),
    Retry,
}

struct RefreshFlight {
    done: Signal,
    outcome: Atom<Option<Result<ResolvedAuth, String>>>,
}

impl RefreshFlight {
    fn new() -> Self {
        Self {
            done: Signal::new(),
            outcome: Atom::new(None),
        }
    }
}

struct FlightGuard {
    auth: SubscriptionAuth,
    flight: Arc<RefreshFlight>,
    fallback: Option<SubscriptionCredentials>,
}

impl FlightGuard {
    const fn new(
        auth: SubscriptionAuth,
        flight: Arc<RefreshFlight>,
        fallback: SubscriptionCredentials,
    ) -> Self {
        Self {
            auth,
            flight,
            fallback: Some(fallback),
        }
    }

    fn finish(&mut self, outcome: Result<ResolvedAuth, String>) {
        self.fallback = None;
        self.flight.outcome.set(Some(outcome));
        clear_refresh_flight(&self.auth.inner.refresh_flight, &self.flight);
        self.flight.done.fire();
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(credentials) = self.fallback.take() {
            if !crate::sim::mutated(crate::sim::Mutation::SubscriptionCancelDeadlocks) {
                self.auth.inner.state.update(|state| {
                    if matches!(state, TokenState::Refreshing(_)) {
                        *state = TokenState::Rejected(credentials.clone());
                    }
                });
            }
            clear_refresh_flight(&self.auth.inner.refresh_flight, &self.flight);
            self.flight.done.fire();
        }
    }
}

struct InlineRefreshGuard<'a> {
    state: &'a Atom<TokenState>,
    fallback: Option<SubscriptionCredentials>,
}

impl<'a> InlineRefreshGuard<'a> {
    const fn new(state: &'a Atom<TokenState>, credentials: SubscriptionCredentials) -> Self {
        Self {
            state,
            fallback: Some(credentials),
        }
    }

    fn disarm(&mut self) {
        self.fallback = None;
    }
}

impl Drop for InlineRefreshGuard<'_> {
    fn drop(&mut self) {
        if crate::sim::mutated(crate::sim::Mutation::SubscriptionCancelDeadlocks) {
            return;
        }
        if let Some(credentials) = self.fallback.take() {
            self.state.update(|state| {
                if matches!(state, TokenState::Refreshing(_)) {
                    *state = TokenState::Rejected(credentials.clone());
                }
            });
        }
    }
}

pub(crate) enum SearchModelError {
    Fetch(String),
    Missing,
}

struct Inner {
    project: String,
    state: Atom<TokenState>,
    sender: Arc<dyn Sender>,
    flight: SingleFlight<Result<ResolvedAuth, String>>,
    refresh_flight: SwapOption<RefreshFlight>,
    search_model: Atom<Option<(String, String)>>,
    store: Atom<Option<SubscriptionStore>>,
}

#[derive(Clone)]
pub struct SubscriptionAuth {
    inner: Arc<Inner>,
}

impl PartialEq for SubscriptionAuth {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl Eq for SubscriptionAuth {}

impl fmt::Debug for SubscriptionAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionAuth")
            .field("project", &self.inner.project)
            .finish_non_exhaustive()
    }
}

impl SubscriptionAuth {
    pub fn new(credentials: SubscriptionCredentials, sender: Arc<dyn Sender>) -> Self {
        Self {
            inner: Arc::new(Inner {
                project: credentials.project.clone(),
                state: Atom::new(TokenState::Ready(credentials)),
                sender,
                flight: SingleFlight::default(),
                refresh_flight: SwapOption::empty(),
                search_model: Atom::new(None),
                store: Atom::new(None),
            }),
        }
    }

    #[must_use]
    pub fn with_store(self, store: SubscriptionStore) -> Self {
        self.inner.store.set(Some(store));
        self
    }

    pub async fn discover(
        lookup: &(dyn Fn(&str) -> Option<String> + Sync),
        sender: Arc<dyn Sender>,
    ) -> Result<Self, String> {
        SubscriptionStore::locate(None, lookup)?
            .load_auth(sender)
            .await
    }

    pub fn project(&self) -> &str {
        &self.inner.project
    }

    pub(crate) fn current_project(&self) -> String {
        self.inner.state.read(|state| match state {
            TokenState::Ready(credentials)
            | TokenState::Rejected(credentials)
            | TokenState::Unsaved { credentials, .. }
            | TokenState::Failed { credentials, .. } => credentials.project.clone(),
            TokenState::Refreshing(credentials) => {
                if crate::sim::mutated(crate::sim::Mutation::SubscriptionStaleProject) {
                    self.inner.project.clone()
                } else {
                    credentials.project.clone()
                }
            }
        })
    }

    pub async fn available_models(&self) -> Result<serde_json::Value, String> {
        let resolved = self.resolve_auth().await?;
        wire::available_models(
            self.inner.sender.as_ref(),
            &resolved.access_token,
            &resolved.project,
        )
        .await
    }

    pub(crate) async fn web_search_model(&self) -> Result<String, SearchModelError> {
        let resolved = self.resolve_auth().await.map_err(SearchModelError::Fetch)?;
        if let Some(model) = self.inner.search_model.read(|cached| {
            cached
                .as_ref()
                .filter(|(project, _)| *project == resolved.project)
                .map(|(_, model)| model.clone())
        }) {
            return Ok(model);
        }
        let catalog = wire::available_models(
            self.inner.sender.as_ref(),
            &resolved.access_token,
            &resolved.project,
        )
        .await
        .map_err(SearchModelError::Fetch)?;
        let model = catalog
            .get("webSearchModelIds")
            .and_then(|ids| ids.get(0))
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(str::to_owned)
            .ok_or(SearchModelError::Missing)?;
        self.inner
            .search_model
            .set(Some((resolved.project, model.clone())));
        Ok(model)
    }

    pub async fn token(&self) -> Result<String, String> {
        self.resolve_auth()
            .await
            .map(|resolved| resolved.access_token)
    }

    pub(crate) async fn resolve_auth(&self) -> Result<ResolvedAuth, String> {
        self.inner.flight.run(|| self.resolve()).await
    }

    fn store(&self) -> Option<SubscriptionStore> {
        self.inner.store.read(Clone::clone)
    }

    async fn resolve(&self) -> Result<ResolvedAuth, String> {
        for _ in 0..REFRESH_ATTEMPTS_MAX {
            if let Some(running) = self.inner.refresh_flight.load_full() {
                if let Some(outcome) = await_refresh_flight(&running).await {
                    return outcome;
                }
                continue;
            }
            match self.step().await? {
                ResolveAction::Ready(resolved) => {
                    assert!(!resolved.access_token.trim().is_empty());
                    return Ok(resolved);
                }
                ResolveAction::Refresh {
                    credentials,
                    rejected_access_token,
                } => return self.run_refresh(credentials, rejected_access_token).await,
                ResolveAction::Retry => {}
            }
        }
        Err("Antigravity credentials kept changing in another session; retry the request".into())
    }

    async fn step(&self) -> Result<ResolveAction, String> {
        match self.inner.state.read(Clone::clone) {
            TokenState::Ready(credentials) => {
                credentials.validate()?;
                if credentials.fresh() {
                    return self.check_ready_reload(credentials).await;
                }
                self.prepare_refresh(credentials, None).await
            }
            TokenState::Rejected(credentials) => {
                let rejected = credentials.access_token.clone();
                self.prepare_refresh(credentials, Some(rejected)).await
            }
            TokenState::Unsaved {
                previous,
                credentials,
            } => match self.persist(previous, credentials, None).await? {
                PersistOutcome::Token(resolved) => Ok(ResolveAction::Ready(resolved)),
                PersistOutcome::Retry => Ok(ResolveAction::Retry),
            },
            TokenState::Refreshing(_) => Err(
                "Antigravity token refresh was interrupted and its outcome is unknown; sign in again"
                    .into(),
            ),
            TokenState::Failed { credentials, error } => {
                self.recover_failed(credentials, error).await
            }
        }
    }

    async fn check_ready_reload(
        &self,
        credentials: SubscriptionCredentials,
    ) -> Result<ResolveAction, String> {
        if !crate::sim::mutated(crate::sim::Mutation::SubscriptionLoginReloadSkipped)
            && let Some(store) = self.store()
            && let Ok(disk) = store.load().await
        {
            if should_adopt_over_ready(&credentials, &disk) {
                if self.adopt_over_ready(&disk) {
                    return Ok(ResolveAction::Ready(ResolvedAuth::from_credentials(&disk)));
                }
                return Ok(ResolveAction::Retry);
            }
            if !disk.fresh() && disk.refresh_token != credentials.refresh_token {
                return Ok(ResolveAction::Refresh {
                    credentials: disk,
                    rejected_access_token: None,
                });
            }
        }
        if !crate::sim::mutated(crate::sim::Mutation::SubscriptionReadyInvalidateRace) {
            let still_ready = self.inner.state.read(|state| {
                matches!(
                    state,
                    TokenState::Ready(current) if current.access_token == credentials.access_token
                )
            });
            if !still_ready {
                return Ok(ResolveAction::Retry);
            }
        }
        Ok(ResolveAction::Ready(ResolvedAuth::from_credentials(
            &credentials,
        )))
    }

    fn adopt_over_ready(&self, disk: &SubscriptionCredentials) -> bool {
        self.inner.state.update(|state| match state {
            TokenState::Ready(_) => {
                *state = TokenState::Ready(disk.clone());
                true
            }
            TokenState::Rejected(rejected) if rejected.access_token != disk.access_token => {
                *state = TokenState::Ready(disk.clone());
                true
            }
            _ => false,
        })
    }

    async fn prepare_refresh(
        &self,
        credentials: SubscriptionCredentials,
        rejected_access_token: Option<String>,
    ) -> Result<ResolveAction, String> {
        if !crate::sim::mutated(crate::sim::Mutation::SubscriptionCasDeadlocks)
            && let Some(store) = self.store()
            && let Ok(disk) = store.load().await
        {
            if adoptable_fresh(&disk, rejected_access_token.as_deref()) {
                let resolved = ResolvedAuth::from_credentials(&disk);
                self.inner.state.set(TokenState::Ready(disk));
                return Ok(ResolveAction::Ready(resolved));
            }
            if disk != credentials {
                return Ok(ResolveAction::Refresh {
                    credentials: disk,
                    rejected_access_token,
                });
            }
        }
        Ok(ResolveAction::Refresh {
            credentials,
            rejected_access_token,
        })
    }

    async fn recover_failed(
        &self,
        credentials: SubscriptionCredentials,
        error: String,
    ) -> Result<ResolveAction, String> {
        if !crate::sim::mutated(crate::sim::Mutation::SubscriptionLoginReloadSkipped)
            && let Some(store) = self.store()
            && let Ok(disk) = store.load().await
            && disk != credentials
        {
            if disk.fresh() && disk.access_token != credentials.access_token {
                let resolved = ResolvedAuth::from_credentials(&disk);
                self.inner.state.set(TokenState::Ready(disk));
                return Ok(ResolveAction::Ready(resolved));
            }
            if disk.refresh_token != credentials.refresh_token {
                self.inner.state.set(TokenState::Rejected(disk.clone()));
                return Ok(ResolveAction::Refresh {
                    credentials: disk,
                    rejected_access_token: None,
                });
            }
        }
        Err(error)
    }

    async fn run_refresh(
        &self,
        credentials: SubscriptionCredentials,
        rejected_access_token: Option<String>,
    ) -> Result<ResolvedAuth, String> {
        if crate::sim::mutated(crate::sim::Mutation::SubscriptionCancelDeadlocks)
            || crate::sim::mutated(crate::sim::Mutation::SubscriptionCancelDropsRotation)
        {
            return self
                .run_inline_refresh(credentials, rejected_access_token)
                .await;
        }
        let flight = Arc::new(RefreshFlight::new());
        let existing = self
            .inner
            .refresh_flight
            .rcu(|current| current.clone().or_else(|| Some(Arc::clone(&flight))));
        if let Some(running) = existing {
            return await_refresh_flight(&running).await.unwrap_or_else(|| {
                Err("Antigravity token refresh stopped before returning a result".into())
            });
        }
        self.inner
            .state
            .set(TokenState::Refreshing(credentials.clone()));
        let auth = self.clone();
        let running = Arc::clone(&flight);
        nanocode_platform::spawn(async move {
            let mut guard =
                FlightGuard::new(auth.clone(), Arc::clone(&running), credentials.clone());
            let outcome = auth
                .execute_detached_refresh(credentials, rejected_access_token)
                .await;
            guard.finish(outcome);
        });
        await_refresh_flight(&flight).await.unwrap_or_else(|| {
            Err("Antigravity token refresh stopped before returning a result".into())
        })
    }

    async fn run_inline_refresh(
        &self,
        mut credentials: SubscriptionCredentials,
        rejected_access_token: Option<String>,
    ) -> Result<ResolvedAuth, String> {
        for _ in 0..REFRESH_ATTEMPTS_MAX {
            self.inner
                .state
                .set(TokenState::Refreshing(credentials.clone()));
            let mut guard = InlineRefreshGuard::new(&self.inner.state, credentials.clone());
            let outcome = self
                .refresh_once(credentials, rejected_access_token.as_deref())
                .await;
            guard.disarm();
            match outcome? {
                PersistOutcome::Token(resolved) => return Ok(resolved),
                PersistOutcome::Retry => {
                    credentials = self.state_credentials();
                }
            }
        }
        Err("Antigravity credentials kept changing in another session; retry the request".into())
    }

    async fn execute_detached_refresh(
        &self,
        mut credentials: SubscriptionCredentials,
        rejected_access_token: Option<String>,
    ) -> Result<ResolvedAuth, String> {
        let _lock = match self.store() {
            Some(store) => {
                let lock = store.lock_refresh().await;
                if lock.is_some()
                    && !crate::sim::mutated(crate::sim::Mutation::SubscriptionCasDeadlocks)
                    && let Ok(disk) = store.load().await
                {
                    if adoptable_fresh(&disk, rejected_access_token.as_deref()) {
                        let resolved = ResolvedAuth::from_credentials(&disk);
                        self.inner.state.set(TokenState::Ready(disk));
                        return Ok(resolved);
                    }
                    if disk != credentials {
                        credentials = disk;
                        self.inner
                            .state
                            .set(TokenState::Refreshing(credentials.clone()));
                    }
                }
                lock
            }
            None => None,
        };
        for _ in 0..REFRESH_ATTEMPTS_MAX {
            self.inner
                .state
                .set(TokenState::Refreshing(credentials.clone()));
            match self
                .refresh_once(credentials, rejected_access_token.as_deref())
                .await?
            {
                PersistOutcome::Token(resolved) => {
                    assert!(!resolved.access_token.trim().is_empty());
                    return Ok(resolved);
                }
                PersistOutcome::Retry => {
                    credentials = self.state_credentials();
                }
            }
        }
        Err("Antigravity credentials kept changing in another session; retry the request".into())
    }

    fn state_credentials(&self) -> SubscriptionCredentials {
        self.inner.state.read(|state| match state {
            TokenState::Ready(credentials)
            | TokenState::Rejected(credentials)
            | TokenState::Refreshing(credentials)
            | TokenState::Unsaved { credentials, .. }
            | TokenState::Failed { credentials, .. } => credentials.clone(),
        })
    }

    async fn refresh_once(
        &self,
        credentials: SubscriptionCredentials,
        rejected_access_token: Option<&str>,
    ) -> Result<PersistOutcome, String> {
        assert!(!credentials.refresh_token.trim().is_empty());
        let started = now();
        let result = wire::token(
            self.inner.sender.as_ref(),
            &[
                ("client_id", SUBSCRIPTION_CLIENT_ID),
                ("client_secret", CLIENT_SECRET),
                ("grant_type", "refresh_token"),
                ("refresh_token", &credentials.refresh_token),
            ],
        )
        .await;
        let refreshed = result.and_then(|token| {
            let expires_at = token.expiry(started)?;
            let refreshed = SubscriptionCredentials {
                access_token: token.access_token,
                refresh_token: token
                    .refresh_token
                    .filter(|refresh_token| !refresh_token.trim().is_empty())
                    .unwrap_or_else(|| credentials.refresh_token.clone()),
                expires_at,
                project: credentials.project.clone(),
            };
            refreshed
                .validate()
                .map_err(wire::WireError::InvalidResponse)?;
            Ok(refreshed)
        });
        match refreshed {
            Ok(refreshed) => {
                self.inner.state.set(TokenState::Unsaved {
                    previous: credentials.clone(),
                    credentials: refreshed.clone(),
                });
                self.persist(credentials, refreshed, rejected_access_token)
                    .await
            }
            Err(wire::WireError::InvalidGrant(error)) => {
                self.handle_invalid_grant(credentials, error, rejected_access_token)
                    .await
            }
            Err(wire::WireError::Transient(error) | wire::WireError::InvalidResponse(error)) => {
                if crate::sim::mutated(crate::sim::Mutation::SubscriptionTransientLatched) {
                    self.inner.state.set(TokenState::Failed {
                        credentials,
                        error: error.clone(),
                    });
                } else {
                    self.inner.state.set(TokenState::Rejected(credentials));
                }
                Err(error)
            }
        }
    }

    async fn check_store_after_invalid_grant(
        &self,
        store: &SubscriptionStore,
        credentials: &SubscriptionCredentials,
        rejected_access_token: Option<&str>,
    ) -> Option<PersistOutcome> {
        let disk = store.load().await.ok()?;
        if disk == *credentials {
            return None;
        }
        if adoptable_fresh(&disk, rejected_access_token) {
            let resolved = ResolvedAuth::from_credentials(&disk);
            self.inner.state.set(TokenState::Ready(disk));
            return Some(PersistOutcome::Token(resolved));
        }
        if disk.refresh_token != credentials.refresh_token {
            self.inner.state.set(TokenState::Rejected(disk));
            return Some(PersistOutcome::Retry);
        }
        None
    }

    async fn handle_invalid_grant(
        &self,
        credentials: SubscriptionCredentials,
        error: String,
        rejected_access_token: Option<&str>,
    ) -> Result<PersistOutcome, String> {
        if !crate::sim::mutated(crate::sim::Mutation::SubscriptionCasDeadlocks)
            && let Some(store) = self.store()
        {
            if let Some(outcome) = self
                .check_store_after_invalid_grant(&store, &credentials, rejected_access_token)
                .await
            {
                return Ok(outcome);
            }
            if !crate::sim::mutated(crate::sim::Mutation::SubscriptionInvalidGrantPremature) {
                for delay_ms in INVALID_GRANT_RECHECK_DELAYS_MS {
                    nanocode_platform::sleep(Duration::from_millis(delay_ms)).await;
                    if let Some(outcome) = self
                        .check_store_after_invalid_grant(
                            &store,
                            &credentials,
                            rejected_access_token,
                        )
                        .await
                    {
                        return Ok(outcome);
                    }
                }
            }
        }
        self.inner.state.set(TokenState::Failed {
            credentials,
            error: error.clone(),
        });
        Err(error)
    }

    async fn persist(
        &self,
        previous: SubscriptionCredentials,
        credentials: SubscriptionCredentials,
        rejected_access_token: Option<&str>,
    ) -> Result<PersistOutcome, String> {
        let Some(store) = self.store() else {
            let resolved = ResolvedAuth::from_credentials(&credentials);
            self.inner.state.set(TokenState::Ready(credentials));
            return Ok(PersistOutcome::Token(resolved));
        };
        let mut expected = previous.clone();
        for _ in 0..PERSIST_CAS_ATTEMPTS_MAX {
            match store.replace(&expected, &credentials).await? {
                ReplaceOutcome::Saved => {
                    let usable = credentials.expires_at > now();
                    let resolved = ResolvedAuth::from_credentials(&credentials);
                    self.inner.state.set(TokenState::Ready(credentials));
                    return if usable {
                        Ok(PersistOutcome::Token(resolved))
                    } else {
                        Ok(PersistOutcome::Retry)
                    };
                }
                ReplaceOutcome::Conflict => {
                    if crate::sim::mutated(crate::sim::Mutation::SubscriptionCasDeadlocks) {
                        return Err(
                            "Antigravity credentials changed in another session; reload them or sign in again"
                                .into(),
                        );
                    }
                    let disk = store.load().await?;
                    if !crate::sim::mutated(crate::sim::Mutation::SubscriptionCasDropsRotation)
                        && should_overwrite_conflict(&previous, &credentials, &disk)
                    {
                        self.inner.state.set(TokenState::Unsaved {
                            previous: disk.clone(),
                            credentials: credentials.clone(),
                        });
                        expected = disk;
                        continue;
                    }
                    let rejected = rejected_access_token.or(Some(previous.access_token.as_str()));
                    if adoptable_fresh(&disk, rejected) {
                        let resolved = ResolvedAuth::from_credentials(&disk);
                        self.inner.state.set(TokenState::Ready(disk));
                        return Ok(PersistOutcome::Token(resolved));
                    }
                    self.inner.state.set(TokenState::Rejected(disk));
                    return Ok(PersistOutcome::Retry);
                }
            }
        }
        Err("Antigravity credentials kept changing in another session; retry the request".into())
    }

    pub fn invalidate(&self, rejected: &str) {
        self.inner.state.update(|state| {
            if let TokenState::Ready(credentials) = state
                && credentials.access_token == rejected
            {
                *state = TokenState::Rejected(credentials.clone());
            }
        });
    }
}

fn random_secret<const N: usize>() -> Result<String, String> {
    let mut bytes = [0; N];
    nanocode_platform::fill_random(&mut bytes)
        .map_err(|_| "could not generate secure Antigravity OAuth randomness".to_owned())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn adoptable_fresh(disk: &SubscriptionCredentials, rejected_access_token: Option<&str>) -> bool {
    disk.fresh() && rejected_access_token != Some(disk.access_token.as_str())
}

fn should_adopt_over_ready(
    current: &SubscriptionCredentials,
    disk: &SubscriptionCredentials,
) -> bool {
    disk.fresh()
        && disk != current
        && (disk.refresh_token != current.refresh_token
            || disk.project != current.project
            || disk.expires_at >= current.expires_at)
}

fn should_overwrite_conflict(
    previous: &SubscriptionCredentials,
    proposed: &SubscriptionCredentials,
    disk: &SubscriptionCredentials,
) -> bool {
    if proposed.refresh_token == previous.refresh_token {
        return false;
    }
    if disk.project != previous.project {
        return false;
    }
    if disk.refresh_token == previous.refresh_token {
        return true;
    }
    proposed.expires_at > disk.expires_at
}

fn clear_refresh_flight(slot: &SwapOption<RefreshFlight>, flight: &Arc<RefreshFlight>) {
    slot.rcu(|running| match running {
        Some(current) if Arc::ptr_eq(current, flight) => None,
        other => other.clone(),
    });
}

async fn await_refresh_flight(flight: &RefreshFlight) -> Option<Result<ResolvedAuth, String>> {
    flight.done.wait().await;
    flight.outcome.read(Clone::clone)
}

fn now() -> u64 {
    nanocode_platform::unix_millis() / 1000
}
