use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;

use crate::handler::HandlerRegistry;
use crate::query::PendingQuery;
use crate::types::{ClientId, ComponentName, ErrorDetail, Metadata, Payload};

/// A subscription query — initial query + ongoing updates.
#[derive(Debug, Clone)]
pub struct SubscriptionQuery {
    /// Unique subscription identifier.
    pub subscription_id: String,
    /// The query name, used for routing.
    pub query_name: String,
    /// Timestamp of query creation.
    pub timestamp: i64,
    /// The query payload.
    pub payload: Payload,
    /// Metadata.
    pub metadata: Metadata,
    /// The client that opened this subscription.
    pub client_id: ClientId,
    /// The component name of the subscriber.
    pub component_name: ComponentName,
    /// Number of update permits (how many updates the server may send before
    /// needing more permits).
    pub initial_permits: i64,
}

/// An update pushed by a handler for a subscription query.
#[derive(Debug, Clone)]
pub struct SubscriptionUpdate {
    /// The subscription this update is for.
    pub subscription_id: String,
    /// Update payload.
    pub payload: Option<Payload>,
    /// Update metadata.
    pub metadata: Metadata,
    /// Error code, if the update represents an error.
    pub error_code: Option<String>,
    /// Full error detail preserving the complete error context.
    pub error: Option<ErrorDetail>,
    /// Terminal marker: the handler completed this subscription and no
    /// further updates will follow. With `error_code` set it maps to
    /// CompleteExceptionally on the wire; without, to Complete.
    pub complete: bool,
}

/// Error related to subscription queries.
#[derive(Debug)]
pub enum SubscriptionError {
    /// No handler for this query type.
    NoHandlerAvailable { query_name: String },
    /// All handlers at capacity.
    NoPermitsAvailable { query_name: String },
    /// Subscription not found.
    SubscriptionNotFound { subscription_id: String },
    /// A subscription with this id is already active.
    DuplicateSubscription { subscription_id: String },
}

impl std::fmt::Display for SubscriptionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoHandlerAvailable { query_name } => {
                write!(
                    f,
                    "no handler available for subscription query '{query_name}'"
                )
            }
            Self::NoPermitsAvailable { query_name } => {
                write!(
                    f,
                    "all handlers at capacity for subscription query '{query_name}'"
                )
            }
            Self::SubscriptionNotFound { subscription_id } => {
                write!(f, "subscription not found: '{subscription_id}'")
            }
            Self::DuplicateSubscription { subscription_id } => {
                write!(f, "subscription '{subscription_id}' is already active")
            }
        }
    }
}

/// Summary of an active subscription query, for admin display.
#[derive(Debug, Clone)]
pub struct SubscriptionInfo {
    pub subscription_id: String,
    pub query_name: String,
    pub subscriber_client_id: ClientId,
    pub subscriber_component: ComponentName,
    /// The handler asked for the initial result; empty when a handler
    /// connected to another node was.
    pub handler_client_id: ClientId,
    /// Every handler on this node that holds the subscription and may send
    /// it updates, the one above included.
    pub handler_client_ids: Vec<ClientId>,
    pub since_opened: Duration,
    /// Bus this subscription belongs to. Empty at the engine level; stamped
    /// by `MessagingManager` when aggregating across buses.
    pub bus: String,
}

/// Updates a subscription keeps for a subscriber that has no permits left,
/// before it gives the subscription up.
pub const MAX_WAITING_UPDATES: usize = 1024;

/// Who answers a subscription's initial result.
#[derive(Debug, Clone, Copy)]
pub enum Answer<'a> {
    /// The first handler of the query with a permit to spare.
    Any,
    /// This handler: the node the subscriber is connected to chose it.
    By(&'a ClientId),
    /// A handler connected to another node. `awaited` on the subscriber's
    /// node, which ends the subscription if that answer can no longer come;
    /// not on a node that only holds a share of the subscription.
    Elsewhere { awaited: bool },
}

/// What becomes of a subscription that no handler holds any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenUnheld {
    /// It ends with the handler-lost error. For the subscriber's node, and
    /// for a subscription relayed to a single handler.
    Fail,
    /// Its update channel closes without a terminal update. For a node's
    /// share of a subscription that handlers elsewhere may still hold.
    Close,
}

/// A subscription that is over, and the handlers that still held it. They
/// are told to stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub subscription_id: String,
    pub holders: Vec<ClientId>,
}

/// What granting update permits did.
#[derive(Debug, Default)]
pub struct Granted {
    /// The handlers that hold the subscription, which are told of the grant.
    pub holders: Vec<ClientId>,
    /// Set when the grant let a waiting terminal update through.
    pub ended: Option<Ended>,
}

/// What a handler leaving took with it.
#[derive(Debug, Default)]
pub struct Left {
    /// Subscriptions that ended because it left.
    pub ended: Vec<Ended>,
    /// Subscriptions it held that other handlers still hold.
    pub continuing: Vec<String>,
}

/// What changes while a subscription is open.
struct Holding {
    /// The handlers on this node that hold the subscription: each was sent
    /// it, may send it updates and end it, and is told of its permits and
    /// its cancel.
    holders: Vec<ClientId>,
    /// Other nodes whose handlers hold it.
    remote: usize,
    /// Whether the initial result is still to come and its loss ends the
    /// subscription.
    awaiting_initial: bool,
    /// How many more updates the subscriber has asked for. Seeded from
    /// `initial_permits`, replenished by FlowControl.
    permits: i64,
    /// Updates that arrived when the permits were spent, oldest first.
    /// Several handlers send to one subscription and each knows only what it
    /// sent itself, so this is the one place that can hold them back.
    waiting: VecDeque<SubscriptionUpdate>,
    /// A terminal update waiting behind `waiting`.
    ending: Option<SubscriptionUpdate>,
}

/// An active subscription — tracks the channel for sending updates to the subscriber.
struct ActiveSubscription {
    /// The query as the subscriber sent it, for handlers that join later.
    query: Arc<SubscriptionQuery>,
    /// The handler on this node asked for the initial result, if one was.
    answerer: Option<ClientId>,
    when_unheld: WhenUnheld,
    /// When this subscription was opened.
    opened_at: Instant,
    /// Channel to send updates to the subscriber.
    update_tx: mpsc::Sender<SubscriptionUpdate>,
    holding: Mutex<Holding>,
}

impl ActiveSubscription {
    fn deliver(&self, update: SubscriptionUpdate) {
        if let Err(e) = self.update_tx.try_send(update) {
            tracing::warn!(
                subscription_id = %self.query.subscription_id,
                query = %self.query.query_name,
                reason = %e,
                "subscription update dropped: subscriber buffer full or closed"
            );
        }
    }

    fn failure(&self, message: &str) -> SubscriptionUpdate {
        let code = crate::error_codes::CONNECTION_TO_HANDLER_LOST;
        SubscriptionUpdate {
            subscription_id: self.query.subscription_id.clone(),
            payload: None,
            metadata: HashMap::new(),
            error_code: Some(code.to_string()),
            error: Some(crate::types::ErrorDetail {
                message: message.to_string(),
                location: "kronosdb".to_string(),
                details: vec![],
                error_code: code.to_string(),
            }),
            complete: true,
        }
    }
}

const HANDLER_LOST: &str = "the handler serving this subscription disconnected";

/// Registry of active subscription queries.
///
/// Manages the lifecycle of subscription queries: opening, updating,
/// completing, and cancelling.
///
/// A subscription is held by every handler of its query, not only by the one
/// that answers its initial result: an application runs as several
/// instances, and the one that learns of a change is whichever happens to
/// process the event, so any of them must be able to send the update.
pub struct SubscriptionRegistry {
    /// Query handler registry — shared with QueryBus so subscription queries
    /// can find handlers registered via the regular query bus.
    handlers: Arc<RwLock<HandlerRegistry>>,
    /// Active subscriptions, keyed by subscription_id.
    active: RwLock<HashMap<String, ActiveSubscription>>,
}

impl Default for SubscriptionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionRegistry {
    /// Creates a registry with its own handler registry (for testing).
    pub fn new() -> Self {
        Self {
            handlers: Arc::new(RwLock::new(HandlerRegistry::new())),
            active: RwLock::new(HashMap::new()),
        }
    }

    /// Creates the registry sharing the QueryBus's handler registry.
    /// This is the correct constructor for production use — subscription queries
    /// need to find the same handlers that serve regular queries.
    pub fn with_shared_handlers(handlers: Arc<RwLock<HandlerRegistry>>) -> Self {
        Self {
            handlers,
            active: RwLock::new(HashMap::new()),
        }
    }

    /// Registers a query handler (delegates to inner registry).
    pub fn subscribe_handler(
        &self,
        query_name: String,
        client_id: ClientId,
        component_name: ComponentName,
    ) {
        let mut handlers = self.handlers.write();
        handlers.subscribe(query_name, client_id, component_name, 100);
    }

    /// Opens a subscription query.
    ///
    /// Routes to a handler and creates an update channel.
    /// Returns the pending query (to deliver to the handler) and a receiver
    /// for the subscriber to receive updates on.
    pub fn open(
        &self,
        query: SubscriptionQuery,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        self.open_with(query, Answer::Any, WhenUnheld::Fail)
    }

    /// Opens a subscription against a specific handler instance — the
    /// fabric path (ADR-0007): the subscriber's node already selected the
    /// handler against the replicated routing table; this node just
    /// registers and delivers.
    pub fn open_to(
        &self,
        query: SubscriptionQuery,
        target: &ClientId,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        self.open_with(query, Answer::By(target), WhenUnheld::Fail)
    }

    /// Opens a subscription whose initial result `answer` gives. The pending
    /// query names the handler to ask, or none when the answer comes from
    /// another node. Only that handler holds the subscription at first; the
    /// others are added with [`join`](Self::join).
    pub fn open_with(
        &self,
        query: SubscriptionQuery,
        answer: Answer<'_>,
        when_unheld: WhenUnheld,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        // Reject duplicates before consuming a handler permit. Holding the
        // write lock across handler selection also closes the check-then-act
        // race between two opens with the same id.
        let mut active = self.active.write();
        if active.contains_key(&query.subscription_id) {
            return Err(SubscriptionError::DuplicateSubscription {
                subscription_id: query.subscription_id.clone(),
            });
        }

        let (answerer, awaiting_initial) = match answer {
            Answer::Elsewhere { awaited } => (None, awaited),
            Answer::Any | Answer::By(_) => {
                let no_handler = || SubscriptionError::NoHandlerAvailable {
                    query_name: query.query_name.clone(),
                };
                let no_permits = || SubscriptionError::NoPermitsAvailable {
                    query_name: query.query_name.clone(),
                };
                let handlers = self.handlers.read();
                let handler_list = handlers
                    .get_handlers(&query.query_name)
                    .ok_or_else(no_handler)?;
                let handler = match answer {
                    Answer::By(target) => {
                        let handler = handler_list
                            .iter()
                            .find(|h| &h.handler.client_id == target)
                            .ok_or_else(no_handler)?;
                        if !handler.handler.try_acquire_permit() {
                            return Err(no_permits());
                        }
                        handler
                    }
                    _ => {
                        if handler_list.is_empty() {
                            return Err(no_handler());
                        }
                        // Pick the first handler with available permits.
                        handler_list
                            .iter()
                            .find(|h| h.handler.try_acquire_permit())
                            .ok_or_else(no_permits)?
                    }
                };
                (Some(handler.handler.client_id.clone()), true)
            }
        };

        // Create the update channel. The subscriber's requested permit count
        // sizes the buffer (bounded to keep a hostile value from pinning
        // memory) and seeds the update permits. One extra slot is reserved so
        // a terminal message still fits when the permits' worth of
        // updates is sitting unconsumed in the buffer.
        let initial_permits = query.initial_permits.clamp(1, 1024);
        let (update_tx, update_rx) = mpsc::channel(initial_permits as usize + 1);

        let pending = PendingQuery {
            query: crate::query::Query {
                message_id: query.subscription_id.clone(),
                name: query.query_name.clone(),
                timestamp: query.timestamp,
                payload: query.payload.clone(),
                metadata: query.metadata.clone(),
                processing_instructions: vec![],
                client_id: query.client_id.clone(),
                component_name: query.component_name.clone(),
                expected_results: 1,
            },
            target_handlers: answerer.iter().cloned().collect(),
        };

        // Register the active subscription (write lock held since the
        // duplicate check above).
        active.insert(
            query.subscription_id.clone(),
            ActiveSubscription {
                answerer: answerer.clone(),
                when_unheld,
                opened_at: Instant::now(),
                update_tx,
                holding: Mutex::new(Holding {
                    holders: answerer.into_iter().collect(),
                    remote: 0,
                    awaiting_initial,
                    permits: initial_permits,
                    waiting: VecDeque::new(),
                    ending: None,
                }),
                query: Arc::new(query),
            },
        );

        Ok((pending, update_rx))
    }

    /// `handler` holds the subscription too. False when it already does, or
    /// the subscription is over: there is then nothing to send it.
    pub fn join(&self, subscription_id: &str, handler: &ClientId) -> bool {
        let active = self.active.read();
        let Some(sub) = active.get(subscription_id) else {
            return false;
        };
        let mut holding = sub.holding.lock();
        if holding.holders.contains(handler) {
            return false;
        }
        holding.holders.push(handler.clone());
        true
    }

    /// `handler` now handles `query_name`, so it holds every open
    /// subscription of that query. Returns the ones it did not hold yet, to
    /// send it.
    pub fn join_all(&self, query_name: &str, handler: &ClientId) -> Vec<Arc<SubscriptionQuery>> {
        let active = self.active.read();
        active
            .values()
            .filter(|sub| sub.query.query_name == query_name)
            .filter(|sub| {
                let mut holding = sub.holding.lock();
                let joins = !holding.holders.contains(handler);
                if joins {
                    holding.holders.push(handler.clone());
                }
                joins
            })
            .map(|sub| Arc::clone(&sub.query))
            .collect()
    }

    /// The initial result has come: losing the handler that gave it no
    /// longer ends the subscription.
    pub fn initial_answered(&self, subscription_id: &str) {
        if let Some(sub) = self.active.read().get(subscription_id) {
            sub.holding.lock().awaiting_initial = false;
        }
    }

    /// Handlers on another node hold the subscription too. False when the
    /// subscription is over.
    pub fn remote_joined(&self, subscription_id: &str) -> bool {
        let active = self.active.read();
        let Some(sub) = active.get(subscription_id) else {
            return false;
        };
        sub.holding.lock().remote += 1;
        true
    }

    /// The handlers on another node no longer hold the subscription.
    /// `answering` when one of them was asked for the initial result. Returns
    /// the subscription if that ended it.
    pub fn remote_left(&self, subscription_id: &str, answering: bool) -> Option<Ended> {
        {
            let active = self.active.read();
            let sub = active.get(subscription_id)?;
            let mut holding = sub.holding.lock();
            holding.remote = holding.remote.saturating_sub(1);
            let lost_answer = answering && holding.awaiting_initial;
            let unheld = holding.holders.is_empty() && holding.remote == 0;
            if !lost_answer && !unheld {
                return None;
            }
            if lost_answer || sub.when_unheld == WhenUnheld::Fail {
                sub.deliver(sub.failure(HANDLER_LOST));
            }
        }
        self.retire(subscription_id)
    }

    /// Whether no handler, here or elsewhere, holds the subscription. True
    /// for one that is over.
    pub fn is_unheld(&self, subscription_id: &str) -> bool {
        self.active.read().get(subscription_id).is_none_or(|sub| {
            let holding = sub.holding.lock();
            holding.holders.is_empty() && holding.remote == 0
        })
    }

    /// Sends an update from a handler to a subscription query subscriber.
    ///
    /// Permit-based flow control: each non-terminal update consumes one permit
    /// (seeded from `initial_permits`, replenished via [`grant_permits`]).
    /// An update past the permits waits here for the subscriber to grant
    /// more; a subscriber that lets [`MAX_WAITING_UPDATES`] pile up is not
    /// taking them, and the subscription ends with an error that says so. A
    /// terminal update (complete / error) needs no permit, and goes after
    /// the updates that wait.
    ///
    /// Returns the subscription when this update ended it.
    ///
    /// [`grant_permits`]: Self::grant_permits
    pub fn send_update(&self, subscription_id: &str, update: SubscriptionUpdate) -> Option<Ended> {
        {
            let active = self.active.read();
            let sub = active.get(subscription_id)?;
            let mut holding = sub.holding.lock();
            // Nothing follows a terminal update.
            if holding.ending.is_some() {
                return None;
            }
            let terminal = update.complete || update.error_code.is_some();
            if terminal {
                if !holding.waiting.is_empty() {
                    holding.ending = Some(update);
                    return None;
                }
                sub.deliver(update);
            } else if holding.permits > 0 && holding.waiting.is_empty() {
                holding.permits -= 1;
                sub.deliver(update);
                return None;
            } else if holding.waiting.len() < MAX_WAITING_UPDATES {
                holding.waiting.push_back(update);
                return None;
            } else {
                tracing::warn!(
                    subscription_id = %subscription_id,
                    query = %sub.query.query_name,
                    waiting = holding.waiting.len(),
                    "subscription ended: its subscriber is not granting update permits"
                );
                holding.waiting.clear();
                let code = crate::error_codes::SUBSCRIPTION_UPDATES_NOT_TAKEN;
                sub.deliver(SubscriptionUpdate {
                    subscription_id: subscription_id.to_string(),
                    payload: None,
                    metadata: HashMap::new(),
                    error_code: Some(code.to_string()),
                    error: Some(crate::types::ErrorDetail {
                        message: format!(
                            "{MAX_WAITING_UPDATES} updates are waiting: the subscriber is not granting permits"
                        ),
                        location: "kronosdb".to_string(),
                        details: vec![],
                        error_code: code.to_string(),
                    }),
                    complete: true,
                });
            }
        }
        self.retire(subscription_id)
    }

    /// Grants additional update permits to a subscription (FlowControl
    /// refill), and sends what was waiting for them.
    pub fn grant_permits(&self, subscription_id: &str, permits: i64) -> Granted {
        let holders = {
            let active = self.active.read();
            let Some(sub) = active.get(subscription_id) else {
                return Granted::default();
            };
            let mut holding = sub.holding.lock();
            holding.permits = holding.permits.saturating_add(permits.max(0));
            while holding.permits > 0 {
                let Some(update) = holding.waiting.pop_front() else {
                    break;
                };
                holding.permits -= 1;
                sub.deliver(update);
            }
            let ending = if holding.waiting.is_empty() {
                holding.ending.take()
            } else {
                None
            };
            match ending {
                Some(ending) => sub.deliver(ending),
                None => {
                    return Granted {
                        holders: holding.holders.clone(),
                        ended: None,
                    };
                }
            }
            holding.holders.clone()
        };
        Granted {
            holders,
            ended: self.retire(subscription_id),
        }
    }

    /// Takes the subscription out. Dropping it closes the update channel,
    /// which tells the subscriber the stream is done.
    fn retire(&self, subscription_id: &str) -> Option<Ended> {
        let sub = self.active.write().remove(subscription_id)?;
        Some(Ended {
            subscription_id: subscription_id.to_string(),
            holders: sub.holding.into_inner().holders,
        })
    }

    /// Completes a subscription query — handler signals no more updates.
    pub fn complete(&self, subscription_id: &str) {
        self.retire(subscription_id);
    }

    /// Cancels a subscription query — subscriber is no longer interested.
    /// Returns the handlers that held it, so the caller can tell them to
    /// stop emitting updates.
    pub fn cancel(&self, subscription_id: &str) -> Vec<ClientId> {
        self.retire(subscription_id)
            .map(|ended| ended.holders)
            .unwrap_or_default()
    }

    /// Removes all subscriptions for a disconnected client
    /// (both as subscriber and as handler).
    pub fn remove_client(&self, client_id: &ClientId) -> Vec<Ended> {
        let mut ended = self.remove_subscriber(client_id);
        ended.extend(self.fail_handler_subscriptions(client_id));
        let mut handlers = self.handlers.write();
        handlers.remove_client(client_id);
        ended
    }

    /// Removes the subscriptions `client_id` opened as a subscriber. The
    /// subscriber is gone, so it is told nothing; the handlers that held
    /// them are returned. Subscriptions it holds as a handler are left
    /// alone.
    pub fn remove_subscriber(&self, client_id: &ClientId) -> Vec<Ended> {
        let mut ended = Vec::new();
        self.active.write().retain(|id, sub| {
            if &sub.query.client_id != client_id {
                return true;
            }
            ended.push(Ended {
                subscription_id: id.clone(),
                holders: std::mem::take(&mut sub.holding.get_mut().holders),
            });
            false
        });
        ended
    }

    /// `handler` no longer holds subscriptions: all of them when its stream
    /// is gone, those of `query_name` when it stopped handling that query.
    ///
    /// A subscription other handlers still hold goes on. One that nobody
    /// holds any more, or whose initial result this handler still owed,
    /// ends, and its subscriber is told the stream ended abnormally (a bare
    /// channel close would look like normal completion), except where the
    /// subscription is only this node's share of it ([`WhenUnheld::Close`]).
    pub fn handler_left(&self, handler: &ClientId, query_name: Option<&str>) -> Left {
        let mut left = Left::default();
        self.active.write().retain(|id, sub| {
            if query_name.is_some_and(|name| name != sub.query.query_name) {
                return true;
            }
            let holding = sub.holding.get_mut();
            let Some(at) = holding.holders.iter().position(|h| h == handler) else {
                return true;
            };
            holding.holders.swap_remove(at);
            let lost_answer = holding.awaiting_initial && sub.answerer.as_ref() == Some(handler);
            let unheld = holding.holders.is_empty() && holding.remote == 0;
            if !lost_answer && !unheld {
                left.continuing.push(id.clone());
                return true;
            }
            let holders = std::mem::take(&mut holding.holders);
            if lost_answer || sub.when_unheld == WhenUnheld::Fail {
                sub.deliver(sub.failure(HANDLER_LOST));
            }
            left.ended.push(Ended {
                subscription_id: id.clone(),
                holders,
            });
            false
        });
        left
    }

    /// [`handler_left`](Self::handler_left) for a handler whose stream is
    /// gone while its client may still be a subscriber itself. Returns the
    /// subscriptions that ended.
    pub fn fail_handler_subscriptions(&self, handler: &ClientId) -> Vec<Ended> {
        self.handler_left(handler, None).ended
    }

    /// Returns the number of active subscriptions.
    pub fn active_count(&self) -> usize {
        let active = self.active.read();
        active.len()
    }

    /// Returns details of all active subscriptions, for admin display.
    pub fn list_active(&self) -> Vec<SubscriptionInfo> {
        let now = Instant::now();
        let active = self.active.read();
        active
            .iter()
            .map(|(id, sub)| SubscriptionInfo {
                subscription_id: id.clone(),
                query_name: sub.query.query_name.clone(),
                subscriber_client_id: sub.query.client_id.clone(),
                subscriber_component: sub.query.component_name.clone(),
                handler_client_id: sub
                    .answerer
                    .clone()
                    .unwrap_or_else(|| ClientId(String::new())),
                handler_client_ids: sub.holding.lock().holders.clone(),
                since_opened: now.duration_since(sub.opened_at),
                bus: String::new(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(id: &str) -> ClientId {
        ClientId(id.to_string())
    }

    fn component(name: &str) -> ComponentName {
        ComponentName(name.to_string())
    }

    fn make_subscription(id: &str, query_name: &str) -> SubscriptionQuery {
        SubscriptionQuery {
            subscription_id: id.to_string(),
            query_name: query_name.to_string(),
            timestamp: 0,
            payload: Payload {
                payload_type: query_name.to_string(),
                revision: "1".to_string(),
                data: bytes::Bytes::new(),
            },
            metadata: std::collections::HashMap::new(),
            client_id: client("subscriber"),
            component_name: component("dashboard"),
            initial_permits: 10,
        }
    }

    #[test]
    fn open_subscription() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );

        // Grant permits to the handler.
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let sub = make_subscription("sub-1", "GetOrderCount");
        let (pending, _rx) = registry.open(sub).unwrap();

        assert_eq!(pending.target_handlers.len(), 1);
        assert_eq!(pending.target_handlers[0], client("handler-1"));
        assert_eq!(registry.active_count(), 1);
    }

    #[test]
    fn send_update() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let sub = make_subscription("sub-1", "GetOrderCount");
        let (_pending, mut rx) = registry.open(sub).unwrap();

        // Handler sends an update.
        registry.send_update(
            "sub-1",
            SubscriptionUpdate {
                subscription_id: "sub-1".into(),
                payload: Some(Payload {
                    payload_type: "OrderCount".into(),
                    revision: "1".into(),
                    data: bytes::Bytes::from_static(b"42"),
                }),
                metadata: std::collections::HashMap::new(),
                error_code: None,
                error: None,
                complete: false,
            },
        );

        // Subscriber receives it.
        let update = rx.try_recv().unwrap();
        assert_eq!(update.subscription_id, "sub-1");
    }

    #[test]
    fn complete_subscription_closes_channel() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let sub = make_subscription("sub-1", "GetOrderCount");
        let (_pending, mut rx) = registry.open(sub).unwrap();

        registry.complete("sub-1");
        assert_eq!(registry.active_count(), 0);

        // Channel is closed — try_recv returns an error.
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn cancel_subscription() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let sub = make_subscription("sub-1", "GetOrderCount");
        let (_pending, _rx) = registry.open(sub).unwrap();

        registry.cancel("sub-1");
        assert_eq!(registry.active_count(), 0);
    }

    #[test]
    fn duplicate_subscription_id_rejected() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let (_pending, _rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        let result = registry.open(make_subscription("sub-1", "GetOrderCount"));
        assert!(matches!(
            result,
            Err(SubscriptionError::DuplicateSubscription { .. })
        ));
        // The duplicate must not have consumed a handler permit.
        let handlers = registry.handlers.read();
        let list = handlers.get_handlers("GetOrderCount").unwrap();
        assert_eq!(list[0].handler.available_permits(), 9);
    }

    fn update(sub_id: &str) -> SubscriptionUpdate {
        SubscriptionUpdate {
            subscription_id: sub_id.into(),
            payload: None,
            metadata: std::collections::HashMap::new(),
            error_code: None,
            error: None,
            complete: false,
        }
    }

    /// A registry with `handlers` registered for "GetOrderCount", each with
    /// permits to spare.
    fn registry_with(handlers: &[&str]) -> SubscriptionRegistry {
        let registry = SubscriptionRegistry::new();
        for handler in handlers {
            registry.subscribe_handler(
                "GetOrderCount".into(),
                client(handler),
                component("order-service"),
            );
            registry.handlers.read().grant_permits(&client(handler), 10);
        }
        registry
    }

    fn numbered(sub_id: &str, n: u8) -> SubscriptionUpdate {
        SubscriptionUpdate {
            payload: Some(Payload {
                payload_type: "OrderCount".into(),
                revision: "1".into(),
                data: bytes::Bytes::copy_from_slice(&[n]),
            }),
            ..update(sub_id)
        }
    }

    fn number_of(update: &SubscriptionUpdate) -> u8 {
        update.payload.as_ref().unwrap().data[0]
    }

    #[test]
    fn an_update_past_the_permits_waits_for_the_next_grant() {
        let registry = registry_with(&["handler-1"]);
        let mut sub = make_subscription("sub-1", "GetOrderCount");
        sub.initial_permits = 2;
        let (_pending, mut rx) = registry.open(sub).unwrap();

        for n in 1..=4 {
            assert!(
                registry
                    .send_update("sub-1", numbered("sub-1", n))
                    .is_none()
            );
        }
        assert_eq!(number_of(&rx.try_recv().unwrap()), 1);
        assert_eq!(number_of(&rx.try_recv().unwrap()), 2);
        assert!(rx.try_recv().is_err(), "the third waits for permits");

        // One permit lets one through, in the order they were sent.
        registry.grant_permits("sub-1", 1);
        assert_eq!(number_of(&rx.try_recv().unwrap()), 3);
        assert!(rx.try_recv().is_err());

        // A new update goes behind the one that still waits.
        registry.send_update("sub-1", numbered("sub-1", 5));
        registry.grant_permits("sub-1", 5);
        assert_eq!(number_of(&rx.try_recv().unwrap()), 4);
        assert_eq!(number_of(&rx.try_recv().unwrap()), 5);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn a_completion_goes_after_the_updates_that_wait() {
        let registry = registry_with(&["handler-1"]);
        let mut sub = make_subscription("sub-1", "GetOrderCount");
        sub.initial_permits = 1;
        let (_pending, mut rx) = registry.open(sub).unwrap();

        registry.send_update("sub-1", numbered("sub-1", 1));
        registry.send_update("sub-1", numbered("sub-1", 2)); // waits
        let mut terminal = update("sub-1");
        terminal.complete = true;
        assert!(
            registry.send_update("sub-1", terminal).is_none(),
            "not over while an update waits"
        );
        // Nothing follows a completion.
        registry.send_update("sub-1", numbered("sub-1", 3));
        assert_eq!(registry.active_count(), 1);

        // The subscriber takes the first and grants one more.
        assert_eq!(number_of(&rx.try_recv().unwrap()), 1);
        let granted = registry.grant_permits("sub-1", 1);
        assert_eq!(
            granted.ended,
            Some(Ended {
                subscription_id: "sub-1".into(),
                holders: vec![client("handler-1")],
            })
        );
        assert_eq!(number_of(&rx.try_recv().unwrap()), 2);
        assert!(rx.try_recv().unwrap().complete);
        assert_eq!(registry.active_count(), 0);
    }

    #[test]
    fn a_subscriber_that_takes_nothing_loses_the_subscription() {
        let registry = registry_with(&["handler-1"]);
        let mut sub = make_subscription("sub-1", "GetOrderCount");
        sub.initial_permits = 1;
        let (_pending, mut rx) = registry.open(sub).unwrap();

        registry.send_update("sub-1", update("sub-1"));
        for _ in 0..MAX_WAITING_UPDATES {
            assert!(registry.send_update("sub-1", update("sub-1")).is_none());
        }
        let ended = registry.send_update("sub-1", update("sub-1"));
        assert!(ended.is_some(), "one more than may wait ends it");
        assert_eq!(registry.active_count(), 0);

        assert!(!rx.try_recv().unwrap().complete);
        let last = rx.try_recv().unwrap();
        assert!(last.complete);
        assert_eq!(
            last.error_code.as_deref(),
            Some(crate::error_codes::SUBSCRIPTION_UPDATES_NOT_TAKEN)
        );
    }

    #[test]
    fn every_handler_of_the_query_can_hold_a_subscription() {
        let registry = registry_with(&["handler-1", "handler-2"]);
        let (pending, mut rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        assert_eq!(pending.target_handlers, vec![client("handler-1")]);

        // The one asked for the initial result holds it already.
        assert!(!registry.join("sub-1", &client("handler-1")));
        assert!(registry.join("sub-1", &client("handler-2")));
        assert!(!registry.join("sub-1", &client("handler-2")), "only once");
        assert!(!registry.join("gone", &client("handler-2")));
        // Joining spends no permit: only the initial result is work.
        let handlers = registry.handlers.read();
        let list = handlers.get_handlers("GetOrderCount").unwrap();
        assert_eq!(list[1].handler.available_permits(), 10);
        drop(handlers);

        let info = registry.list_active().remove(0);
        assert_eq!(info.handler_client_id, client("handler-1"));
        assert_eq!(
            info.handler_client_ids,
            vec![client("handler-1"), client("handler-2")]
        );

        // Updates are the subscription's, whoever sends them.
        registry.send_update("sub-1", numbered("sub-1", 1));
        assert_eq!(number_of(&rx.try_recv().unwrap()), 1);

        // Everyone who holds it hears of the end.
        assert_eq!(
            registry.cancel("sub-1"),
            vec![client("handler-1"), client("handler-2")]
        );
    }

    #[test]
    fn a_handler_that_starts_handling_the_query_joins_what_is_open() {
        let registry = registry_with(&["handler-1"]);
        let (_p1, _rx1) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        let (_p2, _rx2) = registry
            .open(make_subscription("sub-2", "GetOrderCount"))
            .unwrap();
        registry.subscribe_handler(
            "Other".into(),
            client("handler-1"),
            component("order-service"),
        );
        let (_p3, _rx3) = registry.open(make_subscription("sub-3", "Other")).unwrap();

        let mut joined: Vec<String> = registry
            .join_all("GetOrderCount", &client("handler-2"))
            .iter()
            .map(|q| q.subscription_id.clone())
            .collect();
        joined.sort();
        assert_eq!(joined, ["sub-1", "sub-2"]);
        assert!(
            registry
                .join_all("GetOrderCount", &client("handler-2"))
                .is_empty(),
            "it holds them already"
        );
        assert!(
            registry
                .join_all("GetOrderCount", &client("handler-1"))
                .is_empty(),
            "so does the handler that answered"
        );
    }

    #[test]
    fn a_subscription_outlives_a_handler_while_another_holds_it() {
        let registry = registry_with(&["handler-1", "handler-2"]);
        let (_pending, mut rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        registry.join("sub-1", &client("handler-2"));
        registry.initial_answered("sub-1");

        // The handler that answered leaves: the other still holds it.
        let left = registry.handler_left(&client("handler-1"), None);
        assert!(left.ended.is_empty());
        assert_eq!(left.continuing, ["sub-1"]);
        assert!(rx.try_recv().is_err());
        registry.send_update("sub-1", numbered("sub-1", 1));
        assert_eq!(number_of(&rx.try_recv().unwrap()), 1);

        // The last one leaves: nobody can send an update any more.
        let ended = registry.fail_handler_subscriptions(&client("handler-2"));
        assert_eq!(ended.len(), 1);
        let last = rx.try_recv().unwrap();
        assert_eq!(
            last.error_code.as_deref(),
            Some(crate::error_codes::CONNECTION_TO_HANDLER_LOST)
        );
        assert_eq!(registry.active_count(), 0);
    }

    #[test]
    fn losing_the_handler_that_owes_the_initial_result_ends_the_subscription() {
        let registry = registry_with(&["handler-1", "handler-2"]);
        let (_pending, mut rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        registry.join("sub-1", &client("handler-2"));

        let left = registry.handler_left(&client("handler-1"), None);
        assert_eq!(
            left.ended,
            vec![Ended {
                subscription_id: "sub-1".into(),
                holders: vec![client("handler-2")],
            }],
            "the other handler is told to stop"
        );
        assert_eq!(
            rx.try_recv().unwrap().error_code.as_deref(),
            Some(crate::error_codes::CONNECTION_TO_HANDLER_LOST)
        );
    }

    #[test]
    fn a_handler_that_stops_handling_a_query_leaves_only_its_subscriptions() {
        let registry = registry_with(&["handler-1", "handler-2"]);
        for handler in ["handler-1", "handler-2"] {
            registry.subscribe_handler("Other".into(), client(handler), component("svc"));
        }
        let (_p1, _rx1) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        let (_p2, _rx2) = registry.open(make_subscription("sub-2", "Other")).unwrap();
        for sub in ["sub-1", "sub-2"] {
            registry.join(sub, &client("handler-2"));
            registry.initial_answered(sub);
        }

        let left = registry.handler_left(&client("handler-2"), Some("Other"));
        assert!(left.ended.is_empty());
        assert_eq!(left.continuing, ["sub-2"]);
        let holders = |id: &str| {
            registry
                .list_active()
                .into_iter()
                .find(|s| s.subscription_id == id)
                .unwrap()
                .handler_client_ids
        };
        assert_eq!(holders("sub-1").len(), 2);
        assert_eq!(holders("sub-2"), vec![client("handler-1")]);
    }

    #[test]
    fn handlers_on_another_node_keep_a_subscription_open() {
        let registry = registry_with(&["handler-1"]);
        let (_pending, mut rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        registry.initial_answered("sub-1");
        assert!(registry.remote_joined("sub-1"));
        assert!(!registry.remote_joined("gone"));

        assert!(
            registry
                .fail_handler_subscriptions(&client("handler-1"))
                .is_empty()
        );
        assert!(!registry.is_unheld("sub-1"));
        assert!(rx.try_recv().is_err());

        // The other node's handlers go too.
        assert!(registry.remote_left("sub-1", false).is_some());
        assert_eq!(
            rx.try_recv().unwrap().error_code.as_deref(),
            Some(crate::error_codes::CONNECTION_TO_HANDLER_LOST)
        );
        assert!(registry.is_unheld("sub-1"));
    }

    #[test]
    fn a_subscription_answered_elsewhere_ends_when_that_answer_is_lost() {
        let registry = registry_with(&["handler-1"]);
        let (pending, mut rx) = registry
            .open_with(
                make_subscription("sub-1", "GetOrderCount"),
                Answer::Elsewhere { awaited: true },
                WhenUnheld::Fail,
            )
            .unwrap();
        assert!(pending.target_handlers.is_empty());
        registry.join("sub-1", &client("handler-1"));
        registry.remote_joined("sub-1");
        registry.remote_joined("sub-1");

        // A node that was not asked goes: nothing is lost.
        assert!(registry.remote_left("sub-1", false).is_none());
        // The node that was asked goes before it answered.
        let ended = registry.remote_left("sub-1", true).unwrap();
        assert_eq!(ended.holders, vec![client("handler-1")]);
        assert!(rx.try_recv().unwrap().complete);
    }

    #[test]
    fn a_nodes_share_of_a_subscription_closes_without_a_word() {
        let registry = registry_with(&["handler-1"]);
        let (_pending, mut rx) = registry
            .open_with(
                make_subscription("sub-1", "GetOrderCount"),
                Answer::Elsewhere { awaited: false },
                WhenUnheld::Close,
            )
            .unwrap();
        assert!(registry.is_unheld("sub-1"));
        registry.join("sub-1", &client("handler-1"));

        let ended = registry.fail_handler_subscriptions(&client("handler-1"));
        assert_eq!(ended.len(), 1);
        // No terminal update: the subscription may live on elsewhere.
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn a_subscriber_that_is_gone_leaves_its_handlers_to_tell() {
        let registry = registry_with(&["handler-1", "handler-2"]);
        let (_pending, _rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();
        registry.join("sub-1", &client("handler-2"));

        let ended = registry.remove_subscriber(&client("subscriber"));
        assert_eq!(
            ended,
            vec![Ended {
                subscription_id: "sub-1".into(),
                holders: vec![client("handler-1"), client("handler-2")],
            }]
        );
        assert_eq!(registry.active_count(), 0);
    }

    #[test]
    fn terminal_update_needs_no_permit() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let mut sub = make_subscription("sub-1", "GetOrderCount");
        sub.initial_permits = 1;
        let (_pending, mut rx) = registry.open(sub).unwrap();

        registry.send_update("sub-1", update("sub-1")); // consumes the only permit
        let mut terminal = update("sub-1");
        terminal.complete = true;
        registry.send_update("sub-1", terminal);

        assert!(rx.try_recv().is_ok());
        let last = rx.try_recv().unwrap();
        assert!(last.complete);
    }

    #[test]
    fn handler_disconnect_sends_terminal_error() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let (_pending, mut rx) = registry
            .open(make_subscription("sub-1", "GetOrderCount"))
            .unwrap();

        registry.remove_client(&client("handler-1"));

        let last = rx.try_recv().unwrap();
        assert!(last.complete);
        assert_eq!(
            last.error_code.as_deref(),
            Some(crate::error_codes::CONNECTION_TO_HANDLER_LOST)
        );
        assert_eq!(registry.active_count(), 0);
    }

    #[test]
    fn a_handler_whose_stream_is_gone_fails_its_subscriptions_but_not_those_it_opened() {
        let registry = SubscriptionRegistry::new();
        for handler in ["handler-1", "subscriber"] {
            registry.subscribe_handler(
                "GetOrderCount".into(),
                client(handler),
                component("order-service"),
            );
            registry.handlers.read().grant_permits(&client(handler), 10);
        }
        // Both subscriptions are opened by the client "subscriber", which is
        // also a handler: sub-1 is served by handler-1, sub-2 by itself.
        let (_p1, mut served_elsewhere) = registry
            .open_to(
                make_subscription("sub-1", "GetOrderCount"),
                &client("handler-1"),
            )
            .unwrap();
        let (_p2, mut served_by_it) = registry
            .open_to(
                make_subscription("sub-2", "GetOrderCount"),
                &client("subscriber"),
            )
            .unwrap();

        // The "subscriber" client's handler stream ends: sub-2, which it
        // served, fails; sub-1, which it only opened, stays.
        registry.fail_handler_subscriptions(&client("subscriber"));

        let failed = served_by_it.try_recv().unwrap();
        assert!(failed.complete);
        assert_eq!(
            failed.error_code.as_deref(),
            Some(crate::error_codes::CONNECTION_TO_HANDLER_LOST)
        );
        assert!(served_elsewhere.try_recv().is_err());
        assert_eq!(registry.active_count(), 1);
    }

    #[test]
    fn no_handler_returns_error() {
        let registry = SubscriptionRegistry::new();
        let sub = make_subscription("sub-1", "NonExistent");
        let result = registry.open(sub);
        assert!(matches!(
            result,
            Err(SubscriptionError::NoHandlerAvailable { .. })
        ));
    }

    #[test]
    fn remove_client_cleans_up_subscriptions() {
        let registry = SubscriptionRegistry::new();
        registry.subscribe_handler(
            "GetOrderCount".into(),
            client("handler-1"),
            component("order-service"),
        );
        {
            let handlers = registry.handlers.read();
            handlers.grant_permits(&client("handler-1"), 10);
        }

        let sub = make_subscription("sub-1", "GetOrderCount");
        let (_pending, _rx) = registry.open(sub).unwrap();

        // Subscriber disconnects.
        registry.remove_client(&client("subscriber"));
        assert_eq!(registry.active_count(), 0);
    }
}
