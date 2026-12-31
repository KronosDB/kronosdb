//! Subscription queries: an initial result, then updates until either side
//! ends it.
//!
//! One handler answers the initial result. Every handler of the query holds
//! the subscription and may send it updates or end it: the instance of an
//! application that learns of a change is whichever processed the event,
//! which has nothing to do with the instance that was asked. The node the
//! subscriber is connected to owns the subscription; a node whose handlers
//! hold it too sends what they say there.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use kronosdb_messaging::api::SubscriptionQueryDispatcher;
use kronosdb_messaging::query::QueryResult;
use kronosdb_messaging::subscription::{
    Answer, Ended, SubscriptionError, SubscriptionQuery, SubscriptionUpdate, WhenUnheld,
};
use kronosdb_messaging::types::ClientId;
use tokio::sync::{mpsc, oneshot};

use super::Hub;
use super::bus::Bus;
use super::peers::{Peers, RemoteFeed};
use super::types::{Fault, FaultKind, SubscriptionEvent, ToQueryHandler};

/// A handler's event, as the update the bus accounts permits for and
/// delivers. The initial result travels apart from the updates.
pub(super) fn update_of(
    subscription_id: &str,
    event: SubscriptionEvent,
) -> Option<SubscriptionUpdate> {
    Some(match event {
        SubscriptionEvent::Initial(_) => return None,
        SubscriptionEvent::Update(update) => SubscriptionUpdate {
            subscription_id: subscription_id.to_string(),
            ..update
        },
        SubscriptionEvent::Complete => SubscriptionUpdate {
            subscription_id: subscription_id.to_string(),
            payload: None,
            metadata: HashMap::new(),
            error_code: None,
            error: None,
            complete: true,
        },
        SubscriptionEvent::Failed { error_code, error } => SubscriptionUpdate {
            subscription_id: subscription_id.to_string(),
            payload: None,
            metadata: HashMap::new(),
            error_code: Some(error_code),
            error,
            complete: true,
        },
    })
}

/// An update the bus delivers, as the event it tells the subscriber.
pub(super) fn event_of(update: SubscriptionUpdate) -> SubscriptionEvent {
    if let Some(error_code) = update.error_code {
        SubscriptionEvent::Failed {
            error_code,
            error: update.error,
        }
    } else if update.complete {
        SubscriptionEvent::Complete
    } else {
        SubscriptionEvent::Update(update)
    }
}

fn subscription_fault(error: SubscriptionError) -> Fault {
    let kind = match &error {
        SubscriptionError::NoHandlerAvailable { .. }
        | SubscriptionError::NoPermitsAvailable { .. } => FaultKind::Unavailable,
        SubscriptionError::SubscriptionNotFound { .. } => FaultKind::NotFound,
        SubscriptionError::DuplicateSubscription { .. } => FaultKind::AlreadyExists,
    };
    Fault::new(kind, error.to_string())
}

/// Why a subscription for any of its query's handlers could not open. No
/// handler at all is its own fault: nothing handles the name.
fn any_handler_subscription_fault(error: SubscriptionError) -> Fault {
    match error {
        SubscriptionError::NoHandlerAvailable { .. } => {
            Fault::new(FaultKind::NoHandler, error.to_string())
        }
        other => subscription_fault(other),
    }
}

/// A subscription query whose subscriber is connected to this node: the
/// node owns it, and has the nodes whose handlers hold it too send their
/// updates here.
pub(super) struct Home {
    subscription: Arc<SubscriptionQuery>,
    /// The other nodes that hold it, each with the task relaying for it.
    legs: HashMap<u64, Leg>,
    /// Nodes that said none of their handlers holds it. They are asked
    /// again when the routing table changes.
    refused: HashSet<u64>,
}

/// One other node's share of a subscription.
struct Leg {
    /// Update permits the subscriber granted, to pass on to the node.
    permits: mpsc::UnboundedSender<u64>,
    /// The task relaying between the node and the subscription. Ends with
    /// the leg.
    task: tokio::task::AbortHandle,
}

impl Drop for Leg {
    fn drop(&mut self) {
        // Ending the task drops its stream to the node, which cancels the
        // subscription's share there.
        self.task.abort();
    }
}

/// How often the nodes a subscription lost touch with are asked again.
const LEG_RETRY: Duration = Duration::from_secs(5);

/// What a subscriber receives, wherever the handlers are. Dropping it
/// cancels the subscription and tells the handlers to stop.
pub struct SubscriptionFeed {
    bus: Arc<Bus>,
    id: String,
    /// The initial result, until it has come (or never will).
    initial: Option<oneshot::Receiver<QueryResult>>,
    updates: mpsc::Receiver<SubscriptionUpdate>,
    /// Whether this is one node's share of a subscription another node
    /// owns: it then ends with a fault, not an event, when no handler here
    /// holds it any longer, since it may go on elsewhere.
    share: bool,
    over: bool,
}

impl SubscriptionFeed {
    /// The next event: the initial result first, then updates, then the
    /// end. `None` once the subscription is over.
    ///
    /// Any handler of the query may send an update, and it may do so while
    /// another is still working on the initial result. The updates wait:
    /// a subscriber that got one first would lose it to the older state the
    /// initial result then brings.
    pub async fn next(&mut self) -> Option<Result<SubscriptionEvent, Fault>> {
        if let Some(waiting) = &mut self.initial {
            // Resolves without a result when the subscription ended, or its
            // handler is gone: then the updates say how.
            let result = waiting.await;
            self.initial = None;
            if let Ok(result) = result {
                return Some(Ok(SubscriptionEvent::Initial(result)));
            }
        }
        if self.over {
            return None;
        }
        match self.updates.recv().await {
            Some(update) => {
                let event = event_of(update);
                self.over = event.is_terminal();
                Some(Ok(event))
            }
            None => {
                self.over = true;
                self.share.then(|| {
                    Err(Fault::new(
                        FaultKind::NoHandler,
                        "no handler available: no handler on this node holds the subscription any longer",
                    ))
                })
            }
        }
    }

    /// The subscriber will take `permits` more updates.
    pub fn grant(&self, permits: u64) {
        let granted = self
            .bus
            .engine
            .grant_subscription_permits(&self.id, permits.min(i64::MAX as u64) as i64);
        // The handlers learn of it too, so each can hold updates back
        // instead of sending what the bus then has to keep.
        for handler in &granted.holders {
            self.bus.nudge_query_handler(
                &handler.0,
                ToQueryHandler::SubscriptionPermits {
                    subscription_id: self.id.clone(),
                    permits,
                },
            );
        }
        if let Some(home) = self.bus.homes.get(&self.id) {
            for leg in home.legs.values() {
                let _ = leg.permits.send(permits);
            }
        }
        // The grant let a waiting completion through.
        if let Some(ended) = granted.ended {
            self.bus.subscription_over(&ended, None);
        }
    }
}

impl Drop for SubscriptionFeed {
    fn drop(&mut self) {
        let ended = Ended {
            holders: self.bus.engine.cancel_subscription(&self.id),
            subscription_id: std::mem::take(&mut self.id),
        };
        self.bus.subscription_over(&ended, None);
    }
}

/// Who a subscription opened on this node is for.
enum Opening {
    /// A subscriber connected to this node. `elsewhere`: a handler on
    /// another node answers the initial result.
    Home { elsewhere: bool },
    /// Another node's subscriber, relayed to the one handler it chose.
    Relayed(ClientId),
    /// This node's share of another node's subscription. The handler, if
    /// one here answers the initial result.
    Share(Option<ClientId>),
}

impl Hub {
    /// Opens a subscription query. One handler answers its initial result:
    /// one connected to this node if there is any, else one the fabric
    /// picks. Every handler of the query holds the subscription, on
    /// whichever node it is connected, and may send it updates.
    pub async fn open_subscription(
        self: &Arc<Self>,
        bus: &Arc<Bus>,
        subscription: SubscriptionQuery,
    ) -> Result<SubscriptionFeed, Fault> {
        // The initial result is point-to-point: locality-preferred, from
        // another node when only remote handlers exist.
        let route = self.router.query(&bus.name, &subscription.query_name, true);
        let answering = match route.remote.into_iter().next() {
            Some((node, targets)) if !route.local => {
                Some((node, targets.into_iter().next().unwrap_or_default()))
            }
            _ => None,
        };
        let view = Arc::new(subscription.clone());
        let feed = self
            .open_local_subscription(
                bus,
                subscription,
                Opening::Home {
                    elsewhere: answering.is_some(),
                },
            )
            .await?;
        if let Some((node, target)) = answering {
            // Before the subscriber is told the subscription is open: with
            // nobody to answer the initial result there is none.
            let opened = self
                .peers
                .join_subscription(node, &bus.name, Some(target), (*view).clone())
                .await?;
            self.start_leg(bus, &view, node, Some(opened));
        }
        self.join_other_nodes(bus, &view.subscription_id);
        self.keep_legs();
        Ok(feed)
    }

    /// A subscription another node chose this node's `target` handler for.
    /// For a node that does not have every handler hold a subscription.
    pub async fn open_relayed_subscription(
        self: &Arc<Self>,
        bus: &Arc<Bus>,
        target: ClientId,
        subscription: SubscriptionQuery,
    ) -> Result<SubscriptionFeed, Fault> {
        self.open_local_subscription(bus, subscription, Opening::Relayed(target))
            .await
    }

    /// This node's share of a subscription whose subscriber is connected to
    /// another node: the handlers here hold it, and `answering`, if one is
    /// named, answers the initial result.
    pub async fn open_subscription_share(
        self: &Arc<Self>,
        bus: &Arc<Bus>,
        answering: Option<ClientId>,
        subscription: SubscriptionQuery,
    ) -> Result<SubscriptionFeed, Fault> {
        self.open_local_subscription(bus, subscription, Opening::Share(answering))
            .await
    }

    async fn open_local_subscription(
        self: &Arc<Self>,
        bus: &Arc<Bus>,
        subscription: SubscriptionQuery,
        opening: Opening,
    ) -> Result<SubscriptionFeed, Fault> {
        let id = subscription.subscription_id.clone();
        let view = Arc::new(subscription.clone());
        let (answer, when_unheld, fault): (_, _, fn(SubscriptionError) -> Fault) = match &opening {
            Opening::Home { elsewhere: false } => (
                Answer::Any,
                WhenUnheld::Fail,
                any_handler_subscription_fault,
            ),
            Opening::Home { elsewhere: true } => (
                Answer::Elsewhere { awaited: true },
                WhenUnheld::Fail,
                subscription_fault,
            ),
            Opening::Relayed(target) => (Answer::By(target), WhenUnheld::Fail, subscription_fault),
            Opening::Share(Some(target)) => {
                (Answer::By(target), WhenUnheld::Close, subscription_fault)
            }
            Opening::Share(None) => (
                Answer::Elsewhere { awaited: false },
                WhenUnheld::Close,
                subscription_fault,
            ),
        };
        let (pending, updates) = bus
            .engine
            .subscribe_with(subscription, answer, when_unheld)
            .map_err(fault)?;
        let answerer = pending.target_handlers.first().map(|h| h.0.clone());
        // An initial result is on its way unless this is a share of a
        // subscription a handler on yet another node answers.
        let initial = (!matches!(opening, Opening::Share(None))).then(|| {
            let (initial_tx, initial_rx) = oneshot::channel();
            bus.initials.insert(id.clone(), initial_tx);
            initial_rx
        });
        if matches!(opening, Opening::Home { .. }) {
            bus.homes.insert(
                id.clone(),
                Home {
                    subscription: Arc::clone(&view),
                    legs: HashMap::new(),
                    refused: HashSet::new(),
                },
            );
        }
        // From here the feed owns the subscription: dropping it, on any
        // path below, cancels it.
        let feed = SubscriptionFeed {
            bus: Arc::clone(bus),
            id,
            initial,
            updates,
            share: matches!(opening, Opening::Share(_)),
            over: false,
        };
        // The other handlers of the query hold it too. They are told before
        // the one that answers is asked, so that an update one of them
        // sends while the initial result is being worked out is not lost.
        for (stream, message) in bus.join_handlers(&view) {
            let _ = stream.send(message).await;
        }
        if let Some(handler) = answerer {
            let delivered = bus
                .to_query_handler(&handler, ToQueryHandler::Subscription(view))
                .await;
            if delivered.is_err() {
                return Err(Fault::new(
                    FaultKind::NoHandler,
                    format!("no handler available: handler '{handler}' has no stream on this node"),
                ));
            }
        } else if feed.share && bus.engine.subscription_unheld(&feed.id) {
            return Err(Fault::new(
                FaultKind::NoHandler,
                format!(
                    "no handler available: no handler on this node holds subscription queries for '{}'",
                    view.query_name
                ),
            ));
        }
        Ok(feed)
    }

    /// Has the handlers of every other node that has some for the
    /// subscription's query hold it too, where they do not yet.
    fn join_other_nodes(self: &Arc<Self>, bus: &Arc<Bus>, subscription_id: &str) {
        let Some((view, missing)) = bus.homes.get(subscription_id).map(|home| {
            let nodes = self
                .router
                .query(&bus.name, &home.subscription.query_name, false)
                .remote;
            let missing: Vec<u64> = nodes
                .into_iter()
                .map(|(node, _)| node)
                .filter(|node| !home.legs.contains_key(node) && !home.refused.contains(node))
                .collect();
            (Arc::clone(&home.subscription), missing)
        }) else {
            return;
        };
        for node in missing {
            self.start_leg(bus, &view, node, None);
        }
    }

    /// Starts relaying between a subscription of this node and the
    /// handlers of `node` that hold it. `opened` is the relay when it is
    /// open already, which is the one whose handler answers the initial
    /// result.
    fn start_leg(
        self: &Arc<Self>,
        bus: &Arc<Bus>,
        subscription: &Arc<SubscriptionQuery>,
        node: u64,
        opened: Option<RemoteFeed>,
    ) {
        let Some(mut home) = bus.homes.get_mut(&subscription.subscription_id) else {
            // Over already: an open relay ends as `opened` is dropped.
            return;
        };
        if home.legs.contains_key(&node) {
            return;
        }
        // A relay that is open counts from this moment, not from when its
        // task first runs: a handler here leaving in between must not find
        // the subscription held by nobody.
        if opened.is_some()
            && !bus
                .engine
                .subscription_joined_remotely(&subscription.subscription_id)
        {
            return;
        }
        let (permits, grants) = mpsc::unbounded_channel();
        let task = tokio::spawn(run_leg(
            Arc::clone(&self.peers),
            Arc::clone(bus),
            Arc::clone(subscription),
            node,
            opened,
            grants,
        ));
        home.legs.insert(
            node,
            Leg {
                permits,
                task: task.abort_handle(),
            },
        );
    }

    /// Starts the task that keeps this node's subscriptions held by the
    /// handlers of other nodes as they come and go, once.
    fn keep_legs(self: &Arc<Self>) {
        if self.keeping_legs.swap(true, Ordering::AcqRel) {
            return;
        }
        let hub = Arc::downgrade(self);
        let table = self.router.table();
        tokio::spawn(async move {
            loop {
                let changed = table.changed();
                tokio::pin!(changed);
                // Armed before the pass, so a change during it is not missed.
                changed.as_mut().enable();
                match hub.upgrade() {
                    Some(hub) => hub.join_nodes_of_every_subscription(),
                    None => return,
                }
                if tokio::time::timeout(LEG_RETRY, changed).await.is_err() {
                    continue;
                }
                // A node that had no handler to hold a subscription may
                // have one now.
                let Some(hub) = hub.upgrade() else { return };
                for bus in hub.all_buses() {
                    for mut home in bus.homes.iter_mut() {
                        home.refused.clear();
                    }
                }
            }
        });
    }

    fn join_nodes_of_every_subscription(self: &Arc<Self>) {
        for bus in self.all_buses() {
            let open: Vec<String> = bus.homes.iter().map(|home| home.key().clone()).collect();
            for subscription_id in open {
                self.join_other_nodes(&bus, &subscription_id);
            }
        }
    }
}

/// Relays between a subscription of this node and the handlers of `node`
/// that hold it: their events come here, the subscriber's permits go
/// there. Ends when the node's handlers no longer hold the subscription,
/// the node cannot be reached, or the subscription is over (which aborts
/// it).
async fn run_leg(
    peers: Arc<dyn Peers>,
    bus: Arc<Bus>,
    subscription: Arc<SubscriptionQuery>,
    node: u64,
    opened: Option<RemoteFeed>,
    mut grants: mpsc::UnboundedReceiver<u64>,
) {
    let id = subscription.subscription_id.as_str();
    let answering = opened.is_some();
    let opened = match opened {
        Some(feed) => Ok(feed),
        None => {
            peers
                .join_subscription(node, &bus.name, None, (*subscription).clone())
                .await
        }
    };
    let fault = match opened {
        Err(fault) => Some(fault),
        // The subscription ended while the node was being asked.
        Ok(_) if !answering && !bus.engine.subscription_joined_remotely(id) => return,
        Ok(mut feed) => {
            let fault = loop {
                tokio::select! {
                    grant = grants.recv() => match grant {
                        Some(permits) => {
                            let _ = feed.permits.send(permits);
                        }
                        None => return,
                    },
                    event = feed.events.recv() => match event {
                        // A terminal event ends the subscription, and
                        // this task with it.
                        Some(Ok(event)) => bus.subscription_event(id, event, None),
                        Some(Err(fault)) => break Some(fault),
                        None => break None,
                    },
                }
            };
            // Everything from here runs without waiting: forgetting the
            // leg aborts this task.
            if let Some(ended) = bus.engine.subscription_left_remotely(id, answering) {
                bus.subscription_over(&ended, None);
            }
            fault
        }
    };
    let refused = fault
        .as_ref()
        .is_some_and(|fault| fault.kind == FaultKind::NoHandler);
    match &fault {
        Some(fault) if !refused => {
            tracing::warn!(node, subscription_id = id, error = %fault, "fabric: subscription relay failed; the node's handlers do not hold the subscription until it is back");
        }
        _ => tracing::debug!(
            node,
            subscription_id = id,
            "fabric: no handler of the node holds the subscription"
        ),
    }
    let leg = bus.homes.get_mut(id).and_then(|mut home| {
        if refused {
            home.refused.insert(node);
        }
        home.legs.remove(&node)
    });
    drop(leg);
}

#[cfg(test)]
mod tests {
    use super::*;
    use kronosdb_messaging::types::{ErrorDetail, Payload};

    fn payload(data: &'static [u8]) -> Payload {
        Payload {
            payload_type: "String".into(),
            revision: "1".into(),
            data: bytes::Bytes::from_static(data),
        }
    }

    fn update(complete: bool, error_code: Option<&str>) -> SubscriptionUpdate {
        SubscriptionUpdate {
            subscription_id: "s1".into(),
            payload: Some(payload(b"u")),
            metadata: HashMap::new(),
            error_code: error_code.map(String::from),
            error: error_code.map(|c| ErrorDetail {
                message: "boom".into(),
                location: "handler".into(),
                details: vec![],
                error_code: c.into(),
            }),
            complete,
        }
    }

    #[test]
    fn events_become_the_updates_the_bus_accounts_for() {
        assert!(
            update_of(
                "s1",
                SubscriptionEvent::Initial(QueryResult {
                    message_id: String::new(),
                    request_id: "s1".into(),
                    error_code: None,
                    error: None,
                    payload: None,
                    metadata: HashMap::new(),
                    processing_instructions: vec![],
                })
            )
            .is_none(),
            "the initial result is not an update"
        );
        let u = update_of("s1", SubscriptionEvent::Complete).unwrap();
        assert!(u.complete && u.error_code.is_none());
        let u = update_of(
            "s1",
            SubscriptionEvent::Failed {
                error_code: "E1".into(),
                error: None,
            },
        )
        .unwrap();
        assert!(u.complete && u.error_code.as_deref() == Some("E1"));
        // An update is stamped with the subscription it arrived for.
        let u = update_of("other", SubscriptionEvent::Update(update(false, None))).unwrap();
        assert_eq!(u.subscription_id, "other");
        assert!(!u.complete);
    }

    #[test]
    fn updates_become_the_events_subscribers_see() {
        assert!(matches!(
            event_of(update(false, None)),
            SubscriptionEvent::Update(_)
        ));
        assert!(matches!(
            event_of(update(true, None)),
            SubscriptionEvent::Complete
        ));
        // An error ends the subscription even when the flag is unset.
        assert!(matches!(
            event_of(update(false, Some("E1"))),
            SubscriptionEvent::Failed { .. }
        ));
        assert!(event_of(update(true, Some("E1"))).is_terminal());
    }
}
