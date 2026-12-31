//! The hub end to end without a wire: handler streams are the channels the
//! hub gives them, and the "client" is a test driving those channels. The
//! cluster is never started, so registrations in the replicated table only
//! log a warning and dispatch uses the node-local path.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kronosdb_eventstore::context::ContextManager;
use kronosdb_eventstore::raft::cluster::{ClusterConfig, ClusterManager, NodeType, PeerConfig};
use kronosdb_eventstore::raft::handler_registry::{
    HandlerKind, HandlerRegistration, HandlerRoutingTable,
};
use kronosdb_eventstore::raft::types::default_raft_config;
use kronosdb_eventstore::replication::peer::PeerTransportConfig;
use kronosdb_messaging::client::ClientRegistry;
use kronosdb_messaging::command::{Command, CommandResult};
use kronosdb_messaging::manager::MessagingManager;
use kronosdb_messaging::query::{Query, QueryResult};
use kronosdb_messaging::subscription::{SubscriptionQuery, SubscriptionUpdate};
use kronosdb_messaging::types::{ClientId, ComponentName, Payload};

use super::*;
use crate::processor::ProcessorRegistry;

struct Fixture {
    hub: Arc<Hub>,
    /// The routing table the hub's writes land in.
    table: Arc<FakeTable>,
    /// The replicated routing table the hub routes by. Nothing writes to it
    /// here but a test that wants handlers on other nodes.
    routing: Arc<HandlerRoutingTable>,
    _dir: tempfile::TempDir,
}

fn fixture() -> Fixture {
    fixture_with(Duration::from_secs(5))
}

fn fixture_with(command_timeout: Duration) -> Fixture {
    fixture_among(command_timeout, Arc::new(peers::NoPeers))
}

fn fixture_among(command_timeout: Duration, peers: Arc<dyn Peers>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let contexts = Arc::new(ContextManager::new(dir.path(), 1 << 20).unwrap());
    let cluster = Arc::new(ClusterManager::new(
        contexts,
        ClusterConfig {
            node_id: 1,
            node_type: NodeType::Standard,
            advertise_addr: "127.0.0.1:1".into(),
            voters: vec![PeerConfig {
                id: 1,
                addr: "127.0.0.1:1".into(),
            }],
            learners: vec![],
            raft_config: default_raft_config(),
            peer_transport: PeerTransportConfig::default(),
        },
    ));
    let table = Arc::new(FakeTable::default());
    let hub = Hub::with_writes(
        HubConfig {
            node_name: "test-node".into(),
            command_timeout,
            query_timeout: Duration::from_secs(5),
            heartbeat_interval: Duration::from_secs(10),
            heartbeat_timeout: Duration::from_secs(15),
        },
        Shared {
            manager: Arc::new(MessagingManager::new()),
            client_registry: Arc::new(ClientRegistry::new()),
            processors: Arc::new(ProcessorRegistry::new()),
        },
        &cluster,
        table.clone(),
        peers,
        Arc::new(|| vec!["default".to_string()]),
    );
    Fixture {
        hub,
        table,
        routing: cluster.handler_routing(),
        _dir: dir,
    }
}

fn payload(text: &'static str) -> Payload {
    Payload {
        payload_type: "text".into(),
        revision: "1".into(),
        data: Bytes::from_static(text.as_bytes()),
    }
}

fn command(id: &str, name: &str) -> Command {
    Command {
        message_id: id.into(),
        name: name.into(),
        timestamp: 0,
        payload: payload("cmd"),
        metadata: HashMap::new(),
        processing_instructions: vec![],
        routing_key: None,
        client_id: ClientId("caller".into()),
        component_name: ComponentName("tests".into()),
    }
}

fn ok_result(request_id: &str) -> CommandResult {
    CommandResult {
        message_id: String::new(),
        request_id: request_id.into(),
        error_code: None,
        error: None,
        payload: Some(payload("done")),
        metadata: HashMap::new(),
        processing_instructions: vec![],
    }
}

fn query(id: &str, name: &str, expected: i32) -> Query {
    Query {
        message_id: id.into(),
        name: name.into(),
        timestamp: 0,
        payload: payload("q"),
        metadata: HashMap::new(),
        processing_instructions: vec![],
        client_id: ClientId("caller".into()),
        component_name: ComponentName("tests".into()),
        expected_results: expected,
    }
}

fn query_result(request_id: &str, answer: &'static str) -> QueryResult {
    QueryResult {
        message_id: String::new(),
        request_id: request_id.into(),
        error_code: None,
        error: None,
        payload: Some(payload(answer)),
        metadata: HashMap::new(),
        processing_instructions: vec![],
    }
}

fn who(id: &str) -> Who {
    Who {
        client_id: id.into(),
        component_name: "svc".into(),
    }
}

async fn recv<T>(rx: &mut tokio::sync::mpsc::Receiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("a message in time")
        .expect("an open channel")
}

#[tokio::test]
async fn a_command_reaches_its_handler_and_the_result_comes_back() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Echo", 100);
    handlers.grant(10);

    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Echo")).await })
    };
    let ToCommandHandler::Command(delivered) = recv(&mut queue).await;
    assert_eq!(delivered.message_id, "c1");
    handlers.complete(ok_result("c1"));

    let result = dispatch.await.unwrap().unwrap();
    assert_eq!(result.request_id, "c1");
    assert!(result.error_code.is_none());
}

#[tokio::test]
async fn a_command_nobody_handles_is_a_fault() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let fault = f
        .hub
        .dispatch_command(&bus, command("c1", "Nobody"))
        .await
        .unwrap_err();
    assert_eq!(fault.kind, FaultKind::NoHandler);
}

#[tokio::test]
async fn a_handler_that_never_answers_times_out_in_band_and_frees_its_slot() {
    let f = fixture_with(Duration::from_millis(200));
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Slow", 100);
    handlers.grant(10);

    // The default budget is 200ms; the message says nothing, so it applies.
    let result = f
        .hub
        .dispatch_command(&bus, command("c1", "Slow"))
        .await
        .unwrap();
    assert_eq!(result.error_code.as_deref(), Some("KRONOSDB-4005"));
    let _ = recv(&mut queue).await;
    assert_eq!(
        bus.engine.command_bus().in_flight_count(),
        0,
        "the slot is free"
    );
}

#[tokio::test]
async fn abandoning_a_dispatch_frees_its_slot() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Slow", 100);
    handlers.grant(10);

    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Slow")).await })
    };
    let _ = recv(&mut queue).await;
    assert_eq!(bus.engine.command_bus().in_flight_count(), 1);
    dispatch.abort();
    let _ = dispatch.await;
    assert_eq!(bus.engine.command_bus().in_flight_count(), 0);
}

#[tokio::test]
async fn a_handler_stream_ending_fails_what_was_in_flight_to_it() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Slow", 100);
    handlers.grant(10);

    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Slow")).await })
    };
    let ToCommandHandler::Command(sent) = recv(&mut queue).await;
    handlers.taken(&sent.message_id);
    drop(handlers);

    let result = dispatch.await.unwrap().unwrap();
    assert_eq!(result.error_code.as_deref(), Some("KRONOSDB-4006"));
    // And the handler is gone from the bus.
    let fault = f
        .hub
        .dispatch_command(&bus, command("c2", "Slow"))
        .await
        .unwrap_err();
    assert_eq!(fault.kind, FaultKind::NoHandler);
}

#[tokio::test]
async fn a_newer_stream_takes_over_and_the_older_ones_end_leaves_its_registrations() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, mut old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    let (mut new, mut new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    // The older stream is told to end, and its sender is gone.
    old.cancelled().await;
    assert!(old_queue.recv().await.is_none());
    new.subscribe("Echo", 100);
    new.grant(10);
    // The older stream ending now must not take the newer one's handler.
    drop(old);

    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Echo")).await })
    };
    let ToCommandHandler::Command(delivered) = recv(&mut new_queue).await;
    new.complete(ok_result(&delivered.message_id));
    assert!(dispatch.await.unwrap().unwrap().error_code.is_none());
}

#[tokio::test]
async fn a_takeover_fails_the_commands_still_in_flight_to_the_older_stream() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, mut old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Slow", 100);
    old.grant(10);
    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Slow")).await })
    };
    let ToCommandHandler::Command(sent) = recv(&mut old_queue).await;
    old.taken(&sent.message_id);

    // The client reconnects; the older stream can no longer answer c1.
    let (_new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    let result = tokio::time::timeout(Duration::from_secs(5), dispatch)
        .await
        .expect("the caller is not left to time out")
        .unwrap()
        .unwrap();
    assert_eq!(result.error_code.as_deref(), Some("KRONOSDB-4006"));
    drop(old);
}

#[tokio::test]
async fn a_scatter_gather_query_ends_when_every_handler_is_done() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut h1, mut q1) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    let (mut h2, mut q2) = f.hub.open_query_handlers(Arc::clone(&bus), who("h2"));
    for h in [&mut h1, &mut h2] {
        h.subscribe("Count");
        h.grant(10);
    }

    let mut results = f
        .hub
        .dispatch_query(&bus, query("q1", "Count", -1))
        .await
        .unwrap();
    for (handler, queue, answer) in [(&h1, &mut q1, "one"), (&h2, &mut q2, "two")] {
        let ToQueryHandler::Query(q) = recv(queue).await else {
            panic!("expected a query");
        };
        handler.handled(query_result(&q.message_id, answer));
        handler.done(&q.message_id);
    }
    let mut answers = Vec::new();
    while let Some(result) = results.next().await {
        answers.push(String::from_utf8(result.unwrap().payload.unwrap().data.to_vec()).unwrap());
    }
    answers.sort();
    assert_eq!(answers, vec!["one", "two"]);
}

#[tokio::test]
async fn a_point_to_point_query_goes_to_one_handler() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut h1, mut q1) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    let (mut h2, mut q2) = f.hub.open_query_handlers(Arc::clone(&bus), who("h2"));
    for h in [&mut h1, &mut h2] {
        h.subscribe("Count");
        h.grant(10);
    }
    let _results = f
        .hub
        .dispatch_query(&bus, query("q1", "Count", 1))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let delivered = [q1.try_recv().is_ok(), q2.try_recv().is_ok()];
    assert_eq!(delivered.iter().filter(|d| **d).count(), 1);
}

#[tokio::test]
async fn giving_up_a_query_cancels_the_handlers_still_on_it() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut h1, mut q1) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    h1.subscribe("Slow");
    h1.grant(10);
    let results = f
        .hub
        .dispatch_query(&bus, query("q1", "Slow", -1))
        .await
        .unwrap();
    assert!(matches!(recv(&mut q1).await, ToQueryHandler::Query(_)));
    drop(results);
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::CancelQuery { request_id } if request_id == "q1"
    ));
    assert!(bus.collectors.is_empty());
}

#[tokio::test]
async fn a_handler_that_goes_away_does_not_hold_a_query_open() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut h1, mut q1) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    h1.subscribe("Slow");
    h1.grant(10);
    let mut results = f
        .hub
        .dispatch_query(&bus, query("q1", "Slow", -1))
        .await
        .unwrap();
    let ToQueryHandler::Query(sent) = recv(&mut q1).await else {
        panic!("the query");
    };
    h1.taken(&sent.message_id);
    drop(h1);
    let ended = tokio::time::timeout(Duration::from_secs(1), results.next()).await;
    assert!(
        matches!(ended, Ok(None)),
        "the query ends at once, not at its deadline"
    );
}

fn subscription(id: &str, name: &str) -> SubscriptionQuery {
    SubscriptionQuery {
        subscription_id: id.into(),
        query_name: name.into(),
        timestamp: 0,
        payload: payload("sub"),
        metadata: HashMap::new(),
        client_id: ClientId("subscriber".into()),
        component_name: ComponentName("ui".into()),
        initial_permits: 4,
    }
}

fn update(id: &str, text: &'static str) -> SubscriptionEvent {
    SubscriptionEvent::Update(SubscriptionUpdate {
        subscription_id: id.into(),
        payload: Some(payload(text)),
        metadata: HashMap::new(),
        error_code: None,
        error: None,
        complete: false,
    })
}

#[tokio::test]
async fn a_subscription_delivers_its_initial_result_before_any_update() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Watch");
    handlers.grant(10);

    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let ToQueryHandler::Subscription(asked) = recv(&mut queue).await else {
        panic!("expected a subscription");
    };
    assert_eq!(asked.subscription_id, "s1");
    // The handler sends everything at once; order must hold regardless.
    handlers.subscription_event("s1", update("s1", "u1"));
    handlers.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    handlers.subscription_event("s1", update("s1", "u2"));
    handlers.subscription_event("s1", SubscriptionEvent::Complete);

    let mut seen = Vec::new();
    while let Some(event) = feed.next().await {
        seen.push(match event.unwrap() {
            SubscriptionEvent::Initial(_) => "initial",
            SubscriptionEvent::Update(_) => "update",
            SubscriptionEvent::Complete => "complete",
            SubscriptionEvent::Failed { .. } => "failed",
        });
    }
    // The update sent before the initial result was already queued; the
    // initial result still comes first, and the end comes last.
    assert_eq!(seen.first(), Some(&"initial"));
    assert_eq!(seen.last(), Some(&"complete"));
    assert_eq!(seen.iter().filter(|e| **e == "update").count(), 2);
}

#[tokio::test]
async fn a_subscriber_that_leaves_tells_the_handler_and_credits_reach_it() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Watch");
    handlers.grant(10);
    let feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut queue).await;

    feed.grant(8);
    assert!(matches!(
        recv(&mut queue).await,
        ToQueryHandler::SubscriptionPermits { permits: 8, .. }
    ));
    drop(feed);
    assert!(matches!(
        recv(&mut queue).await,
        ToQueryHandler::CancelSubscription { subscription_id } if subscription_id == "s1"
    ));
    assert!(bus.initials.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_handler_that_dies_ends_its_subscriptions_with_the_loss_code() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Watch");
    handlers.grant(10);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut queue).await;
    // A client gone silent is what removes it from the buses.
    tokio::time::advance(Duration::from_secs(16)).await;
    let (mut session, _client_queue) = f
        .hub
        .open_platform(ClientIdentity {
            client_id: "h1".into(),
            component_name: "svc".into(),
            version: "1".into(),
        })
        .unwrap();
    session.expire();
    drop(session);
    match feed.next().await {
        Some(Ok(SubscriptionEvent::Failed { error_code, .. })) => {
            assert_eq!(error_code, "KRONOSDB-4006");
        }
        other => panic!("expected the loss, got {other:?}"),
    }
    // The handler's own stream was ended by the same event.
    handlers.cancelled().await;
}

#[tokio::test]
async fn a_handler_stream_ending_alone_ends_its_subscriptions_with_the_loss_code() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, mut queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Watch");
    handlers.grant(10);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut queue).await;
    assert_eq!(bus.engine.subscription_stats().len(), 1);

    // No platform stream is involved: the handler's stream alone ends.
    drop(handlers);

    let ended = tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await
        .expect("the subscriber hears that its handler is gone");
    match ended {
        Some(Ok(SubscriptionEvent::Failed { error_code, .. })) => {
            assert_eq!(error_code, "KRONOSDB-4006");
        }
        other => panic!("expected the loss, got {other:?}"),
    }
    assert!(
        bus.engine.subscription_stats().is_empty(),
        "the ended subscription does not linger"
    );
}

#[tokio::test]
async fn a_platform_stream_registers_the_client_and_its_end_removes_it() {
    let f = fixture();
    let identity = ClientIdentity {
        client_id: "svc-1".into(),
        component_name: "orders".into(),
        version: "1.0".into(),
    };
    assert!(
        f.hub
            .register_client(ClientIdentity {
                client_id: String::new(),
                ..identity.clone()
            })
            .is_err()
    );
    let (session, mut queue) = f.hub.open_platform(identity.clone()).unwrap();
    let ToClient::Node(info) = recv(&mut queue).await else {
        panic!("the node comes first");
    };
    assert_eq!(info.node_name, "test-node");
    assert_eq!(info.contexts, vec!["default"]);
    assert!(
        f.hub
            .client_registry
            .is_registered(&ClientId("svc-1".into()))
    );

    session.report(ProcessorReport {
        processor_name: "proj".into(),
        mode: "Tracking".into(),
        running: true,
        error: false,
        streaming: true,
        token_store_identifier: "s".into(),
        segments: vec![],
    });
    assert_eq!(f.hub.processors.list().len(), 1);

    // Instructions reach the connected client, and only it.
    let instruction = ProcessorInstruction {
        instruction_id: "i1".into(),
        action: ProcessorAction::Pause,
        processor_name: "proj".into(),
        segment: 0,
    };
    assert!(f.hub.clients.send_instruction("svc-1", instruction).await);
    assert!(matches!(recv(&mut queue).await, ToClient::Instruction(_)));

    drop(session);
    assert!(
        !f.hub
            .client_registry
            .is_registered(&ClientId("svc-1".into()))
    );
    assert!(f.hub.processors.list().is_empty());
}

#[tokio::test]
async fn a_handler_registration_is_announced_to_connected_clients() {
    let f = fixture();
    let (_session, mut queue) = f
        .hub
        .open_platform(ClientIdentity {
            client_id: "watcher".into(),
            component_name: "ui".into(),
            version: "1".into(),
        })
        .unwrap();
    let _node = recv(&mut queue).await;
    let bus = f.hub.bus("default");
    let (mut handlers, _q) = f.hub.open_command_handlers(bus, who("h1"));
    handlers.subscribe("Echo", 100);
    let ToClient::Topology(change) = recv(&mut queue).await else {
        panic!("expected a topology change");
    };
    assert_eq!(change.event, TopologyEvent::HandlerRegistered);
    assert_eq!(change.message_type, "Echo");
    handlers.unsubscribe("Echo");
    let ToClient::Topology(change) = recv(&mut queue).await else {
        panic!("expected a topology change");
    };
    assert_eq!(change.event, TopologyEvent::HandlerDeregistered);
}

#[tokio::test]
async fn a_takeover_ends_the_subscriptions_the_older_stream_served() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, mut old_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Watch");
    old.grant(10);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut old_queue).await;

    // A newer stream of the same client takes over; the older one ends
    // leaving its cleanup to it.
    let (_new, _new_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    drop(old);

    let ended = tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await
        .expect("the subscriber hears that its handler is gone");
    match ended {
        Some(Ok(SubscriptionEvent::Failed { error_code, .. })) => {
            assert_eq!(error_code, "KRONOSDB-4006");
        }
        other => panic!("expected the loss, got {other:?}"),
    }
    assert!(bus.engine.subscription_stats().is_empty());
}

// ── A client that reopens its streams keeps its handlers ───────────────

type Row = (String, HandlerKind, String, String);

/// The replicated routing table as a test can see it, with writes that can
/// be held so a test decides which one lands last.
#[derive(Default)]
struct FakeTable {
    state: parking_lot::Mutex<FakeState>,
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct FakeState {
    rows: std::collections::BTreeSet<Row>,
    /// Removals wait while this is set.
    hold: bool,
    /// How many removals have arrived at the hold.
    held: usize,
    /// Registrations that fail as the control plane not being there yet.
    failing_registrations: usize,
}

impl FakeTable {
    fn rows(&self) -> std::collections::BTreeSet<Row> {
        self.state.lock().rows.clone()
    }

    fn hold_removals(&self) {
        self.state.lock().hold = true;
    }

    fn release_removals(&self) {
        self.state.lock().hold = false;
        self.changed.notify_waiters();
    }

    /// Resolves once `count` removals are waiting at the hold.
    async fn removals_held(&self, count: usize) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.state.lock().held >= count {
                return;
            }
            changed.await;
        }
    }

    async fn gate(&self) {
        self.state.lock().held += 1;
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.state.lock().hold {
                return;
            }
            changed.await;
        }
    }
}

impl RoutingWrites for FakeTable {
    fn node_id(&self) -> u64 {
        1
    }

    fn register(
        &self,
        registration: HandlerRegistration,
    ) -> peers::BoxFuture<'_, Result<(), kronosdb_eventstore::error::Error>> {
        Box::pin(async move {
            let mut state = self.state.lock();
            if state.failing_registrations > 0 {
                state.failing_registrations -= 1;
                return Err(kronosdb_eventstore::error::Error::Unavailable {
                    message: "no control-plane leader available".into(),
                });
            }
            state.rows.insert((
                registration.bus,
                registration.kind,
                registration.message_type,
                registration.client_id,
            ));
            Ok(())
        })
    }

    fn deregister<'a>(
        &'a self,
        bus: &'a str,
        kind: HandlerKind,
        message_type: &'a str,
        client_id: &'a str,
    ) -> peers::BoxFuture<'a, Result<(), kronosdb_eventstore::error::Error>> {
        Box::pin(async move {
            self.gate().await;
            self.state.lock().rows.remove(&(
                bus.to_string(),
                kind,
                message_type.to_string(),
                client_id.to_string(),
            ));
            Ok(())
        })
    }
}

/// Waits for a handler stream the hub ended.
async fn ended(cancelled: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(5), cancelled)
        .await
        .expect("the stream was ended");
}

fn row(bus: &str, kind: HandlerKind, message_type: &str, client: &str) -> Row {
    (bus.into(), kind, message_type.into(), client.into())
}

/// Waits for the replicated table to hold exactly `expected`, and to go on
/// holding it while the writes still in flight land.
async fn table_settles_to(table: &FakeTable, expected: &[Row]) {
    let expected: std::collections::BTreeSet<Row> = expected.iter().cloned().collect();
    for _ in 0..400 {
        if table.rows() == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(table.rows(), expected, "the routing table did not settle");
}

/// What a bus's engine holds for handlers: (kind, message type, client).
fn local_rows(bus: &Bus) -> std::collections::BTreeSet<(HandlerKind, String, String)> {
    let mut rows = std::collections::BTreeSet::new();
    for (kind, details) in [
        (HandlerKind::Command, bus.engine.command_details()),
        (HandlerKind::Query, bus.engine.query_details()),
    ] {
        for detail in details {
            for handler in detail.handlers {
                rows.insert((kind, detail.name.clone(), handler.client_id));
            }
        }
    }
    rows
}

fn local(kind: HandlerKind, message_type: &str, client: &str) -> (HandlerKind, String, String) {
    (kind, message_type.into(), client.into())
}

fn identity(client: &str) -> ClientIdentity {
    ClientIdentity {
        client_id: client.into(),
        component_name: "svc".into(),
        version: "1".into(),
    }
}

#[tokio::test]
async fn a_platform_stream_the_client_closed_leaves_its_handler_streams_alone() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (session, _platform) = f.hub.open_platform(identity("h1")).unwrap();
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    // The client reopens its handler stream, then its old platform stream
    // is finally processed as closed.
    let (mut new, mut new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    new.subscribe("Echo", 100);
    new.grant(10);
    drop(session);
    drop(old);

    assert!(
        tokio::time::timeout(Duration::from_millis(50), new.cancelled())
            .await
            .is_err(),
        "the new stream is not ended by the old platform stream"
    );
    assert_eq!(
        local_rows(&bus),
        [local(HandlerKind::Command, "Echo", "h1")].into()
    );
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;
    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Echo")).await })
    };
    let ToCommandHandler::Command(delivered) = recv(&mut new_queue).await;
    new.complete(ok_result(&delivered.message_id));
    assert!(dispatch.await.unwrap().unwrap().error_code.is_none());
}

#[tokio::test]
async fn a_platform_stream_ending_before_the_new_streams_open_ends_nothing() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (session, _platform) = f.hub.open_platform(identity("h1")).unwrap();
    let (mut handlers, _queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Echo", 100);
    let (mut queries, _query_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    queries.subscribe("Ask");
    drop(session);

    // Whatever the client did to its platform stream, its handler streams
    // are its own connection's: they end when that connection does.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), handlers.cancelled())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), queries.cancelled())
            .await
            .is_err()
    );
    table_settles_to(
        &f.table,
        &[
            row("default", HandlerKind::Command, "Echo", "h1"),
            row("default", HandlerKind::Query, "Ask", "h1"),
        ],
    )
    .await;
    drop(handlers);
    drop(queries);
    table_settles_to(&f.table, &[]).await;
    assert!(local_rows(&bus).is_empty());
}

#[tokio::test]
async fn an_older_stream_ending_after_the_newer_one_subscribed_keeps_its_rows() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    old.subscribe("Gone", 100);
    let (mut new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    new.subscribe("Echo", 100);
    drop(old);

    // What the replaced stream held and the new one does not is gone; what
    // the new one subscribed stays.
    assert_eq!(
        local_rows(&bus),
        [local(HandlerKind::Command, "Echo", "h1")].into()
    );
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;
}

#[tokio::test]
async fn a_stream_ending_late_does_not_remove_what_a_new_stream_on_the_same_bus_registered() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;

    // The old stream's end writes its removal, which is slow to land.
    f.table.hold_removals();
    drop(old);
    f.table.removals_held(1).await;
    let (mut new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    new.subscribe("Echo", 100);
    tokio::time::sleep(Duration::from_millis(50)).await;
    f.table.release_removals();

    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;
    assert_eq!(
        local_rows(&bus),
        [local(HandlerKind::Command, "Echo", "h1")].into()
    );
}

#[tokio::test]
async fn a_stream_ending_late_does_not_remove_what_a_new_stream_on_another_bus_registered() {
    let f = fixture();
    let (a, b) = (f.hub.bus("a"), f.hub.bus("b"));
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&a), who("h1"));
    old.subscribe("Echo", 100);
    table_settles_to(&f.table, &[row("a", HandlerKind::Command, "Echo", "h1")]).await;

    f.table.hold_removals();
    drop(old);
    f.table.removals_held(1).await;
    let (mut new, _new_queue) = f.hub.open_query_handlers(Arc::clone(&b), who("h1"));
    new.subscribe("Ask");
    // Whatever the hub writes meanwhile, the removal lands last.
    tokio::time::sleep(Duration::from_millis(50)).await;
    f.table.release_removals();

    table_settles_to(&f.table, &[row("b", HandlerKind::Query, "Ask", "h1")]).await;
    assert!(local_rows(&a).is_empty());
    assert_eq!(
        local_rows(&b),
        [local(HandlerKind::Query, "Ask", "h1")].into()
    );
}

#[tokio::test]
async fn a_replaced_stream_cannot_subscribe_anything() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    let (_new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    // A frame of the old stream the server had not read yet.
    old.subscribe("Late", 100);
    old.grant(5);
    drop(old);

    assert!(local_rows(&bus).is_empty());
    table_settles_to(&f.table, &[]).await;
}

#[tokio::test]
async fn a_takeover_starts_the_new_stream_with_nothing_subscribed() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;

    let (_new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    assert!(local_rows(&bus).is_empty());
    table_settles_to(&f.table, &[]).await;
    let fault = f
        .hub
        .dispatch_command(&bus, command("c1", "Echo"))
        .await
        .unwrap_err();
    assert_eq!(fault.kind, FaultKind::NoHandler);
}

#[tokio::test]
async fn a_takeover_does_not_leave_a_query_waiting_on_the_older_stream() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, mut old_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Ask");
    old.grant(10);
    let mut results = f
        .hub
        .dispatch_query(&bus, query("q1", "Ask", 1))
        .await
        .unwrap();
    let ToQueryHandler::Query(sent) = recv(&mut old_queue).await else {
        panic!("the query");
    };
    old.taken(&sent.message_id);

    let (_new, _new_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    let ended = tokio::time::timeout(Duration::from_secs(1), results.next())
        .await
        .expect("the query is not left to wait out its deadline");
    assert!(ended.is_none() || matches!(ended, Some(Err(_))));
}

#[tokio::test(start_paused = true)]
async fn a_client_gone_silent_loses_its_streams_and_every_row() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut session, _platform) = f.hub.open_platform(identity("h1")).unwrap();
    let (mut commands, _commands_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    commands.subscribe("Echo", 100);
    let (mut queries, _queries_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    queries.subscribe("Ask");
    table_settles_to(
        &f.table,
        &[
            row("default", HandlerKind::Command, "Echo", "h1"),
            row("default", HandlerKind::Query, "Ask", "h1"),
        ],
    )
    .await;

    // Silent for longer than the timeout; its platform stream gives up.
    tokio::time::advance(Duration::from_secs(16)).await;
    // A stream opened since is proof of life, and stays.
    let other = f.hub.bus("other");
    let (mut fresh, _fresh_queue) = f.hub.open_command_handlers(Arc::clone(&other), who("h1"));
    fresh.subscribe("Fresh", 100);
    session.expire();
    drop(session);

    ended(commands.cancelled()).await;
    ended(queries.cancelled()).await;
    assert!(local_rows(&bus).is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), fresh.cancelled())
            .await
            .is_err()
    );
    table_settles_to(
        &f.table,
        &[row("other", HandlerKind::Command, "Fresh", "h1")],
    )
    .await;
    drop(commands);
    drop(queries);
    drop(fresh);
    table_settles_to(&f.table, &[]).await;
}

#[tokio::test(start_paused = true)]
async fn the_reaper_ends_the_handler_streams_of_a_client_that_went_silent() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut commands, _queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    commands.subscribe("Echo", 100);
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Echo", "h1")],
    )
    .await;
    tokio::time::advance(Duration::from_secs(16)).await;

    f.hub.forget_client(&ClientId("h1".into()));

    ended(commands.cancelled()).await;
    assert!(local_rows(&bus).is_empty());
    table_settles_to(&f.table, &[]).await;
}

#[tokio::test]
async fn a_command_its_handlers_stream_ended_before_taking_is_not_a_lost_handler() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, _queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Echo", 100);
    handlers.grant(10);
    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Echo")).await })
    };
    // The command is in the stream's queue; the stream ends without taking it.
    while bus.engine.command_bus().in_flight_count() == 0 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    drop(handlers);

    // Nothing saw it: the caller is told there is no handler, which it can
    // try again, not that a handler disconnected while answering.
    let fault = dispatch.await.unwrap().unwrap_err();
    assert_eq!(fault.kind, FaultKind::NoHandler);
}

#[tokio::test]
async fn a_command_a_replaced_stream_never_took_is_not_a_lost_handler() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut old, _old_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    old.subscribe("Echo", 100);
    old.grant(10);
    let dispatch = {
        let hub = Arc::clone(&f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move { hub.dispatch_command(&bus, command("c1", "Echo")).await })
    };
    while bus.engine.command_bus().in_flight_count() == 0 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    let (_new, _new_queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));

    let fault = dispatch.await.unwrap().unwrap_err();
    assert_eq!(fault.kind, FaultKind::NoHandler);
}

#[tokio::test]
async fn a_query_its_handlers_stream_ended_before_taking_is_not_an_empty_answer() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (mut handlers, _queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Ask");
    handlers.grant(10);
    let mut results = f
        .hub
        .dispatch_query(&bus, query("q1", "Ask", 1))
        .await
        .unwrap();
    drop(handlers);

    match tokio::time::timeout(Duration::from_secs(1), results.next()).await {
        Ok(Some(Err(fault))) => assert_eq!(fault.kind, FaultKind::NoHandler),
        other => panic!("expected no handler, got {other:?}"),
    }
}

#[tokio::test]
async fn a_registration_the_control_plane_cannot_take_yet_is_written_when_it_can() {
    let f = fixture();
    let bus = f.hub.bus("default");
    f.table.state.lock().failing_registrations = 2;
    let (mut handlers, _queue) = f.hub.open_command_handlers(Arc::clone(&bus), who("h1"));
    handlers.subscribe("Echo", 100);
    handlers.subscribe("Other", 100);

    table_settles_to(
        &f.table,
        &[
            row("default", HandlerKind::Command, "Echo", "h1"),
            row("default", HandlerKind::Command, "Other", "h1"),
        ],
    )
    .await;
    handlers.unsubscribe("Echo");
    table_settles_to(
        &f.table,
        &[row("default", HandlerKind::Command, "Other", "h1")],
    )
    .await;
}

// ── Every handler of a query holds its subscriptions ───────────────────

/// A query handler stream of `id` that handles "Watch". `joins` is what a
/// connection granted the feature says.
fn watch_handler(
    f: &Fixture,
    bus: &Arc<Bus>,
    id: &str,
    joins: bool,
) -> (
    handlers::QueryHandlers,
    tokio::sync::mpsc::Receiver<ToQueryHandler>,
) {
    let (mut handlers, queue) = f.hub.open_query_handlers(Arc::clone(bus), who(id));
    if joins {
        handlers.joins_subscriptions();
    }
    assert!(handlers.subscribe("Watch").is_empty());
    handlers.grant(10);
    (handlers, queue)
}

fn nothing_for<T>(queue: &mut tokio::sync::mpsc::Receiver<T>) -> bool {
    queue.try_recv().is_err()
}

async fn next_event(feed: &mut SubscriptionFeed) -> SubscriptionEvent {
    tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await
        .expect("an event in time")
        .expect("an open subscription")
        .expect("no fault")
}

fn text_of(event: &SubscriptionEvent) -> String {
    match event {
        SubscriptionEvent::Update(update) => {
            String::from_utf8_lossy(&update.payload.as_ref().unwrap().data).to_string()
        }
        other => panic!("expected an update, got {other:?}"),
    }
}

#[tokio::test]
async fn every_handler_of_the_query_holds_a_subscription_and_may_send_it_updates() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();

    // One is asked for the initial result, the other only told.
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::Subscription(asked) if asked.subscription_id == "s1"
    ));
    assert!(matches!(
        recv(&mut q2).await,
        ToQueryHandler::JoinSubscription(told) if told.subscription_id == "s1"
    ));
    // Being told costs no permit: there is nothing to answer.
    let stats = bus.engine.subscription_stats();
    assert_eq!(stats[0].handler_client_id, ClientId("h1".into()));
    assert_eq!(stats[0].handler_client_ids.len(), 2);

    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    h2.subscription_event("s1", update("s1", "from h2"));
    h1.subscription_event("s1", update("s1", "from h1"));
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Initial(_)
    ));
    assert_eq!(text_of(&next_event(&mut feed).await), "from h2");
    assert_eq!(text_of(&next_event(&mut feed).await), "from h1");

    // Both hear of the subscriber's permits.
    feed.grant(3);
    for queue in [&mut q1, &mut q2] {
        assert!(matches!(
            recv(queue).await,
            ToQueryHandler::SubscriptionPermits { permits: 3, .. }
        ));
    }

    // Either may end it, and the other is told to stop.
    h2.subscription_event("s1", SubscriptionEvent::Complete);
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Complete
    ));
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::CancelSubscription { subscription_id } if subscription_id == "s1"
    ));
    assert!(nothing_for(&mut q2), "the one that ended it knows");
    assert!(bus.engine.subscription_stats().is_empty());
    assert!(bus.homes.is_empty() && bus.initials.is_empty());
}

#[tokio::test]
async fn a_handler_stream_that_did_not_ask_is_not_given_subscriptions_to_hold() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (_h1, mut q1) = watch_handler(&f, &bus, "h1", false);
    let (_h2, mut q2) = watch_handler(&f, &bus, "h2", false);
    let _feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::Subscription(_)
    ));
    // A client that does not know the frame would take it for a violation.
    assert!(nothing_for(&mut q2));
    assert_eq!(
        bus.engine.subscription_stats()[0].handler_client_ids,
        vec![ClientId("h1".into())]
    );
}

#[tokio::test]
async fn an_update_sent_before_the_initial_result_waits_for_it() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (h2, _q2) = watch_handler(&f, &bus, "h2", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;

    // The other handler is faster than the one working on the initial result.
    h2.subscription_event("s1", update("s1", "early"));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), feed.next())
            .await
            .is_err(),
        "an update ahead of the initial result would be lost to the older state it brings"
    );
    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Initial(_)
    ));
    assert_eq!(text_of(&next_event(&mut feed).await), "early");
}

#[tokio::test]
async fn a_handler_that_starts_later_holds_the_subscriptions_that_are_open() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;
    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    let _ = next_event(&mut feed).await;

    // Another instance of the application starts.
    let (mut late, _late_queue) = f.hub.open_query_handlers(Arc::clone(&bus), who("h2"));
    late.joins_subscriptions();
    assert!(late.subscribe("Other").is_empty());
    let open = late.subscribe("Watch");
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].subscription_id, "s1");
    assert!(late.subscribe("Watch").is_empty(), "told once");

    late.subscription_event("s1", update("s1", "from the late one"));
    assert_eq!(text_of(&next_event(&mut feed).await), "from the late one");
}

#[tokio::test]
async fn a_subscription_outlives_the_handler_that_answered_it() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;
    let _ = recv(&mut q2).await;
    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    let _ = next_event(&mut feed).await;

    // The instance that answered goes; the other still holds it.
    drop(h1);
    h2.subscription_event("s1", update("s1", "still here"));
    assert_eq!(text_of(&next_event(&mut feed).await), "still here");
    assert!(nothing_for(&mut q2));

    // The last one goes: nobody can send an update any more.
    drop(h2);
    match next_event(&mut feed).await {
        SubscriptionEvent::Failed { error_code, .. } => assert_eq!(error_code, "KRONOSDB-4006"),
        other => panic!("expected the loss, got {other:?}"),
    }
    assert!(bus.engine.subscription_stats().is_empty());
}

#[tokio::test]
async fn losing_the_handler_that_owes_the_initial_result_ends_the_subscription() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (_h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;
    let _ = recv(&mut q2).await;

    drop(h1);
    match next_event(&mut feed).await {
        SubscriptionEvent::Failed { error_code, .. } => assert_eq!(error_code, "KRONOSDB-4006"),
        other => panic!("expected the loss, got {other:?}"),
    }
    // The other handler holds nothing it could only send into the void.
    assert!(matches!(
        recv(&mut q2).await,
        ToQueryHandler::CancelSubscription { subscription_id } if subscription_id == "s1"
    ));
}

#[tokio::test]
async fn a_subscriber_that_leaves_tells_every_handler_that_held_its_subscription() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (_h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (_h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;
    let _ = recv(&mut q2).await;
    drop(feed);
    for queue in [&mut q1, &mut q2] {
        assert!(matches!(
            recv(queue).await,
            ToQueryHandler::CancelSubscription { subscription_id } if subscription_id == "s1"
        ));
    }
}

#[tokio::test]
async fn a_handler_that_stops_handling_the_query_no_longer_holds_its_subscriptions() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (mut h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let mut feed = f
        .hub
        .open_subscription(&bus, subscription("s1", "Watch"))
        .await
        .unwrap();
    let _ = recv(&mut q1).await;
    let _ = recv(&mut q2).await;
    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    let _ = next_event(&mut feed).await;

    h2.unsubscribe("Watch");
    assert!(matches!(
        recv(&mut q2).await,
        ToQueryHandler::CancelSubscription { subscription_id } if subscription_id == "s1"
    ));
    assert_eq!(
        bus.engine.subscription_stats()[0].handler_client_ids,
        vec![ClientId("h1".into())]
    );
}

// ── Subscriptions held by handlers of other nodes ──────────────────────

/// What a node was asked to hold, with the test's end of the relay.
struct AskedNode {
    node: u64,
    answering: Option<String>,
    events: tokio::sync::mpsc::Sender<Result<SubscriptionEvent, Fault>>,
    permits: tokio::sync::mpsc::UnboundedReceiver<u64>,
}

/// Other nodes as a test drives them: every node asked to hold a
/// subscription arrives on `asked`, except those in `refusing`, which say
/// none of their handlers holds it.
struct FakePeers {
    asked: tokio::sync::mpsc::UnboundedSender<AskedNode>,
    refusing: parking_lot::Mutex<Vec<u64>>,
    refused: std::sync::atomic::AtomicUsize,
}

impl Peers for FakePeers {
    fn forward_command<'a>(
        &'a self,
        node: u64,
        _bus: &'a str,
        _target_client_id: String,
        _command: Command,
        _timeout: Duration,
    ) -> BoxFuture<'a, Result<CommandResult, Fault>> {
        Box::pin(async move { Err(Fault::unavailable(format!("no route to node {node}"))) })
    }

    fn forward_query<'a>(
        &'a self,
        _leg: QueryLeg<'a>,
        _sink: tokio::sync::mpsc::Sender<Result<QueryResult, Fault>>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn join_subscription<'a>(
        &'a self,
        node: u64,
        _bus: &'a str,
        answering: Option<String>,
        _subscription: SubscriptionQuery,
    ) -> BoxFuture<'a, Result<RemoteFeed, Fault>> {
        Box::pin(async move {
            if self.refusing.lock().contains(&node) {
                self.refused
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(Fault::new(FaultKind::NoHandler, "no handler holds it"));
            }
            let (events_tx, events) = tokio::sync::mpsc::channel(16);
            let (permits, permits_rx) = tokio::sync::mpsc::unbounded_channel();
            let _ = self.asked.send(AskedNode {
                node,
                answering,
                events: events_tx,
                permits: permits_rx,
            });
            Ok(RemoteFeed { events, permits })
        })
    }
}

struct Cluster {
    f: Fixture,
    peers: Arc<FakePeers>,
    asked: tokio::sync::mpsc::UnboundedReceiver<AskedNode>,
}

fn cluster() -> Cluster {
    let (asked_tx, asked) = tokio::sync::mpsc::unbounded_channel();
    let peers = Arc::new(FakePeers {
        asked: asked_tx,
        refusing: parking_lot::Mutex::new(Vec::new()),
        refused: std::sync::atomic::AtomicUsize::new(0),
    });
    Cluster {
        f: fixture_among(Duration::from_secs(5), peers.clone()),
        peers,
        asked,
    }
}

impl Cluster {
    /// A handler of "Watch" connected to `node`, as the replicated table
    /// says it.
    fn handler_on(&self, node: u64, client: &str) {
        self.f.routing.apply_register(HandlerRegistration {
            bus: "default".into(),
            kind: HandlerKind::Query,
            message_type: "Watch".into(),
            client_id: client.into(),
            node_id: node,
            load_factor: 100,
        });
    }

    async fn asked(&mut self) -> AskedNode {
        tokio::time::timeout(Duration::from_secs(10), self.asked.recv())
            .await
            .expect("a node is asked in time")
            .unwrap()
    }
}

#[tokio::test]
async fn the_handlers_of_other_nodes_hold_a_subscription_too() {
    let mut c = cluster();
    let bus = c.f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&c.f, &bus, "h1", true);
    c.handler_on(1, "h1");
    c.handler_on(2, "r1");
    c.handler_on(2, "r2");
    let mut feed =
        c.f.hub
            .open_subscription(&bus, subscription("s1", "Watch"))
            .await
            .unwrap();
    // A handler here answers; the other node is asked once, for all of its
    // handlers, to hold it.
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::Subscription(_)
    ));
    let mut node = c.asked().await;
    assert_eq!((node.node, node.answering.clone()), (2, None));

    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    node.events
        .send(Ok(update("s1", "from node 2")))
        .await
        .unwrap();
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Initial(_)
    ));
    assert_eq!(text_of(&next_event(&mut feed).await), "from node 2");

    // The subscriber's permits go there as well.
    feed.grant(7);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), node.permits.recv())
            .await
            .unwrap(),
        Some(7)
    );

    // A handler there ends it: the handler here is told to stop.
    node.events
        .send(Ok(SubscriptionEvent::Complete))
        .await
        .unwrap();
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Complete
    ));
    loop {
        if let ToQueryHandler::CancelSubscription { subscription_id } = recv(&mut q1).await {
            assert_eq!(subscription_id, "s1");
            break;
        }
    }
    assert!(bus.homes.is_empty());
}

#[tokio::test]
async fn a_subscription_nothing_here_handles_is_answered_on_another_node() {
    let mut c = cluster();
    let bus = c.f.hub.bus("default");
    c.handler_on(2, "r1");
    c.handler_on(3, "r3");
    let opening = {
        let hub = Arc::clone(&c.f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move {
            hub.open_subscription(&bus, subscription("s1", "Watch"))
                .await
        })
    };
    let first = c.asked().await;
    let second = c.asked().await;
    let mut feed = opening.await.unwrap().unwrap();
    // One node's handler answers, the other node's handlers only hold it.
    let (answering, holding) = if first.answering.is_some() {
        (first, second)
    } else {
        (second, first)
    };
    assert!(answering.answering.is_some() && holding.answering.is_none());
    assert_ne!(answering.node, holding.node);

    holding
        .events
        .send(Ok(update("s1", "early")))
        .await
        .unwrap();
    answering
        .events
        .send(Ok(SubscriptionEvent::Initial(query_result(
            "s1", "initial",
        ))))
        .await
        .unwrap();
    assert!(matches!(
        next_event(&mut feed).await,
        SubscriptionEvent::Initial(_)
    ));
    assert_eq!(text_of(&next_event(&mut feed).await), "early");

    // The node that answered goes; the other still holds it.
    drop(answering);
    holding
        .events
        .send(Ok(update("s1", "later")))
        .await
        .unwrap();
    assert_eq!(text_of(&next_event(&mut feed).await), "later");

    // Nobody holds it any more.
    drop(holding);
    match next_event(&mut feed).await {
        SubscriptionEvent::Failed { error_code, .. } => assert_eq!(error_code, "KRONOSDB-4006"),
        other => panic!("expected the loss, got {other:?}"),
    }
}

#[tokio::test]
async fn losing_the_node_that_owes_the_initial_result_ends_the_subscription() {
    let mut c = cluster();
    let bus = c.f.hub.bus("default");
    c.handler_on(2, "r1");
    let opening = {
        let hub = Arc::clone(&c.f.hub);
        let bus = Arc::clone(&bus);
        tokio::spawn(async move {
            hub.open_subscription(&bus, subscription("s1", "Watch"))
                .await
        })
    };
    let answering = c.asked().await;
    let mut feed = opening.await.unwrap().unwrap();
    answering
        .events
        .send(Err(Fault::unavailable("the node is gone")))
        .await
        .unwrap();
    match next_event(&mut feed).await {
        SubscriptionEvent::Failed { error_code, .. } => assert_eq!(error_code, "KRONOSDB-4006"),
        other => panic!("expected the loss, got {other:?}"),
    }
}

#[tokio::test]
async fn a_node_that_gets_a_handler_later_is_asked_to_hold_what_is_open() {
    let mut c = cluster();
    let bus = c.f.hub.bus("default");
    let (_h1, mut q1) = watch_handler(&c.f, &bus, "h1", true);
    c.handler_on(1, "h1");
    let _feed =
        c.f.hub
            .open_subscription(&bus, subscription("s1", "Watch"))
            .await
            .unwrap();
    let _ = recv(&mut q1).await;
    assert!(c.asked.try_recv().is_err(), "nobody else handles it yet");

    // An instance connects to another node.
    c.handler_on(3, "r3");
    let node = c.asked().await;
    assert_eq!((node.node, node.answering.clone()), (3, None));
}

#[tokio::test(start_paused = true)]
async fn a_node_that_was_lost_is_asked_again_and_one_that_refused_only_when_handlers_change() {
    let mut c = cluster();
    let bus = c.f.hub.bus("default");
    let (_h1, mut q1) = watch_handler(&c.f, &bus, "h1", true);
    c.handler_on(1, "h1");
    c.handler_on(2, "r1");
    c.handler_on(3, "old");
    // Node 3's handlers are of a client that holds no subscriptions it is
    // not asked to answer.
    c.peers.refusing.lock().push(3);
    let mut feed =
        c.f.hub
            .open_subscription(&bus, subscription("s1", "Watch"))
            .await
            .unwrap();
    let _ = recv(&mut q1).await;
    let node = c.asked().await;
    assert_eq!(node.node, 2);

    // The connection to node 2 breaks. The subscription goes on with the
    // handler here, and node 2 is asked again.
    node.events
        .send(Err(Fault::unavailable("connection reset")))
        .await
        .unwrap();
    let again = c.asked().await;
    assert_eq!(again.node, 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), feed.next())
            .await
            .is_err(),
        "the subscription is still open"
    );
    // Node 3 said no once, and is not asked on every round.
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(
        c.peers.refused.load(std::sync::atomic::Ordering::Relaxed),
        1
    );

    // Its handlers change: it may hold the subscription now.
    c.peers.refusing.lock().clear();
    c.handler_on(3, "new");
    let node = c.asked().await;
    assert_eq!(node.node, 3);
}

// ── This node's share of another node's subscription ───────────────────

#[tokio::test]
async fn a_share_of_another_nodes_subscription_is_held_by_the_handlers_here() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", true);
    let (_old, mut old_queue) = watch_handler(&f, &bus, "old", false);
    let mut share = f
        .hub
        .open_subscription_share(&bus, None, subscription("s1", "Watch"))
        .await
        .unwrap();
    // Nobody here answers: the handlers that take it are only told.
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::JoinSubscription(_)
    ));
    assert!(nothing_for(&mut old_queue));

    h1.subscription_event("s1", update("s1", "from here"));
    assert_eq!(text_of(&next_event(&mut share).await), "from here");

    // The last handler here goes. The subscription may live on elsewhere,
    // so this is a fault for the node that owns it, not its end.
    drop(h1);
    match tokio::time::timeout(Duration::from_secs(5), share.next())
        .await
        .unwrap()
    {
        Some(Err(fault)) => assert_eq!(fault.kind, FaultKind::NoHandler),
        other => panic!("expected a fault, got {other:?}"),
    }
    assert!(share.next().await.is_none());
}

#[tokio::test]
async fn a_share_no_handler_here_can_hold_is_refused() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (_old, _old_queue) = watch_handler(&f, &bus, "old", false);
    let fault = f
        .hub
        .open_subscription_share(&bus, None, subscription("s1", "Watch"))
        .await
        .err()
        .expect("nobody here holds it");
    assert_eq!(fault.kind, FaultKind::NoHandler);
    assert!(bus.engine.subscription_stats().is_empty());
}

#[tokio::test]
async fn a_share_can_name_the_handler_that_answers() {
    let f = fixture();
    let bus = f.hub.bus("default");
    let (h1, mut q1) = watch_handler(&f, &bus, "h1", false);
    let (_h2, mut q2) = watch_handler(&f, &bus, "h2", true);
    let mut share = f
        .hub
        .open_subscription_share(
            &bus,
            Some(ClientId("h1".into())),
            subscription("s1", "Watch"),
        )
        .await
        .unwrap();
    assert!(matches!(
        recv(&mut q1).await,
        ToQueryHandler::Subscription(_)
    ));
    assert!(matches!(
        recv(&mut q2).await,
        ToQueryHandler::JoinSubscription(_)
    ));
    h1.subscription_event(
        "s1",
        SubscriptionEvent::Initial(query_result("s1", "initial")),
    );
    assert!(matches!(
        next_event(&mut share).await,
        SubscriptionEvent::Initial(_)
    ));
}
