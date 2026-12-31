use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::api::{
    CommandDispatcher, DispatchFuture, MessagingPlatform, QueryDispatchFuture, QueryDispatcher,
    SubscriptionQueryDispatcher,
};
use crate::command::{
    Command, CommandBus, CommandBusConfig, CommandError, CommandResult, PendingCommand,
};
use crate::handler::MessageTypeDetail;
use crate::query::{PendingQuery, Query, QueryBus, QueryError};
use crate::subscription::{
    Answer, Ended, Granted, Left, SubscriptionError, SubscriptionInfo, SubscriptionQuery,
    SubscriptionRegistry, SubscriptionUpdate, WhenUnheld,
};
use crate::types::{ClientId, ComponentName};

/// The messaging platform engine.
///
/// Combines the command bus, query bus, and subscription registry
/// into a single concrete implementation of `MessagingPlatform`.
pub struct MessagingEngine {
    command_bus: CommandBus,
    query_bus: QueryBus,
    subscriptions: SubscriptionRegistry,
}

impl Default for MessagingEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl MessagingEngine {
    pub fn new() -> Self {
        Self::with_permit_wait(true)
    }

    /// Creates an engine with an explicit permit-wait policy for its
    /// command and query buses (`false` = fail fast when handlers are
    /// saturated).
    pub fn with_permit_wait(permit_wait: bool) -> Self {
        let query_bus = QueryBus::with_permit_wait(permit_wait);
        let subscriptions = SubscriptionRegistry::with_shared_handlers(query_bus.shared_handlers());
        let command_config = CommandBusConfig {
            permit_wait,
            ..CommandBusConfig::default()
        };
        Self {
            command_bus: CommandBus::with_config(command_config),
            query_bus,
            subscriptions,
        }
    }

    /// The command bus, for callers that dispatch without the trait's boxed
    /// futures.
    pub fn command_bus(&self) -> &CommandBus {
        &self.command_bus
    }

    /// The query bus, likewise.
    pub fn query_bus(&self) -> &QueryBus {
        &self.query_bus
    }

    /// Returns detailed command handler info + dispatch metrics per command type.
    pub fn command_details(&self) -> Vec<MessageTypeDetail> {
        self.command_bus.handler_details()
    }

    /// Returns detailed query handler info + dispatch metrics per query type.
    pub fn query_details(&self) -> Vec<MessageTypeDetail> {
        self.query_bus.handler_details()
    }

    /// Returns details of all active subscription queries.
    pub fn subscription_stats(&self) -> Vec<SubscriptionInfo> {
        self.subscriptions.list_active()
    }
}

impl CommandDispatcher for MessagingEngine {
    fn subscribe_command(
        &self,
        command_name: String,
        client_id: ClientId,
        component_name: ComponentName,
        load_factor: i32,
    ) {
        self.command_bus
            .subscribe(command_name, client_id, component_name, load_factor);
    }

    fn unsubscribe_command(&self, command_name: &str, client_id: &ClientId) {
        self.command_bus.unsubscribe(command_name, client_id);
    }

    fn remove_command_client(&self, client_id: &ClientId) -> Vec<String> {
        self.command_bus.remove_client(client_id)
    }

    fn grant_command_permits(&self, client_id: &ClientId, permits: i64) {
        self.command_bus.grant_permits(client_id, permits);
    }

    fn dispatch_command(
        &self,
        command: Command,
    ) -> Result<(PendingCommand, oneshot::Receiver<CommandResult>), CommandError> {
        self.command_bus.dispatch(command)
    }

    fn dispatch_command_wait(&self, command: Command, max_wait: Duration) -> DispatchFuture<'_> {
        Box::pin(self.command_bus.dispatch_wait(command, max_wait))
    }

    fn dispatch_command_to_wait(
        &self,
        command: Command,
        target: ClientId,
        max_wait: Duration,
    ) -> DispatchFuture<'_> {
        Box::pin(async move {
            self.command_bus
                .dispatch_to_wait(command, &target, max_wait)
                .await
        })
    }

    fn complete_command(&self, request_id: &str, result: CommandResult) {
        self.command_bus.complete(request_id, result);
    }

    fn cancel_in_flight_command(&self, message_id: &str) {
        self.command_bus.cancel_in_flight(message_id);
    }

    fn sweep_command_timeouts(&self, timeout: Duration) -> Vec<String> {
        self.command_bus.sweep_timeouts(timeout)
    }
}

impl QueryDispatcher for MessagingEngine {
    fn subscribe_query(
        &self,
        query_name: String,
        client_id: ClientId,
        component_name: ComponentName,
    ) {
        self.query_bus
            .subscribe(query_name, client_id, component_name);
    }

    fn unsubscribe_query(&self, query_name: &str, client_id: &ClientId) {
        self.query_bus.unsubscribe(query_name, client_id);
    }

    fn remove_query_client(&self, client_id: &ClientId) {
        self.query_bus.remove_client(client_id);
    }

    fn grant_query_permits(&self, client_id: &ClientId, permits: i64) {
        self.query_bus.grant_permits(client_id, permits);
    }

    fn dispatch_query(&self, query: Query) -> Result<PendingQuery, QueryError> {
        self.query_bus.dispatch(query)
    }

    fn dispatch_query_to(
        &self,
        query: Query,
        targets: &[ClientId],
    ) -> Result<PendingQuery, QueryError> {
        self.query_bus.dispatch_to(query, targets)
    }

    fn dispatch_query_wait(&self, query: Query, max_wait: Duration) -> QueryDispatchFuture<'_> {
        Box::pin(self.query_bus.dispatch_wait(query, max_wait))
    }

    fn dispatch_query_to_wait(
        &self,
        query: Query,
        targets: Vec<ClientId>,
        max_wait: Duration,
    ) -> QueryDispatchFuture<'_> {
        Box::pin(async move {
            self.query_bus
                .dispatch_to_wait(query, &targets, max_wait)
                .await
        })
    }
}

impl SubscriptionQueryDispatcher for MessagingEngine {
    fn subscribe(
        &self,
        query: SubscriptionQuery,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        self.subscriptions.open(query)
    }

    fn subscribe_to(
        &self,
        query: SubscriptionQuery,
        target: &ClientId,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        self.subscriptions.open_to(query, target)
    }

    fn subscribe_with(
        &self,
        query: SubscriptionQuery,
        answer: Answer<'_>,
        when_unheld: WhenUnheld,
    ) -> Result<(PendingQuery, mpsc::Receiver<SubscriptionUpdate>), SubscriptionError> {
        self.subscriptions.open_with(query, answer, when_unheld)
    }

    fn join_subscription(&self, subscription_id: &str, handler: &ClientId) -> bool {
        self.subscriptions.join(subscription_id, handler)
    }

    fn join_subscriptions(
        &self,
        query_name: &str,
        handler: &ClientId,
    ) -> Vec<Arc<SubscriptionQuery>> {
        self.subscriptions.join_all(query_name, handler)
    }

    fn subscription_answered(&self, subscription_id: &str) {
        self.subscriptions.initial_answered(subscription_id);
    }

    fn send_update(&self, subscription_id: &str, update: SubscriptionUpdate) -> Option<Ended> {
        self.subscriptions.send_update(subscription_id, update)
    }

    fn grant_subscription_permits(&self, subscription_id: &str, permits: i64) -> Granted {
        self.subscriptions.grant_permits(subscription_id, permits)
    }

    fn complete_subscription(&self, subscription_id: &str) {
        self.subscriptions.complete(subscription_id);
    }

    fn cancel_subscription(&self, subscription_id: &str) -> Vec<ClientId> {
        self.subscriptions.cancel(subscription_id)
    }

    fn subscription_handler_left(&self, handler: &ClientId, query_name: Option<&str>) -> Left {
        self.subscriptions.handler_left(handler, query_name)
    }
}

impl MessagingEngine {
    /// Like [`remove_command_client`](CommandDispatcher::remove_command_client),
    /// telling the commands the handler's stream never took apart: the ids of
    /// those it had been sent, and of the rest.
    pub fn remove_command_client_as(&self, client_id: &ClientId) -> (Vec<String>, Vec<String>) {
        self.command_bus.remove_client_as(client_id)
    }

    /// Removes the subscription queries `client_id` opened as a subscriber,
    /// leaving every handler registration it holds as it is. Returns them
    /// with the handlers that held each.
    pub fn remove_subscriber(&self, client_id: &ClientId) -> Vec<Ended> {
        self.subscriptions.remove_subscriber(client_id)
    }

    /// Handlers on another node hold the subscription too. False when the
    /// subscription is over.
    pub fn subscription_joined_remotely(&self, subscription_id: &str) -> bool {
        self.subscriptions.remote_joined(subscription_id)
    }

    /// The handlers on another node no longer hold the subscription;
    /// `answering` when one of them was asked for its initial result.
    /// Returns the subscription if that ended it.
    pub fn subscription_left_remotely(
        &self,
        subscription_id: &str,
        answering: bool,
    ) -> Option<Ended> {
        self.subscriptions.remote_left(subscription_id, answering)
    }

    /// Whether no handler, here or elsewhere, holds the subscription.
    pub fn subscription_unheld(&self, subscription_id: &str) -> bool {
        self.subscriptions.is_unheld(subscription_id)
    }
}

impl MessagingPlatform for MessagingEngine {
    fn remove_client(&self, client_id: &ClientId) -> Vec<String> {
        let cancelled = self.command_bus.remove_client(client_id);
        self.query_bus.remove_client(client_id);
        self.subscriptions.remove_client(client_id);
        cancelled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Payload;

    fn client(id: &str) -> ClientId {
        ClientId(id.to_string())
    }

    fn component(name: &str) -> ComponentName {
        ComponentName(name.to_string())
    }

    #[test]
    fn messaging_engine_dispatches_commands() {
        let engine = MessagingEngine::new();

        engine.subscribe_command(
            "CreateOrder".into(),
            client("handler-1"),
            component("order-service"),
            100,
        );
        engine.grant_command_permits(&client("handler-1"), 10);

        let cmd = Command {
            message_id: "cmd-1".into(),
            name: "CreateOrder".into(),
            timestamp: 0,
            payload: Payload {
                payload_type: "CreateOrder".into(),
                revision: "1".into(),
                data: bytes::Bytes::new(),
            },
            metadata: std::collections::HashMap::new(),
            processing_instructions: vec![],
            routing_key: None,
            client_id: client("dispatcher"),
            component_name: component("test"),
        };

        let result = engine.dispatch_command(cmd);
        assert!(result.is_ok());
    }

    #[test]
    fn messaging_engine_dispatches_queries() {
        let engine = MessagingEngine::new();

        engine.subscribe_query(
            "GetOrders".into(),
            client("handler-1"),
            component("order-service"),
        );
        engine.grant_query_permits(&client("handler-1"), 10);

        let query = Query {
            message_id: "q-1".into(),
            name: "GetOrders".into(),
            timestamp: 0,
            payload: Payload {
                payload_type: "GetOrders".into(),
                revision: "1".into(),
                data: bytes::Bytes::new(),
            },
            metadata: std::collections::HashMap::new(),
            processing_instructions: vec![],
            client_id: client("dispatcher"),
            component_name: component("test"),
            expected_results: -1,
        };

        let result = engine.dispatch_query(query);
        assert!(result.is_ok());
    }

    #[test]
    fn remove_client_cleans_up_everything() {
        let engine = MessagingEngine::new();

        engine.subscribe_command(
            "CreateOrder".into(),
            client("node-1"),
            component("order-service"),
            100,
        );
        engine.subscribe_query(
            "GetOrders".into(),
            client("node-1"),
            component("order-service"),
        );

        engine.remove_client(&client("node-1"));

        let cmd = Command {
            message_id: "cmd-1".into(),
            name: "CreateOrder".into(),
            timestamp: 0,
            payload: Payload {
                payload_type: "CreateOrder".into(),
                revision: "1".into(),
                data: bytes::Bytes::new(),
            },
            metadata: std::collections::HashMap::new(),
            processing_instructions: vec![],
            routing_key: None,
            client_id: client("dispatcher"),
            component_name: component("test"),
        };
        assert!(matches!(
            engine.dispatch_command(cmd),
            Err(CommandError::NoHandlerAvailable { .. })
        ));

        let query = Query {
            message_id: "q-1".into(),
            name: "GetOrders".into(),
            timestamp: 0,
            payload: Payload {
                payload_type: "GetOrders".into(),
                revision: "1".into(),
                data: bytes::Bytes::new(),
            },
            metadata: std::collections::HashMap::new(),
            processing_instructions: vec![],
            client_id: client("dispatcher"),
            component_name: component("test"),
            expected_results: 1,
        };
        assert!(matches!(
            engine.dispatch_query(query),
            Err(QueryError::NoHandlerAvailable { .. })
        ));
    }
}
