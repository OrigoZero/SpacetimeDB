use once_cell::sync::Lazy;
use prometheus::{HistogramVec, IntCounterVec};
use spacetimedb_client_api_messages::websocket::v2 as ws;
use spacetimedb_metrics::metrics_group;

metrics_group!(
    pub struct ClientMetrics {
        #[name = spacetime_client_received_total]
        #[help = "The cumulative number of received websocket messages"]
        #[labels(db: Box<str>)]
        pub websocket_received: IntCounterVec,

        #[name = spacetime_client_received_msg_size]
        #[help = "The size of received websocket messages"]
        #[labels(db: Box<str>)]
        pub websocket_received_msg_size: HistogramVec,

        #[name = spacetime_client_received_by_kind_total]
        #[help = "The cumulative number of received websocket messages, by kind"]
        #[labels(db: Box<str>, kind: str)]
        pub websocket_received_by_kind: IntCounterVec,

        #[name = spacetime_client_received_bytes_by_kind_total]
        #[help = "The cumulative bytes of received websocket messages, by kind, as they arrived on the socket"]
        #[labels(db: Box<str>, kind: str)]
        pub websocket_received_bytes_by_kind: IntCounterVec,

        #[name = spacetime_client_sent_by_kind_total]
        #[help = "The cumulative number of sent websocket messages, by kind"]
        #[labels(db: Box<str>, kind: str)]
        pub websocket_sent_by_kind: IntCounterVec,

        #[name = spacetime_client_sent_bytes_by_kind_total]
        #[help = "The cumulative bytes of sent websocket messages, by kind, as they were handed to the socket"]
        #[labels(db: Box<str>, kind: str)]
        pub websocket_sent_bytes_by_kind: IntCounterVec,
    }
);

pub static CLIENT_METRICS: Lazy<ClientMetrics> = Lazy::new(ClientMetrics::new);

/// Every kind a sent websocket message is counted under in
/// [`ClientMetrics::websocket_sent_by_kind`] and
/// [`ClientMetrics::websocket_sent_bytes_by_kind`]: one per client message,
/// and `ping` for the keep-alive frame a native connection sends after a
/// while with nothing received.
pub const SENT_KINDS: &[&str] = &[
    "subscribe",
    "unsubscribe",
    "one_off_query",
    "call_reducer",
    "call_procedure",
    "subscribe_batch",
    "ping",
];

/// Every kind a received websocket message is counted under in
/// [`ClientMetrics::websocket_received_by_kind`] and
/// [`ClientMetrics::websocket_received_bytes_by_kind`]: one per server
/// message, `undecodable` for a binary frame that decodes to none of them,
/// and `ping`, `pong` and `other` for the websocket's own frames.
pub const RECEIVED_KINDS: &[&str] = &[
    "initial_connection",
    "subscribe_applied",
    "unsubscribe_applied",
    "subscription_error",
    "transaction_update",
    "one_off_query_result",
    "reducer_result",
    "procedure_result",
    "subscribe_batch_applied",
    "undecodable",
    "ping",
    "pong",
    "other",
];

/// The kind a client message is counted under: one of [`SENT_KINDS`].
pub(crate) fn client_message_kind(msg: &ws::ClientMessage) -> &'static str {
    match msg {
        ws::ClientMessage::Subscribe(_) => "subscribe",
        ws::ClientMessage::Unsubscribe(_) => "unsubscribe",
        ws::ClientMessage::OneOffQuery(_) => "one_off_query",
        ws::ClientMessage::CallReducer(_) => "call_reducer",
        ws::ClientMessage::CallProcedure(_) => "call_procedure",
        ws::ClientMessage::SubscribeBatch(_) => "subscribe_batch",
    }
}

/// The kind a server message is counted under: one of [`RECEIVED_KINDS`].
pub(crate) fn server_message_kind(msg: &ws::ServerMessage) -> &'static str {
    match msg {
        ws::ServerMessage::InitialConnection(_) => "initial_connection",
        ws::ServerMessage::SubscribeApplied(_) => "subscribe_applied",
        ws::ServerMessage::UnsubscribeApplied(_) => "unsubscribe_applied",
        ws::ServerMessage::SubscriptionError(_) => "subscription_error",
        ws::ServerMessage::TransactionUpdate(_) => "transaction_update",
        ws::ServerMessage::OneOffQueryResult(_) => "one_off_query_result",
        ws::ServerMessage::ReducerResult(_) => "reducer_result",
        ws::ServerMessage::ProcedureResult(_) => "procedure_result",
        ws::ServerMessage::SubscribeBatchApplied(_) => "subscribe_batch_applied",
    }
}

/// The traffic counters of one database's connections, which every frame a
/// connection receives or sends is counted in, by kind and with its size on
/// the socket.
pub(crate) struct TrafficMetrics {
    db: Box<str>,
}

impl TrafficMetrics {
    pub(crate) fn new(db: &str) -> Self {
        Self { db: db.into() }
    }

    /// Count one received frame of `len` bytes under `kind`, in the
    /// received-message count and size histogram as well.
    pub(crate) fn received(&self, kind: &str, len: usize) {
        CLIENT_METRICS.websocket_received.with_label_values(&self.db).inc();
        CLIENT_METRICS
            .websocket_received_msg_size
            .with_label_values(&self.db)
            .observe(len as f64);
        CLIENT_METRICS
            .websocket_received_by_kind
            .with_label_values(&self.db, kind)
            .inc();
        CLIENT_METRICS
            .websocket_received_bytes_by_kind
            .with_label_values(&self.db, kind)
            .inc_by(len as u64);
    }

    /// Count one sent frame of `len` bytes under `kind`.
    pub(crate) fn sent(&self, kind: &str, len: usize) {
        CLIENT_METRICS
            .websocket_sent_by_kind
            .with_label_values(&self.db, kind)
            .inc();
        CLIENT_METRICS
            .websocket_sent_bytes_by_kind
            .with_label_values(&self.db, kind)
            .inc_by(len as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn received(db: &str, kind: &str) -> (u64, u64) {
        let db: Box<str> = db.into();
        (
            CLIENT_METRICS.websocket_received_by_kind.with_label_values(&db, kind).get(),
            CLIENT_METRICS.websocket_received_bytes_by_kind.with_label_values(&db, kind).get(),
        )
    }

    fn sent(db: &str, kind: &str) -> (u64, u64) {
        let db: Box<str> = db.into();
        (
            CLIENT_METRICS.websocket_sent_by_kind.with_label_values(&db, kind).get(),
            CLIENT_METRICS.websocket_sent_bytes_by_kind.with_label_values(&db, kind).get(),
        )
    }

    #[test]
    fn each_frame_counts_under_its_kind_and_database() {
        let traffic = TrafficMetrics::new("traffic-test-db");
        traffic.sent("call_reducer", 40);
        traffic.sent("call_reducer", 2);
        traffic.sent("subscribe", 100);
        traffic.received("transaction_update", 700);
        traffic.received("reducer_result", 30);
        assert_eq!(sent("traffic-test-db", "call_reducer"), (2, 42));
        assert_eq!(sent("traffic-test-db", "subscribe"), (1, 100));
        assert_eq!(received("traffic-test-db", "transaction_update"), (1, 700));
        assert_eq!(received("traffic-test-db", "reducer_result"), (1, 30));
        assert_eq!(sent("traffic-other-db", "call_reducer"), (0, 0));
        let db: Box<str> = "traffic-test-db".into();
        assert_eq!(CLIENT_METRICS.websocket_received.with_label_values(&db).get(), 2);
        assert_eq!(
            CLIENT_METRICS.websocket_received_msg_size.with_label_values(&db).get_sample_sum(),
            730.0
        );
    }
}
