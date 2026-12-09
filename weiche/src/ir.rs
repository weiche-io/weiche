//! configuration-independent gateway model.
mod backend;
mod cors;
pub mod digest;
mod route;
mod snapshot;
mod tls;
mod transport;

pub use backend::{
    ClusterSpec, GrpcMethod, Http, PathMatch, Protocol, RefError, ValueMatch,
};
pub use cors::{Cors, Origin};
pub use route::{
    Backend, Filters, HeaderChange, PathModifier, Redirect, Retry, Route, RouteAction,
    RouteHost, Timeouts, hostname_matches,
};
pub use snapshot::{
    Binding, ForwardingPolicy, GatewaySnapshot, Listener, PublishedSnapshot, Revision,
    SocketRoutes,
};
pub use tls::{BackendTls, ServerTls, SubjectAltName};
pub use transport::{
    SniRoutes, StreamListener, StreamRoute, TlsSocket, Transport, weighted_by,
};
