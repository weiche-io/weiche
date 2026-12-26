//! select HTTP routes by hostname, path, method, headers and query parameters.
use super::super::{admission::Cluster, hostname_matches, net::route::weighted_by};
use super::{cors, filter::Filters};
use ::http::{HeaderMap, Request, Uri};
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{
    borrow::Cow,
    cell::OnceCell,
    cmp::Reverse,
    collections::{BTreeMap, HashMap},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use weiche_http::{Deadlines, Timeouts};

/// gateway API resource identity, independent of rule or listener changes.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Route {
    pub kind: String,
    pub namespace: String,
    pub name: String,
}

/// one compiled rule retains its position even if invalid siblings were dropped.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Rule {
    route: usize,
    index: usize,
    action: Action,
}

/// action selected after a route matches.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Action {
    /// weighted backend references, including the share of unresolved targets.
    pub backends: Vec<Backend>,
    /// filters applied to every weighted backend.
    pub filters: Arc<Filters>,
    /// route deadlines override the default header timeout.
    pub timeouts: Timeouts,
    /// optional HTTP retry policy shared by matches of the same rule.
    pub retry: Option<Arc<Retry>>,
}

/// backend-specific filters travel with the selected weighted reference.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backend {
    /// share of matching requests directed to this reference.
    pub weight: u32,
    /// invalid references retain their configured share of requests.
    pub cluster: Option<usize>,
    /// transformations scoped to this backend reference.
    pub filters: Arc<Filters>,
    /// namespace-qualified Service name for access logs.
    pub service_name: Option<Arc<str>>,
}

/// retry budget and backend responses explicitly declared retryable by the route.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retry {
    /// maximum additional attempts after the initial request.
    pub attempts: u64,
    /// only these upstream status codes authorize another attempt.
    pub codes: Vec<u16>,
    /// fixed interval between the end of an attempt and the next dispatch.
    pub backoff: Duration,
}

/// the proxy prepares each expression once while decoding the Gateway.
#[derive(Debug)]
pub struct Pattern(pub Regex);

impl PartialEq for Pattern {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_str() == other.0.as_str()
    }
}
impl Eq for Pattern {}

impl Serialize for Pattern {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.0.as_str())
    }
}

impl<'de> Deserialize<'de> for Pattern {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Regex::new(&String::deserialize(deserializer)?)
            .map(Self)
            .map_err(de::Error::custom)
    }
}

/// match the HTTP path or the service and method of a gRPC request.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PathMatch {
    Grpc(GrpcMethod),
    RegularExpression(Pattern),
    Literal { path: String, exact: bool },
}

/// predicate on one header, query value or gRPC method component.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValueMatch {
    Exact(String),
    RegularExpression(Pattern),
}

#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrpcMethod {
    pub service: Option<ValueMatch>,
    pub method: Option<ValueMatch>,
}

/// all predicates on this alternative must hold.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Http {
    pub path: PathMatch,
    pub method: Option<String>,
    pub headers: Vec<(String, ValueMatch)>,
    pub query_params: Vec<(String, ValueMatch)>,
}

impl Default for Http {
    /// match every path on the listener.
    fn default() -> Self {
        Self {
            path: PathMatch::Literal { path: "/".into(), exact: false },
            method: None,
            headers: Vec::new(),
            query_params: Vec::new(),
        }
    }
}

/// routing decisions retained across asynchronous admission and forwarding.
pub struct Selection {
    /// resource slot and original spec.rules index for this match.
    pub route: usize,
    pub rule_index: usize,
    /// whether the selected route uses native gRPC forwarding and errors.
    pub grpc: bool,
    /// listener rule and its response filters.
    pub rule: Arc<Filters>,
    /// selected target and backend-specific filters.
    pub backend: Option<SelectedBackend>,
    /// retain the Service reference even if its cluster could not be resolved.
    pub service_name: Option<Arc<str>>,
    /// cross-origin decision made before request filters or upstream forwarding.
    pub cors: Option<cors::Decision>,
    /// request and attempt deadlines.
    pub budget: Deadlines,
    /// retry policy retained with the selected weighted backend.
    pub retry: Option<Arc<Retry>>,
}

/// the weighted Service reference chosen for this request.
pub struct SelectedBackend {
    /// round-robin state shared across references to the same endpoints.
    pub cluster: Rc<Cluster>,
    /// transformations configured on this reference.
    pub filters: Arc<Filters>,
}

/// decoded first values, borrowing from the URI when no unescaping is necessary.
type Query<'a> = HashMap<Cow<'a, str>, Cow<'a, str>>;

impl ValueMatch {
    /// compare literal bytes or search a UTF-8 value with a compiled regex.
    fn matches(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Exact(value) => bytes == value.as_bytes(),
            Self::RegularExpression(Pattern(regex)) => {
                std::str::from_utf8(bytes).is_ok_and(|s| regex.is_match(s))
            }
        }
    }
}

impl Http {
    /// evaluate predicates against the original URI, decoding query pairs on first use.
    fn matches<'a>(
        &self,
        uri: &'a Uri,
        headers: &HeaderMap,
        query: &OnceCell<Query<'a>>,
    ) -> bool {
        let path = uri.path();
        let path_matches = match &self.path {
            PathMatch::Grpc(grpc) => path
                .strip_prefix('/')
                .and_then(|p| p.split_once('/'))
                .is_some_and(|(service, method)| {
                    !service.is_empty()
                        && !method.is_empty()
                        && !method.contains('/')
                        && grpc
                            .service
                            .as_ref()
                            .is_none_or(|v| v.matches(service.as_bytes()))
                        && grpc
                            .method
                            .as_ref()
                            .is_none_or(|v| v.matches(method.as_bytes()))
                }),
            PathMatch::RegularExpression(Pattern(regex)) => regex.is_match(path),
            PathMatch::Literal { path: pattern, exact } => {
                path == pattern
                    || (!exact
                        && (pattern == "/"
                            || path
                                .strip_prefix(pattern)
                                .is_some_and(|tail| tail.starts_with('/'))))
            }
        };
        if !path_matches
            || !self.headers.iter().all(|(name, predicate)| {
                headers.get_all(name).iter().any(|v| predicate.matches(v.as_bytes()))
            })
        {
            return false;
        }
        if self.query_params.is_empty() {
            return true;
        }
        let pairs = query.get_or_init(|| {
            let mut pairs = HashMap::new();
            for (name, value) in
                form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                pairs.entry(name).or_insert(value);
            }
            pairs
        });
        self.query_params.iter().all(|(name, predicate)| {
            pairs
                .get(name.as_str())
                .is_some_and(|v| predicate.matches(v.as_bytes()))
        })
    }

    /// rank native gRPC components or HTTP paths before counting metadata predicates.
    fn rank(&self) -> (u8, usize, bool, usize, usize) {
        let (kind, length) = match &self.path {
            PathMatch::Grpc(grpc) => {
                let kind = match (&grpc.service, &grpc.method) {
                    (Some(ValueMatch::Exact(_)), Some(ValueMatch::Exact(_))) => 4,
                    (Some(ValueMatch::Exact(_)), None) => 3,
                    (None, Some(ValueMatch::Exact(_))) => 2,
                    (None, None) => 0,
                    _ => 1,
                };
                (kind, 0)
            }
            PathMatch::Literal { exact: true, .. } => (2, 0),
            PathMatch::Literal { path, exact: false } => (1, path.len()),
            PathMatch::RegularExpression(_) => (0, 0),
        };
        (kind, length, self.method.is_some(), self.headers.len(), self.query_params.len())
    }
}

/// hostname index shared by listener selection and route matching.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hosts<T> {
    /// exact hostnames match first.
    exact: BTreeMap<String, T>,
    /// wildcard hostnames ordered by descending suffix length.
    wildcard: Vec<(String, T)>,
    /// unrestricted hostname matches last.
    fallback: Option<T>,
}

impl<T: Default> Hosts<T> {
    /// reserve the listener or route hostname even when its rule list is empty.
    pub fn entry(&mut self, name: &str) -> &mut T {
        if name.is_empty() {
            return self.fallback.get_or_insert_default();
        }
        if !name.starts_with("*.") {
            return self.exact.entry(name.to_owned()).or_default();
        }
        let index = self
            .wildcard
            .binary_search_by(|(pattern, _)| {
                (Reverse(pattern.len()), pattern.as_str())
                    .cmp(&(Reverse(name.len()), name))
            })
            .unwrap_or_else(|i| {
                self.wildcard.insert(i, (name.to_owned(), T::default()));
                i
            });
        &mut self.wildcard[index].1
    }
}

impl<T> Hosts<T> {
    /// listener identity excludes the routes attached to each hostname.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.exact
            .keys()
            .map(String::as_str)
            .chain(self.wildcard.iter().map(|(name, _)| name.as_str()))
            .chain(self.fallback.iter().map(|_| ""))
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.exact
            .values_mut()
            .chain(self.wildcard.iter_mut().map(|(_, value)| value))
            .chain(self.fallback.iter_mut())
    }

    /// enumerate matching hostnames from most to least specific.
    pub fn matching<'a>(
        &'a self,
        hostname: &str,
    ) -> impl Iterator<Item = (&'a str, &'a T)> {
        self.exact
            .get_key_value(hostname)
            .into_iter()
            .map(|(name, value)| (name.as_str(), value))
            .chain(
                self.wildcard
                    .iter()
                    .filter(move |(pattern, _)| hostname_matches(pattern, hostname))
                    .map(|(name, value)| (name.as_str(), value)),
            )
            .chain(self.fallback.iter().map(|value| ("", value)))
    }
}

/// one listener's ordered match indices reference a single copy of each rule.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Router {
    /// Gateway listener section selected by the request authority.
    pub listener: Arc<str>,
    http: Hosts<Vec<usize>>,
    grpc: Hosts<Vec<usize>>,
    matches: Vec<(Http, usize)>,
    rules: Vec<Rule>,
}

impl Router {
    /// each hostname shares both the predicates and their forwarding action.
    pub fn add(
        &mut self,
        hosts: &[String],
        matches: Vec<Http>,
        route: usize,
        rule_index: usize,
        action: Action,
    ) {
        let start = self.matches.len();
        let table = if matches!(matches[0].path, PathMatch::Grpc(_)) {
            &mut self.grpc
        } else {
            &mut self.http
        };
        let index = self.rules.len();
        self.rules.push(Rule { route, index: rule_index, action });
        self.matches.extend(matches.into_iter().map(|m| (m, index)));
        for host in hosts {
            table.entry(host).extend(start..self.matches.len());
        }
    }

    /// stable sorting preserves creation time, namespace/name, rule and match order on ties.
    pub fn rank(&mut self) {
        for entries in self.http.values_mut().chain(self.grpc.values_mut()) {
            entries.sort_by_key(|&index| Reverse(self.matches[index].0.rank()));
        }
    }

    /// select a route and backend, allowing its CORS policy to handle a preflight
    /// for the requested method while preserving ordinary OPTIONS routing.
    pub fn find<B>(
        &self,
        hostname: &str,
        request: &Request<B>,
        grpc: bool,
        start: Instant,
        clusters: &[Rc<Cluster>],
    ) -> Option<Selection> {
        let method = request.method();
        let headers = request.headers();
        let requested = cors::requested_method(method, headers);
        let query = OnceCell::new();
        // once a hostname has a gRPC route, unmatched RPCs receive UNIMPLEMENTED.
        let table = if grpc && self.grpc.matching(hostname).next().is_some() {
            &self.grpc
        } else {
            &self.http
        };
        let mut routes = table.matching(hostname).flat_map(|(_, routes)| routes);
        let (http, rule, backend) = routes.find_map(|&index| {
            let (http, action) = &self.matches[index];
            let expected = http.method.as_deref();
            let direct = expected.is_none_or(|m| m == method.as_str());
            if (!direct && requested != expected)
                || !http.matches(request.uri(), headers, &query)
            {
                return None;
            }
            let rule = &self.rules[*action];
            let action = &rule.action;
            let backend = weighted_by(&action.backends, |b| b.weight);
            (direct
                || action.filters.cors.is_some()
                || backend.is_some_and(|b| b.filters.cors.is_some()))
            .then_some((http, rule, backend))
        })?;
        let action = &rule.action;
        let cors = backend
            .and_then(|b| b.filters.cors.as_ref())
            .or(action.filters.cors.as_ref())
            .map(|policy| cors::Decision::new(policy, method, headers));
        let service_name = backend.and_then(|b| b.service_name.clone());
        let backend = backend.and_then(|b| {
            Some(SelectedBackend {
                cluster: clusters[b.cluster?].clone(),
                filters: b.filters.clone(),
            })
        });
        Some(Selection {
            route: rule.route,
            rule_index: rule.index,
            service_name,
            grpc: matches!(http.path, PathMatch::Grpc(_)),
            rule: action.filters.clone(),
            backend,
            cors,
            retry: action.retry.clone(),
            budget: Deadlines::new(start, action.timeouts),
        })
    }
}
