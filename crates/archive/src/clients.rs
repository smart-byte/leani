//! The HTTP clients a remote archive's requests go through.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

/// Requests in flight one HTTP/2 connection takes before the next is used.
/// A connection carries about 10 MB a second of range answers however fast
/// the line is: four of them were as fast as HTTP/1.1 with 64 requests in
/// flight and a quarter slower with 256.
const REQUESTS_A_CONNECTION: usize = 16;
/// HTTP/2 connections at most: what the most requests an archive has in
/// flight take.
const MOST_CONNECTIONS: usize = crate::requests::MOST / REQUESTS_A_CONNECTION;

/// The clients of one server. A client keeps one connection to a server
/// that speaks HTTP/2, so requests go to more clients as more are in
/// flight, and a client left unused closes its connection by itself. To a
/// server that speaks HTTP/1.1 a client opens a connection a request, and
/// one client is all there is.
#[derive(Clone, Debug)]
pub(crate) struct Clients(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    /// The first is built with the archive, each other one by the first
    /// request that goes to it.
    clients: Vec<OnceLock<reqwest::Client>>,
    next: AtomicUsize,
    /// Whether the server answered over HTTP/2.
    multiplexed: AtomicBool,
}

impl Clients {
    /// # Errors
    ///
    /// Returns the error of building a client.
    pub(crate) fn new() -> reqwest::Result<Self> {
        Ok(Self::of(client()?))
    }

    /// With `first` as the first client.
    pub(crate) fn of(first: reqwest::Client) -> Self {
        let clients: Vec<OnceLock<reqwest::Client>> =
            (0..MOST_CONNECTIONS).map(|_| OnceLock::new()).collect();
        clients[0].get_or_init(|| first);
        Self(Arc::new(Shared {
            clients,
            next: AtomicUsize::new(0),
            multiplexed: AtomicBool::new(false),
        }))
    }

    /// The client of requests that are no range read's: a manifest's, a
    /// release's.
    pub(crate) fn first(&self) -> &reqwest::Client {
        self.0.clients[0].get().expect("built with the clients")
    }

    /// The client for a request sent with `in_flight` requests of its
    /// archive in flight.
    pub(crate) fn pick(&self, in_flight: usize) -> &reqwest::Client {
        // A client that cannot be built leaves its requests to the first.
        self.0.clients[self.turn(in_flight)]
            .get_or_init(|| client().unwrap_or_else(|_| self.first().clone()))
    }

    /// Which client's turn it is with `in_flight` requests in flight.
    fn turn(&self, in_flight: usize) -> usize {
        if !self.0.multiplexed.load(Ordering::Relaxed) {
            return 0;
        }
        let used = (in_flight / REQUESTS_A_CONNECTION + 1).min(MOST_CONNECTIONS);
        self.0.next.fetch_add(1, Ordering::Relaxed) % used
    }

    /// Notes the HTTP version the server answered over.
    pub(crate) fn answered_over(&self, version: reqwest::Version) {
        if version == reqwest::Version::HTTP_2 {
            self.0.multiplexed.store(true, Ordering::Relaxed);
        }
    }
}

fn client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .redirect(reqwest::redirect::Policy::none())
        .build()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Requests to a server that speaks HTTP/2 go to one client while few
    /// are in flight and to more as more are, to no more than the most;
    /// until the server answered over HTTP/2 all go to the first.
    #[test]
    fn requests_over_http2_go_to_more_clients_as_more_are_in_flight() {
        let clients = Clients::new().expect("clients");
        let used = |in_flight: usize| -> BTreeSet<usize> {
            (0..4 * MOST_CONNECTIONS)
                .map(|_| clients.turn(in_flight))
                .collect()
        };
        assert_eq!(
            used(5_000),
            BTreeSet::from([0]),
            "HTTP/1.1, or no answer yet"
        );

        clients.answered_over(reqwest::Version::HTTP_11);
        assert_eq!(used(5_000), BTreeSet::from([0]));
        clients.answered_over(reqwest::Version::HTTP_2);
        assert_eq!(used(REQUESTS_A_CONNECTION - 1), BTreeSet::from([0]));
        assert_eq!(
            used(REQUESTS_A_CONNECTION * 2 + 3),
            BTreeSet::from([0, 1, 2])
        );
        assert_eq!(used(5_000), (0..MOST_CONNECTIONS).collect());
    }
}
