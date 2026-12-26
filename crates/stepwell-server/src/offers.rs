//! Attempts that wait for an executor.
//!
//! With SQLite, this process has all of them in memory. With a shared database, they are rows of
//! the table `dispatch`, and this module only wakes the executors that wait here.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use stepwell_core::graph::Dispatch;
use stepwell_core::{Millis, Name, UnitId};
use tokio::sync::Notify;

/// Time to start a claimed attempt before it is offered again. It doubles with every claim.
pub const CLAIM_WINDOW: Millis = 30_000;

/// Namespace and route.
pub type Route = (Name, Name);
/// Class, then the order of arrival.
type Position = (u8, u64);

struct Offer {
    dispatch: Dispatch,
    claims: u32,
    /// When a claimed attempt is offered again.
    hidden_until: Option<Millis>,
}

#[derive(Default)]
struct Queue {
    offers: BTreeMap<Position, Offer>,
    /// Offers that can be claimed now.
    ready: std::collections::BTreeSet<Position>,
}

#[derive(Default)]
struct State {
    routes: HashMap<Route, Queue>,
    positions: HashMap<(UnitId, u32), (Route, Position)>,
    arrivals: u64,
}

/// All offers of this process.
#[derive(Default)]
pub struct Offers {
    state: Mutex<State>,
    waiting: Mutex<HashMap<Route, Arc<Notify>>>,
}

/// A request that waits for offers of a route.
pub struct Waiting<'a> {
    offers: &'a Offers,
    route: Route,
    notify: Arc<Notify>,
}

impl Waiting<'_> {
    /// Resolves when the route may have offers.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut waiting = self
            .offers
            .waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Give up this reference while the map is locked, so that the last request notices it.
        let notify = std::mem::take(&mut self.notify);
        if Arc::strong_count(&notify) == 2 {
            // The other one is held by the map.
            waiting.remove(&self.route);
        } else {
            // If this request was woken and has not taken anything, another one has to look.
            notify.notify_one();
        }
        drop(notify);
        drop(waiting);
    }
}

impl Offers {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes one executor that waits on this route.
    pub fn wake(&self, namespace: &Name, route: &Name) {
        let waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(notify) = waiting.get(&(namespace.clone(), route.clone())) {
            notify.notify_one();
        }
    }

    /// Registers a request that waits for offers of a route. It has to look for offers once more
    /// afterwards, because one may have arrived in between.
    pub fn wait(&self, namespace: &Name, route: &Name) -> Waiting<'_> {
        let route = (namespace.clone(), route.clone());
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let notify = waiting.entry(route.clone()).or_default().clone();
        Waiting {
            offers: self,
            route,
            notify,
        }
    }

    /// Routes that have waiting requests.
    pub fn waiting_routes(&self) -> Vec<Route> {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    /// Adds an offer. Repeating it changes nothing.
    pub fn add(&self, dispatch: Dispatch) {
        let route = (dispatch.graph.namespace.clone(), dispatch.route.clone());
        let key = (dispatch.graph.unit(), dispatch.attempt);
        let mut state = self.state();
        if let Some((route, position)) = state.positions.get(&key).cloned() {
            let known = state
                .routes
                .get(&route)
                .and_then(|queue| queue.offers.get(&position));
            if known.is_some_and(|offer| offer.dispatch.graph == dispatch.graph) {
                return;
            }
            // The same number belongs to an earlier incarnation.
            state.remove(&key);
        }
        state.arrivals += 1;
        let position = (dispatch.class, state.arrivals);
        state.positions.insert(key, (route.clone(), position));
        let queue = state.routes.entry(route.clone()).or_default();
        queue.offers.insert(
            position,
            Offer {
                dispatch,
                claims: 0,
                hidden_until: None,
            },
        );
        queue.ready.insert(position);
        drop(state);
        self.wake(&route.0, &route.1);
    }

    /// Withdraws an offer.
    pub fn remove(&self, graph: &UnitId, attempt: u32) {
        self.state().remove(&(graph.clone(), attempt));
    }

    /// Takes offers for an executor, the most urgent and oldest first.
    pub fn claim(&self, namespace: &Name, route: &Name, limit: u32, now: Millis) -> Vec<Dispatch> {
        let key = (namespace.clone(), route.clone());
        let mut state = self.state();
        let Some(queue) = state.routes.get_mut(&key) else {
            return Vec::new();
        };
        let mut claimed = Vec::new();
        while claimed.len() < limit as usize {
            let Some(position) = queue.ready.pop_first() else {
                break;
            };
            let Some(offer) = queue.offers.get_mut(&position) else {
                continue;
            };
            offer.hidden_until = Some(now + (CLAIM_WINDOW << offer.claims.min(4)));
            offer.claims += 1;
            claimed.push(offer.dispatch.clone());
        }
        let has_more = !queue.ready.is_empty();
        drop(state);
        if has_more && !claimed.is_empty() {
            // Several offers can arrive before the first executor wakes up.
            self.wake(namespace, route);
        }
        claimed
    }

    /// Offers claimed attempts again that nobody has started.
    pub fn repeat(&self, now: Millis) {
        let mut routes = Vec::new();
        for (route, queue) in &mut self.state().routes {
            let due: Vec<Position> = queue
                .offers
                .iter()
                .filter(|(_, offer)| offer.hidden_until.is_some_and(|at| at <= now))
                .map(|(position, _)| *position)
                .collect();
            for position in due {
                if let Some(offer) = queue.offers.get_mut(&position) {
                    offer.hidden_until = None;
                    queue.ready.insert(position);
                    routes.push(route.clone());
                }
            }
        }
        for (namespace, route) in routes {
            self.wake(&namespace, &route);
        }
    }
}

impl State {
    fn remove(&mut self, key: &(UnitId, u32)) {
        let Some((route, position)) = self.positions.remove(key) else {
            return;
        };
        if let Some(queue) = self.routes.get_mut(&route) {
            queue.offers.remove(&position);
            queue.ready.remove(&position);
            if queue.offers.is_empty() {
                self.routes.remove(&route);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stepwell_core::message::GraphRef;

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    fn dispatch(attempt: u32, class: u8, incarnation: Millis) -> Dispatch {
        Dispatch {
            graph: GraphRef {
                namespace: name("n"),
                id: name("g"),
                incarnation,
            },
            route: name("r"),
            class,
            task: name("t"),
            kind: name("k"),
            attempt,
            token_key: 1,
        }
    }

    fn claim(offers: &Offers, limit: u32, now: Millis) -> Vec<u32> {
        let claimed = offers.claim(&name("n"), &name("r"), limit, now);
        claimed
            .into_iter()
            .map(|dispatch| dispatch.attempt)
            .collect()
    }

    #[test]
    fn urgent_and_old_offers_come_first() {
        let offers = Offers::default();
        for (attempt, class) in [(1, 2), (2, 0), (3, 2), (4, 0)] {
            offers.add(dispatch(attempt, class, 1));
        }
        assert_eq!(claim(&offers, 3, 0), [2, 4, 1]);
        assert_eq!(claim(&offers, 3, 0), [3]);
        assert_eq!(claim(&offers, 3, 0), [0u32; 0]);
    }

    #[test]
    fn a_claimed_attempt_is_offered_again_unless_it_was_started() {
        let offers = Offers::default();
        offers.add(dispatch(1, 0, 1));
        offers.add(dispatch(2, 0, 1));
        assert_eq!(claim(&offers, 2, 0), [1, 2]);
        offers.remove(&UnitId::graph(name("n"), name("g")), 1);
        offers.add(dispatch(2, 0, 1));
        offers.repeat(CLAIM_WINDOW - 1);
        assert_eq!(claim(&offers, 2, 0), [0u32; 0]);
        offers.repeat(CLAIM_WINDOW);
        assert_eq!(claim(&offers, 2, CLAIM_WINDOW), [2]);
        offers.repeat(2 * CLAIM_WINDOW);
        assert_eq!(
            claim(&offers, 2, 0),
            [0u32; 0],
            "the second time is twice as long"
        );
        offers.repeat(3 * CLAIM_WINDOW);
        assert_eq!(claim(&offers, 2, 0), [2]);
    }

    #[test]
    fn a_new_graph_replaces_offers_of_an_old_one_with_the_same_id() {
        let offers = Offers::default();
        offers.add(dispatch(1, 0, 1));
        offers.add(dispatch(1, 0, 2));
        let claimed = offers.claim(&name("n"), &name("r"), 9, 0);
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].graph.incarnation, 2);
    }

    #[test]
    fn a_route_is_forgotten_when_its_last_requests_end_together() {
        let offers = Offers::default();
        for _ in 0..2_000 {
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                for _ in 0..2 {
                    scope.spawn(|| {
                        let waiting = offers.wait(&name("n"), &name("r"));
                        barrier.wait();
                        drop(waiting);
                    });
                }
            });
            assert_eq!(offers.waiting_routes(), []);
        }
    }
}
