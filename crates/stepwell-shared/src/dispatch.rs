//! Attempts that wait for an executor.

use stepwell_core::columns::Computed;
use stepwell_core::graph::Dispatch;
use stepwell_core::{Name, decimal, join};

use crate::batch::{BEGIN, COMMIT};
use crate::database::{Shared, repeat};
use crate::error::{Error, Result};
use crate::statement::{Int, Ints, Text, statements};

/// Time to start a claimed attempt before it is offered again. It doubles with every claim.
const CLAIM_WINDOW: usize = 30_000;
/// The same in the text of a statement, after the number of claims.
const WINDOW: &str = join!(
    decimal!(CLAIM_WINDOW),
    " * (CASE sends WHEN 0 THEN 1 WHEN 1 THEN 2 WHEN 2 THEN 4 WHEN 3 THEN 8 ELSE 16 END)"
);

statements! { ALL;
    /// Finds and hides offers in one round trip. They come in any order. MySQL has no `RETURNING`
    /// for updates.
    ///
    /// The inner query runs first, as an array, so that the other one finds its rows by their
    /// numbers, even if the planner believes that the table is empty.
    TAKE: (Text, Text, Int, Int) => (Dispatch, Computed<i64>) = join!(
        "UPDATE dispatch SET available_at = $3 + ", WINDOW, ", sends = sends + 1 \
         WHERE dispatch_no = ANY(ARRAY(SELECT dispatch_no FROM dispatch \
         WHERE namespace = $1 AND route = $2 AND available_at <= $3 \
         ORDER BY class, dispatch_no LIMIT $4 FOR UPDATE SKIP LOCKED)) \
         RETURNING {columns}, dispatch_no"
    );
    /// The commit does not wait for the disk. If the database fails, the offers are visible again.
    RELAX: () => () = "SET LOCAL synchronous_commit = off", mysql "DO 0";
    /// Offers with their numbers, the most urgent and oldest first.
    OFFERS: (Text, Text, Int, Int) => (Dispatch, Computed<i64>) =
        "SELECT {columns}, dispatch_no FROM dispatch \
         WHERE namespace = $1 AND route = $2 AND available_at <= $3 \
         ORDER BY class, dispatch_no LIMIT $4 FOR UPDATE SKIP LOCKED";
    HIDE: (Int, Ints) => () = join!(
        "UPDATE dispatch SET available_at = $1 + ", WINDOW, ", sends = sends + 1 \
         WHERE dispatch_no = ANY($2)"
    );
    ANY_OFFER: (Text, Text, Int) => Computed<i64> =
        "SELECT dispatch_no FROM dispatch \
         WHERE namespace = $1 AND route = $2 AND available_at <= $3 LIMIT 1";
}

impl Shared {
    /// Takes offers for an executor, the most urgent and oldest first.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn claim(&self, namespace: &Name, route: &Name, limit: u32) -> Result<Vec<Dispatch>> {
        repeat!(self, self.try_claim(namespace, route, limit))
    }

    async fn try_claim(&self, namespace: &Name, route: &Name, limit: u32) -> Result<Vec<Dispatch>> {
        let now = self.now();
        let mut connection = self.connection().await?;
        if connection.is_postgres() {
            let take = TAKE.with((namespace, route, now, i64::from(limit)));
            let statements = [BEGIN.with(()), RELAX.with(()), take, COMMIT.with(())];
            let mut answers = match connection.run(&statements).await {
                Ok(answers) => answers,
                Err(error) => return Err(self.failed(connection, error).await),
            };
            connection.release();
            let mut offers = TAKE.rows(&answers.swap_remove(2))?;
            offers.sort_unstable_by_key(|(offer, number)| (offer.class, *number));
            return Ok(offers.into_iter().map(|(offer, _)| offer).collect());
        }
        let select = OFFERS.with((namespace, route, now, i64::from(limit)));
        let mut answers = match connection.run(&[BEGIN.with(()), select]).await {
            Ok(answers) => answers,
            Err(error) => return Err(self.failed(connection, error).await),
        };
        let rows = OFFERS.rows(&answers.pop().unwrap_or_default())?;
        let (offers, numbers): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let mut statements = Vec::new();
        if !numbers.is_empty() {
            statements.push(HIDE.with((now, numbers)));
        }
        statements.push(COMMIT.with(()));
        match connection.run(&statements).await {
            Ok(_) => {
                connection.release();
                Ok(offers)
            }
            Err(error) => Err(self.failed(connection, error).await),
        }
    }

    /// The routes among these that have offers.
    ///
    /// # Errors
    ///
    /// Fails if the database fails.
    pub async fn offered(&self, routes: &[(Name, Name)]) -> Result<Vec<(Name, Name)>> {
        let now = self.now();
        let statements = routes
            .iter()
            .map(|(namespace, route)| ANY_OFFER.with((namespace, route, now)))
            .collect();
        let answers = self.read(statements).await?;
        let found = routes
            .iter()
            .zip(answers)
            .filter(|(_, rows)| !rows.is_empty());
        Ok(found.map(|(route, _)| route.clone()).collect())
    }
}
