//! Attempts that wait for an executor.

use stepwell_core::columns::Computed;
use stepwell_core::graph::Dispatch;
use stepwell_core::{Millis, Name};

use crate::batch::{BEGIN, COMMIT};
use crate::database::{Shared, repeat};
use crate::error::{Error, Result};
use crate::statement::{Int, Ints, Text, statements};

/// Time to start a claimed attempt before it is offered again. It doubles with every claim.
const CLAIM_WINDOW: Millis = 30_000;

statements! { ALL;
    /// Offers with their numbers, the most urgent and oldest first.
    OFFERS: (Text, Text, Int, Int) => (Dispatch, Computed<i64>) =
        "SELECT {columns}, dispatch_no FROM dispatch \
         WHERE namespace = $1 AND route = $2 AND available_at <= $3 \
         ORDER BY class, dispatch_no LIMIT $4 FOR UPDATE SKIP LOCKED";
    /// The window `$2` doubles with every claim.
    CLAIM: (Int, Int, Ints) => () =
        "UPDATE dispatch SET available_at = $1 + $2 * (CASE sends WHEN 0 THEN 1 \
         WHEN 1 THEN 2 WHEN 2 THEN 4 WHEN 3 THEN 8 ELSE 16 END), sends = sends + 1 \
         WHERE dispatch_no = ANY($3)";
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
        let select = OFFERS.with((namespace, route, now, i64::from(limit)));
        let mut answers = match connection.run(&[BEGIN.with(()), select]).await {
            Ok(answers) => answers,
            Err(error) => return Err(self.failed(connection, error).await),
        };
        let rows = OFFERS.rows(&answers.pop().unwrap_or_default())?;
        let (offers, numbers): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let mut statements = Vec::new();
        if !numbers.is_empty() {
            statements.push(CLAIM.with((now, CLAIM_WINDOW, numbers)));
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
