//! Attempts that wait for an executor.

use stepwell_core::columns::{Read, class, int, name, number};
use stepwell_core::graph::Dispatch;
use stepwell_core::message::GraphRef;
use stepwell_core::{Millis, Name};

use crate::batch::{Param, Statement};
use crate::database::{Shared, repeat};
use crate::driver::Row;
use crate::error::{Error, Result};

/// Time to start a claimed attempt before it is offered again. It doubles with every claim.
const CLAIM_WINDOW: Millis = 30_000;

fn offer(row: &Row) -> Read<Dispatch> {
    Ok(Dispatch {
        graph: GraphRef {
            namespace: name(row, 1, "dispatch.namespace")?,
            id: name(row, 2, "dispatch.graph_id")?,
            incarnation: int(row, 3, "dispatch.incarnation")?,
        },
        route: name(row, 4, "dispatch.route")?,
        class: class(row, 5)?,
        task: name(row, 6, "dispatch.task_key")?,
        kind: name(row, 7, "dispatch.kind")?,
        attempt: number(row, 8, "dispatch.attempt")?,
        token_key: number(row, 9, "dispatch.token_key")?,
    })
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
        let select = Statement::sql(
            "SELECT dispatch_no, namespace, graph_id, incarnation, route, class, task_key, kind, \
             attempt, token_key FROM dispatch \
             WHERE namespace = $1 AND route = $2 AND available_at <= $3 \
             ORDER BY class, dispatch_no LIMIT $4 FOR UPDATE SKIP LOCKED",
            vec![
                namespace.as_str().into(),
                route.as_str().into(),
                now.into(),
                limit.into(),
            ],
        );
        let mut answers = match connection.run(&[Statement::Begin, select]).await {
            Ok(answers) => answers,
            Err(error) => return Err(self.failed(connection, error).await),
        };
        let rows = answers.pop().unwrap_or_default();
        let mut offers = Vec::with_capacity(rows.len());
        let mut numbers = Vec::with_capacity(rows.len());
        for row in &rows {
            offers.push(offer(row).map_err(Error::Corrupt)?);
            numbers.push(int(row, 0, "dispatch.dispatch_no").map_err(Error::Corrupt)?);
        }
        let mut statements = Vec::new();
        if !numbers.is_empty() {
            statements.push(Statement::sql(
                "UPDATE dispatch SET available_at = $1 + $2 * (CASE sends WHEN 0 THEN 1 \
                 WHEN 1 THEN 2 WHEN 2 THEN 4 WHEN 3 THEN 8 ELSE 16 END), sends = sends + 1 \
                 WHERE dispatch_no = ANY($3)",
                vec![now.into(), CLAIM_WINDOW.into(), Param::Ints(numbers)],
            ));
        }
        statements.push(Statement::Commit);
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
        let statements: Vec<Statement<'_>> = routes
            .iter()
            .map(|(namespace, route)| {
                Statement::sql(
                    "SELECT dispatch_no FROM dispatch \
                     WHERE namespace = $1 AND route = $2 AND available_at <= $3 LIMIT 1",
                    vec![namespace.as_str().into(), route.as_str().into(), now.into()],
                )
            })
            .collect();
        let answers = self.read(&statements).await?;
        let found = routes
            .iter()
            .zip(answers)
            .filter(|(_, rows)| !rows.is_empty());
        Ok(found.map(|(route, _)| route.clone()).collect())
    }
}
