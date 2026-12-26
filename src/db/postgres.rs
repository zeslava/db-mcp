use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::Map;
use tokio::sync::RwLock;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use super::{Column, Database, Row, TableRef};

pub struct PgBackend {
    url: String,
    client: RwLock<Arc<Client>>,
}

impl PgBackend {
    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            url: url.to_string(),
            client: RwLock::new(Arc::new(Self::connect_client(url).await?)),
        })
    }

    async fn connect_client(url: &str) -> Result<Client> {
        let (client, connection) = tokio_postgres::connect(url, NoTls)
            .await
            .context("Failed to connect to PostgreSQL")?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!("PostgreSQL connection error: {e}");
            }
        });

        Ok(client)
    }

    /// Runs `op` with the current client; on a lost connection reconnects and retries once.
    async fn with_client<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: Fn(Arc<Client>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let client = self.client.read().await.clone();
        match op(client).await {
            Err(e) if is_conn_lost(&e) => {
                tracing::warn!("PostgreSQL connection lost, reconnecting");
                let mut guard = self.client.write().await;
                *guard = Arc::new(Self::connect_client(&self.url).await?);
                op(guard.clone()).await
            }
            result => result,
        }
    }
}

fn is_conn_lost(e: &anyhow::Error) -> bool {
    e.downcast_ref::<tokio_postgres::Error>()
        .is_some_and(|e| e.is_closed())
}

#[async_trait]
impl Database for PgBackend {
    fn name(&self) -> &'static str {
        "PostgreSQL"
    }

    async fn query(&self, sql: &str) -> Result<Vec<Row>> {
        self.with_client(|client| async move {
            let stmt = client.prepare(sql).await?;
            let col_names: Vec<String> = stmt
                .columns()
                .iter()
                .map(|c| c.name().to_string())
                .collect();
            let col_types: Vec<Type> = stmt.columns().iter().map(|c| c.type_().clone()).collect();

            let messages = client.simple_query(sql).await?;

            let mut result: Vec<Row> = Vec::new();
            for msg in messages {
                if let SimpleQueryMessage::Row(row) = msg {
                    let mut obj = Map::new();
                    for (i, name) in col_names.iter().enumerate() {
                        obj.insert(name.clone(), text_to_json(row.get(i), col_types.get(i)));
                    }
                    result.push(obj);
                }
            }
            Ok(result)
        })
        .await
    }

    async fn list_tables(&self) -> Result<Vec<TableRef>> {
        self.with_client(|client| async move {
            let rows = client
                .query(
                    "SELECT table_schema, table_name \
                     FROM information_schema.tables \
                     WHERE table_schema NOT IN ('pg_catalog', 'information_schema') \
                     ORDER BY table_schema, table_name",
                    &[],
                )
                .await?;

            Ok(rows
                .iter()
                .map(|r| TableRef {
                    schema: r.get::<_, &str>(0).to_string(),
                    table: r.get::<_, &str>(1).to_string(),
                })
                .collect())
        })
        .await
    }

    async fn describe_table(&self, schema: Option<&str>, table: &str) -> Result<Vec<Column>> {
        let schema = schema.unwrap_or("public");
        self.with_client(|client| async move {
            let rows = client
                .query(
                    "SELECT column_name, data_type, is_nullable \
                     FROM information_schema.columns \
                     WHERE table_name = $1 AND table_schema = $2 \
                     ORDER BY ordinal_position",
                    &[&table, &schema],
                )
                .await?;

            Ok(rows
                .iter()
                .map(|r| Column {
                    name: r.get::<_, &str>(0).to_string(),
                    data_type: r.get::<_, &str>(1).to_string(),
                    nullable: r.get::<_, &str>(2) == "YES",
                })
                .collect())
        })
        .await
    }
}

fn text_to_json(text: Option<&str>, col_type: Option<&Type>) -> serde_json::Value {
    let Some(s) = text else {
        return serde_json::Value::Null;
    };
    let Some(ty) = col_type else {
        return serde_json::Value::String(s.to_string());
    };
    match ty {
        &Type::BOOL => match s {
            "t" | "true" => serde_json::Value::Bool(true),
            "f" | "false" => serde_json::Value::Bool(false),
            _ => serde_json::Value::String(s.to_string()),
        },
        &Type::INT2 | &Type::INT4 | &Type::INT8 | &Type::OID => s
            .parse::<i64>()
            .map(|v| serde_json::Value::Number(v.into()))
            .unwrap_or_else(|_| serde_json::Value::String(s.to_string())),
        &Type::FLOAT4 | &Type::FLOAT8 => s
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(s.to_string())),
        &Type::JSON | &Type::JSONB => {
            serde_json::from_str(s).unwrap_or_else(|_| serde_json::Value::String(s.to_string()))
        }
        _ => serde_json::Value::String(s.to_string()),
    }
}
