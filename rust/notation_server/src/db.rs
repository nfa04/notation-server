//! Database pool and migrations.

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

fn valid_schema_name(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Opens the pool. With `schema` set, every connection works inside that schema (used by tests to
/// keep runs apart).
pub async fn connect(url: &str, schema: Option<&str>) -> Result<PgPool, sqlx::Error> {
    if let Some(s) = schema
        && !valid_schema_name(s)
    {
        return Err(sqlx::Error::Configuration("invalid schema name".into()));
    }
    let schema = schema.map(str::to_owned);
    PgPoolOptions::new()
        .max_connections(10)
        .after_connect(move |conn, _meta| {
            let schema = schema.clone();
            Box::pin(async move {
                if let Some(s) = schema {
                    if !valid_schema_name(&s) {
                        return Err(sqlx::Error::Configuration("invalid schema name".into()));
                    }
                    sqlx::query(&format!("SET search_path TO \"{s}\""))
                        .execute(conn)
                        .await?;
                }
                Ok(())
            })
        })
        .connect(url)
        .await
}

pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    sqlx::migrate!("./migrations").run(pool).await
}

/// Current time as unix seconds.
pub fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_name_validation() {
        assert!(valid_schema_name("t_abc123"));
        assert!(valid_schema_name(&"a".repeat(63)));
        assert!(!valid_schema_name(""));
        assert!(!valid_schema_name(&"a".repeat(64)));
        assert!(!valid_schema_name("a\"b"));
        assert!(!valid_schema_name("a;DROP"));
        assert!(!valid_schema_name("a b"));
        assert!(!valid_schema_name("a-b"));
    }
}
