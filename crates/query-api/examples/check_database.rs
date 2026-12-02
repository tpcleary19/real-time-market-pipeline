use sqlx::{
    Connection, Row,
    postgres::{PgConnectOptions, PgConnection, PgSslMode},
};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    let options: PgConnectOptions = std::env::var("DATABASE_URL")?.parse()?;
    let mut connection =
        PgConnection::connect_with(&options.ssl_mode(PgSslMode::VerifyFull)).await?;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('trades', 'pattern_alerts')").fetch_one(&mut connection).await?;
    assert_eq!(count, 2);
    let rows = sqlx::query(
        "SELECT c.relname::text AS relation, n.nspname AS schema,
                array_agg(a.attname::text ORDER BY a.attnum) AS columns
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_attribute a ON a.attrelid = c.oid
         WHERE c.relname = 'trades' AND a.attnum > 0 AND NOT a.attisdropped
         GROUP BY c.oid, n.nspname ORDER BY n.nspname",
    )
    .fetch_all(&mut connection)
    .await?;
    for row in rows {
        println!(
            "Trades relation: {}.{}; columns: {:?}",
            row.get::<String, _>("schema"),
            row.get::<String, _>("relation"),
            row.get::<Vec<String>, _>("columns")
        );
    }
    let resolved: String = sqlx::query_scalar(
        "SELECT n.nspname || '.' || c.relname FROM pg_class c
         JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = 'trades'::regclass",
    )
    .fetch_one(&mut connection)
    .await?;
    println!("Unqualified trades resolves to: {resolved}");
    // Also detect schema mismatches or a temporary table hiding public.trades.
    sqlx::query("SELECT id, trade_id, symbol, price, size, trade_timestamp, exchange, tape, trade_date FROM trades LIMIT 0")
        .execute(&mut connection).await?;
    println!(
        "Rust SQLx connection passed with full TLS certificate and hostname verification; both tables exist."
    );
    Ok(())
}
