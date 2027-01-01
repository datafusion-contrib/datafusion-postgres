use sqlx::postgres::PgPoolOptions;
use sqlx::types::{Decimal, Json, Uuid, chrono::NaiveDate};
use sqlx::{Column, Executor, Row, SqlSafeStr, Statement, TypeInfo};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args().nth(1).expect("expected a PostgreSQL URL");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await?;
    sqlx::query("SET search_path = 'sqlx_pool'")
        .execute(&pool)
        .await?;
    let query = "SELECT name, value FROM public.sample WHERE id = $1";
    let stmt = pool.prepare(query.into_sql_str()).await?;
    assert_eq!(stmt.columns().len(), 2);
    assert_eq!(stmt.columns()[0].type_info().name(), "TEXT");
    assert_eq!(stmt.columns()[1].type_info().name(), "FLOAT8");
    for (id, expected) in [(1_i32, ("one", Some(1.25))), (2, ("two", None))] {
        let row = stmt.query().bind(id).fetch_one(&pool).await?;
        assert_eq!(row.try_get::<&str, _>("name")?, expected.0);
        assert_eq!(row.try_get::<Option<f64>, _>("value")?, expected.1);
    }
    let price = Decimal::new(-123456, 3);
    let ts = NaiveDate::from_ymd_opt(2025, 1, 2)
        .unwrap()
        .and_hms_micro_opt(3, 4, 5, 123456)
        .unwrap();
    let uuid = Uuid::from_u128(0x12345678_1234_5678_9012_345678901234);
    let json = Json(serde_json::json!({"ok":true, "n": [1, null]}));
    let ids = vec![Some(-7_i32), None, Some(42)];
    let row = sqlx::query(
        "SELECT $1::numeric(12,3) AS price, $2::timestamp AS ts, $3::uuid AS id,
                $4::json AS doc, $5::int4[] AS ids",
    )
    .bind(price)
    .bind(ts)
    .bind(uuid)
    .bind(&json)
    .bind(&ids)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.try_get::<Decimal, _>("price")?, price);
    assert_eq!(
        row.try_get::<sqlx::types::chrono::NaiveDateTime, _>("ts")?,
        ts
    );
    assert_eq!(row.try_get::<Uuid, _>("id")?, uuid);
    assert_eq!(row.try_get::<Json<serde_json::Value>, _>("doc")?, json);
    assert_eq!(row.try_get::<Vec<Option<i32>>, _>("ids")?, ids);
    let after: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await?;
    assert_eq!(after, "sqlx_pool");
    pool.close().await;
    Ok(())
}
