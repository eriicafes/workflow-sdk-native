//! Statements' text, and values as both of the driver's protocols carry them.

use serde_json::{Value as Json, json};
use workflow_sdk_rs_protocol::time::Timestamp;

use super::{Arg, Int, Sql, Time, statement};
use crate::worlds::postgres::connection::Connector;
use crate::worlds::postgres::queries::Queries;
use crate::worlds::postgres::testing::database_url;

#[test]
fn a_semicolon_and_line_break_end_a_statement() {
    let mut other = Sql::new("my app");
    other.push("SELECT ").text("workflow.");
    let mut sql = Sql::new("my app");
    sql.push("SELECT ").int(1).push(", ").bool(true).push(";\n");
    sql.push("DELETE FROM workflow.workflow_runs WHERE id = ")
        .text("a;\nb");
    sql.append(other);
    assert_eq!(sql.len(), 3);
    let statements: Vec<(String, usize)> = sql
        .into_statements()
        .into_iter()
        .map(|statement| (statement.text, statement.args.len()))
        .collect();
    assert_eq!(
        statements,
        [
            ("SELECT $1, $2".to_owned(), 2),
            (
                "DELETE FROM \"my app\".workflow_runs WHERE id = $1".to_owned(),
                1
            ),
            ("SELECT $1".to_owned(), 1),
        ]
    );
}

/// Values reach the server as they are, and come back so, with and without
/// prepared statements.
#[tokio::test]
async fn values_are_stored_as_they_are() {
    let Some(url) = database_url() else {
        return;
    };
    let pool = Connector::new(&url).unwrap().pool(1).unwrap();
    for prepared in [true, false] {
        let queries = Queries::new(pool.clone(), prepared);
        let odd = "it's \"a\" \\ {b,c} $1 é";
        let texts = [odd.to_owned(), String::new(), "NULL".to_owned()];
        let value = json!({ "a": [odd, null, 1.5] });
        let row = queries
            .fetch_one(
                statement("SELECT $1::text, $2::int2, $3::int4, $4::int8, $5::bool, $6::bytea, $7::jsonb, $8::json, $9::text[], $10::int4[]")
                    .bind(odd)
                    .bind(-7)
                    .bind(i32::MAX)
                    .bind(i64::MIN)
                    .bind(true)
                    .bind(Arg::Bytes(Some(vec![0, 1, 0xfe, 0xff])))
                    .bind(&value)
                    .bind(&value)
                    .bind(texts.as_slice())
                    .bind(Arg::Ints(vec![3, -4])),
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, &str>(0), odd, "{prepared}");
        let ints = [1, 2, 3].map(|index| row.get::<_, Int>(index).0);
        assert_eq!(ints, [-7, i64::from(i32::MAX), i64::MIN]);
        assert!(row.get::<_, bool>(4));
        assert_eq!(row.get::<_, &[u8]>(5), [0, 1, 0xfe, 0xff]);
        assert_eq!(row.get::<_, Json>(6), value);
        assert_eq!(row.get::<_, Json>(7), value);
        assert_eq!(row.get::<_, Vec<String>>(8), texts);
        assert_eq!(row.get::<_, Vec<i32>>(9), [3, -4]);

        let nulls = queries
            .fetch_one(
                statement("SELECT $1::text, $2::int4, $3::bytea, $4::timestamptz")
                    .bind(None::<&str>)
                    .bind(None::<i32>)
                    .bind(Arg::Bytes(None))
                    .bind(Arg::Time(None)),
            )
            .await
            .unwrap();
        assert!(nulls.get::<_, Option<&str>>(0).is_none());
        assert!(nulls.get::<_, Option<Int>>(1).is_none());
        assert!(nulls.get::<_, Option<&[u8]>>(2).is_none());
        assert!(nulls.get::<_, Option<Time>>(3).is_none());

        // A date before the epoch, one before Postgres's, and a year BC.
        for millis in [-1, 0, 1_742_984_105_076, -62_198_755_200_000] {
            let mut sql = Sql::new("workflow");
            sql.push("SELECT t, extract(epoch FROM t)::float8 * 1000 FROM (SELECT ")
                .time(millis)
                .push("::timestamptz AS t) v");
            let row = queries.fetch(sql).await.unwrap().remove(0);
            assert_eq!(row.get::<_, Time>(0).0, Timestamp(millis), "{prepared}");
            assert_eq!(row.get::<_, f64>(1).round() as i64, millis, "{prepared}");
        }
    }
    pool.close();
}

/// A time of finer precision is read to the nearest millisecond.
#[tokio::test]
async fn times_are_read_to_the_millisecond() {
    let Some(url) = database_url() else {
        return;
    };
    let pool = Connector::new(&url).unwrap().pool(1).unwrap();
    let times = "SELECT '2025-01-01 00:00:00.0014+00'::timestamptz, '2025-01-01 00:00:00.0015+00'::timestamptz";
    let row = Queries::new(pool.clone(), true)
        .fetch_one(statement(times))
        .await
        .unwrap();
    let start = 1_735_689_600_000;
    assert_eq!(row.get::<_, Time>(0).0, Timestamp(start + 1));
    assert_eq!(row.get::<_, Time>(1).0, Timestamp(start + 2));
    pool.close();
}
