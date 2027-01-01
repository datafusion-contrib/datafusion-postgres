//! `information_schema` constraint views that DataFusion does not provide.
//!
//! BI tools and drivers read keys and indexes from these rather than from
//! `pg_catalog`: Power BI's navigator joins `table_constraints` with
//! `key_column_usage` and queries `referential_constraints` twice, Npgsql's
//! `GetSchema` does the same, and SQLAlchemy reads them for `UNIQUE`. Without
//! the views those clients fail outright, so the rows come from DataFusion's
//! own constraint metadata for every live table. DataFusion has no foreign
//! keys, so `referential_constraints` is correctly empty.
//!
//! Column names and types follow PostgreSQL; constraint names follow its
//! `<table>_<columns>_pkey` / `_key` convention so tools display the familiar
//! `users_pkey`.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;

use crate::pg_catalog::catalog_info::CatalogInfo;

/// `information_schema.table_constraints`
#[derive(Debug)]
pub(crate) struct TableConstraints<C> {
    schema: SchemaRef,
    catalog_list: C,
}

/// `information_schema.key_column_usage`
#[derive(Debug)]
pub(crate) struct KeyColumnUsage<C> {
    schema: SchemaRef,
    catalog_list: C,
}

/// `information_schema.referential_constraints`: DataFusion has no foreign keys.
#[derive(Debug)]
pub(crate) struct ReferentialConstraints {
    schema: SchemaRef,
}

/// `information_schema.character_sets`: one row, the server's encoding.
#[derive(Debug)]
pub(crate) struct CharacterSets {
    schema: SchemaRef,
    batch: RecordBatch,
}

fn not_null(name: &str) -> Field {
    Field::new(name, DataType::Utf8, false)
}

fn table_constraints_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        not_null("constraint_catalog"),
        not_null("constraint_schema"),
        not_null("constraint_name"),
        not_null("constraint_type"),
        not_null("table_catalog"),
        not_null("table_schema"),
        not_null("table_name"),
        Field::new("is_deferrable", DataType::Boolean, false),
        Field::new("initially_deferred", DataType::Boolean, false),
        Field::new("enforced", DataType::Boolean, false),
        Field::new("nulls_distinct", DataType::Boolean, false),
    ]))
}

fn key_column_usage_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        not_null("constraint_catalog"),
        not_null("constraint_schema"),
        not_null("constraint_name"),
        not_null("table_catalog"),
        not_null("table_schema"),
        not_null("table_name"),
        not_null("column_name"),
        Field::new("ordinal_position", DataType::Int32, false),
        Field::new("position_in_unique_constraint", DataType::Int32, true),
    ]))
}

/// One declared key of a table, as the views report it.
struct Key {
    table: String,
    name: String,
    kind: &'static str,
    columns: Vec<String>,
}

/// List a table's primary key and unique constraints, skipping tables whose
/// constraints reference columns that no longer exist.
async fn keys<C: CatalogInfo>(
    catalog_list: &C,
    catalog: &str,
    schema: &str,
    table: &str,
) -> Result<Vec<Key>> {
    let Some(constraints) = catalog_list
        .table_constraints(catalog, schema, table)
        .await?
    else {
        return Ok(vec![]);
    };
    let Some(table_schema) = catalog_list.table_schema(catalog, schema, table).await? else {
        return Ok(vec![]);
    };
    let column_name = |index: usize| table_schema.fields().get(index).map(|f| f.name().clone());
    let mut keys = Vec::new();
    for constraint in constraints.iter() {
        let (kind, indices) = match constraint {
            datafusion::common::Constraint::PrimaryKey(indices) => ("PRIMARY KEY", indices),
            datafusion::common::Constraint::Unique(indices) => ("UNIQUE", indices),
        };
        let Some(columns) = indices
            .iter()
            .map(|&i| column_name(i))
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        // PostgreSQL: `<table>_pkey` for the primary key, `<table>_<cols>_key`.
        let name = if kind == "PRIMARY KEY" {
            format!("{table}_pkey")
        } else {
            format!("{table}_{}_key", columns.join("_"))
        };
        keys.push(Key {
            table: table.to_owned(),
            name,
            kind,
            columns,
        });
    }
    Ok(keys)
}

/// Every key of every base table in every catalog.
async fn all_keys<C: CatalogInfo>(catalog_list: &C) -> Result<Vec<(String, String, Key)>> {
    let mut rows = Vec::new();
    for catalog in catalog_list.catalog_names().await? {
        let Some(schemas) = catalog_list.schema_names(&catalog).await? else {
            continue;
        };
        for schema in schemas {
            // Only user tables carry constraints; resolving DataFusion's own
            // system views from inside a running query would re-enter the
            // catalog.
            if matches!(schema.as_str(), "information_schema" | "pg_catalog") {
                continue;
            }
            let Some(tables) = catalog_list.table_names(&catalog, &schema).await? else {
                continue;
            };
            for table in tables {
                for key in keys(catalog_list, &catalog, &schema, &table).await? {
                    rows.push((catalog.clone(), schema.clone(), key));
                }
            }
        }
    }
    Ok(rows)
}

/// Turn the session's keys into this view's rows.
trait KeyRows {
    fn build(&self, keys: &[(String, String, Key)]) -> Result<RecordBatch>;
}

macro_rules! view {
    ($name:ident, $schema_fn:expr) => {
        impl<C: CatalogInfo> KeyRows for $name<C> {
            fn build(&self, keys: &[(String, String, Key)]) -> Result<RecordBatch> {
                self.rows(keys)
            }
        }

        impl<C: CatalogInfo> $name<C> {
            pub(crate) fn new(catalog_list: C) -> Self {
                Self {
                    schema: $schema_fn(),
                    catalog_list,
                }
            }

            async fn get_data(this: Self) -> Result<RecordBatch> {
                let keys = all_keys(&this.catalog_list).await?;
                this.build(&keys)
            }
        }

        impl<C: CatalogInfo> PartitionStream for $name<C> {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }

            fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
                let this = Self {
                    schema: self.schema.clone(),
                    catalog_list: self.catalog_list.clone(),
                };
                Box::pin(RecordBatchStreamAdapter::new(
                    this.schema.clone(),
                    futures::stream::once(async move { Self::get_data(this).await }),
                ))
            }
        }
    };
}

view!(TableConstraints, table_constraints_schema);
view!(KeyColumnUsage, key_column_usage_schema);

impl<C: CatalogInfo> TableConstraints<C> {
    fn rows(&self, keys: &[(String, String, Key)]) -> Result<RecordBatch> {
        let mut catalog = Vec::new();
        let mut schema = Vec::new();
        let mut name = Vec::new();
        let mut kind = Vec::new();
        let mut table = Vec::new();
        let (mut table_catalog, mut table_schema) = (Vec::new(), Vec::new());
        let (mut deferrable, mut deferred, mut enforced, mut nulls_distinct) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (c, s, key) in keys {
            catalog.push(c.clone());
            schema.push(s.clone());
            name.push(key.name.clone());
            kind.push(key.kind);
            table.push(key.table.clone());
            table_catalog.push(c.clone());
            table_schema.push(s.clone());
            deferrable.push(false);
            deferred.push(false);
            enforced.push(true);
            nulls_distinct.push(key.kind != "PRIMARY KEY");
        }
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(catalog)),
            Arc::new(StringArray::from(schema)),
            Arc::new(StringArray::from(name)),
            Arc::new(StringArray::from(kind)),
            Arc::new(StringArray::from(table_catalog)),
            Arc::new(StringArray::from(table_schema)),
            Arc::new(StringArray::from(table)),
            Arc::new(datafusion::arrow::array::BooleanArray::from(deferrable)),
            Arc::new(datafusion::arrow::array::BooleanArray::from(deferred)),
            Arc::new(datafusion::arrow::array::BooleanArray::from(enforced)),
            Arc::new(datafusion::arrow::array::BooleanArray::from(nulls_distinct)),
        ];
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }
}

impl<C: CatalogInfo> KeyColumnUsage<C> {
    fn rows(&self, keys: &[(String, String, Key)]) -> Result<RecordBatch> {
        let (mut catalog, mut schema, mut name, mut table, mut column) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut table_catalog, mut table_schema) = (Vec::new(), Vec::new());
        let (mut ordinal, mut position) = (Vec::new(), Vec::new());
        for (c, s, key) in keys {
            for (i, col) in key.columns.iter().enumerate() {
                catalog.push(c.clone());
                schema.push(s.clone());
                name.push(key.name.clone());
                table_catalog.push(c.clone());
                table_schema.push(s.clone());
                table.push(key.table.clone());
                column.push(col.clone());
                ordinal.push(i as i32 + 1);
                position.push(if key.kind == "PRIMARY KEY" {
                    None
                } else {
                    Some(i as i32 + 1)
                });
            }
        }
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(catalog)),
            Arc::new(StringArray::from(schema)),
            Arc::new(StringArray::from(name)),
            Arc::new(StringArray::from(table_catalog)),
            Arc::new(StringArray::from(table_schema)),
            Arc::new(StringArray::from(table)),
            Arc::new(StringArray::from(column)),
            Arc::new(Int32Array::from(ordinal)),
            Arc::new(Int32Array::from(position)),
        ];
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }
}

impl ReferentialConstraints {
    pub(crate) fn new() -> Self {
        let schema = Arc::new(Schema::new(vec![
            not_null("constraint_catalog"),
            not_null("constraint_schema"),
            not_null("constraint_name"),
            not_null("unique_constraint_catalog"),
            not_null("unique_constraint_schema"),
            not_null("unique_constraint_name"),
            not_null("match_option"),
            not_null("update_rule"),
            not_null("delete_rule"),
        ]));
        Self { schema }
    }
}

impl PartitionStream for ReferentialConstraints {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let empty = RecordBatch::new_empty(self.schema.clone());
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures::stream::once(async move { Ok(empty) }),
        ))
    }
}

impl CharacterSets {
    pub(crate) fn new() -> Self {
        // Every column is nullable in PostgreSQL: the catalog and schema of
        // the built-in character set are empty.
        let schema = Arc::new(Schema::new(
            [
                "character_set_catalog",
                "character_set_schema",
                "character_set_name",
                "character_repertoire",
                "form_of_use",
                "default_collate_catalog",
                "default_collate_schema",
                "default_collate_name",
            ]
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true))
            .collect::<Vec<_>>(),
        ));
        // PostgreSQL reports a single row: UTF8, no catalog/schema, collation C.
        let null = StringArray::from(vec![None::<&str>]);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(null.clone()) as ArrayRef,
                Arc::new(null.clone()),
                Arc::new(StringArray::from(vec![Some("UTF8")])),
                Arc::new(null.clone()),
                Arc::new(null.clone()),
                Arc::new(null.clone()),
                Arc::new(null.clone()),
                Arc::new(StringArray::from(vec![Some("C")])),
            ],
        )
        .expect("character_sets schema matches its single row");
        Self { schema, batch }
    }
}

impl PartitionStream for CharacterSets {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batch = self.batch.clone();
        Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures::stream::once(async move { Ok(batch) }),
        ))
    }
}
