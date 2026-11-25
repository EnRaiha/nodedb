// SPDX-License-Identifier: Apache-2.0

//! Bare `DEFAULT` cells in `VALUES` leave their column unsupplied.

use nodedb_sql::types::{
    CollectionInfo, ColumnInfo, EngineType, InsertPlan, SqlDataType, SqlPlan, SqlValue,
};
use nodedb_sql::{SqlCatalog, SqlCatalogError, plan_sql};
use nodedb_types::DatabaseId;

fn column(name: &str, data_type: SqlDataType, default: Option<&str>) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: true,
        is_primary_key: false,
        default: default.map(str::to_string),
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

struct OneCollection(CollectionInfo);

impl SqlCatalog for OneCollection {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        Ok((name == self.0.name).then(|| self.0.clone()))
    }

    fn lookup_array(&self, _: &str) -> Option<nodedb_sql::types::ArrayCatalogView> {
        None
    }

    fn array_exists(&self, _: &str) -> bool {
        false
    }
}

fn collection(columns: Vec<ColumnInfo>) -> CollectionInfo {
    CollectionInfo {
        name: "t".into(),
        engine: EngineType::DocumentStrict,
        columns,
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: false,
        text_indexes: None,
    }
}

fn cell<'a>(row: &'a [(String, SqlValue)], name: &str) -> &'a SqlValue {
    row.iter()
        .find(|(col, _)| col == name)
        .map(|(_, value)| value)
        .unwrap_or_else(|| panic!("row missing {name}: {row:?}"))
}

#[test]
fn a_default_cell_is_not_supplied() {
    let mut id = column("id", SqlDataType::String, None);
    id.is_primary_key = true;
    let catalog = OneCollection(collection(vec![
        id,
        column("n", SqlDataType::Int64, Some("5")),
        column("note", SqlDataType::String, None),
    ]));
    let mut plans = plan_sql(
        "INSERT INTO t (id, n, note) VALUES ('a', 1, 'DEFAULT'), ('b', DEFAULT, default)",
        &catalog,
    )
    .expect("plans");
    let SqlPlan::Insert(InsertPlan { rows, .. }) = plans.pop().expect("one plan") else {
        panic!("expected SqlPlan::Insert");
    };
    assert_eq!(cell(&rows[0], "n"), &SqlValue::Int(1));
    assert_eq!(cell(&rows[0], "note"), &SqlValue::String("DEFAULT".into()));
    assert_eq!(cell(&rows[1], "n"), &SqlValue::Int(5));
    assert!(
        rows[1].iter().all(|(name, _)| name != "note"),
        "an unsupplied column with no DEFAULT is left out, never NULL: {:?}",
        rows[1]
    );
}

#[test]
fn an_all_default_row_materializes_declared_defaults() {
    let mut id = column("id", SqlDataType::String, Some("'k0'"));
    id.is_primary_key = true;
    let catalog = OneCollection(collection(vec![
        id,
        column("n", SqlDataType::Int64, Some("5")),
    ]));
    let mut plans =
        plan_sql("INSERT INTO t (id, n) VALUES (DEFAULT, DEFAULT)", &catalog).expect("plans");
    let SqlPlan::Insert(InsertPlan { rows, .. }) = plans.pop().expect("one plan") else {
        panic!("expected SqlPlan::Insert");
    };
    assert_eq!(cell(&rows[0], "id"), &SqlValue::String("k0".into()));
    assert_eq!(cell(&rows[0], "n"), &SqlValue::Int(5));
}
