// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::expr::SqlExpr;
use nodedb_types::Value;

fn predicate(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.to_owned(),
        op,
        value,
        clauses: vec![],
        expr: None,
    }
}

#[test]
fn native_filters_share_typed_value_semantics() {
    let decimal = Value::Decimal("9007199254740993.125".parse().unwrap());
    let row = Value::Object(std::collections::HashMap::from([
        ("v".to_owned(), decimal.clone()),
        ("other".to_owned(), decimal.clone()),
        (
            "array".to_owned(),
            Value::Array(vec![Value::Integer(2), Value::Integer(42)]),
        ),
        ("yes".to_owned(), Value::Bool(true)),
        ("null".to_owned(), Value::Null),
    ]));
    let bytes = zerompk::to_msgpack_vec(&row).unwrap();
    let crs = CrsContext::builtin_only();
    let mut expr = predicate("", FilterOp::Expr, Value::Null);
    expr.expr = Some(SqlExpr::Column("yes".to_owned()));
    for filter in [
        predicate("v", FilterOp::Eq, decimal),
        predicate("v", FilterOp::EqColumn, Value::String("other".to_owned())),
        predicate("array", FilterOp::ArrayContains, Value::Integer(42)),
        predicate("null", FilterOp::IsNull, Value::Null),
        predicate("missing", FilterOp::IsNull, Value::Null),
        expr,
    ] {
        let expected = filter.matches_value(&row, &crs).unwrap();
        assert!(expected);
        assert_eq!(filter.matches_binary(&bytes, &crs).unwrap(), expected);
        assert_eq!(
            filter
                .matches_binary_indexed(&bytes, &FieldIndex::empty(), &crs)
                .unwrap(),
            expected
        );
    }
}

#[test]
fn plain_tag_shaped_arrays_remain_arrays_in_filters() {
    let bytes = nodedb_types::json_to_msgpack(&serde_json::json!({"v": [2, 42]})).unwrap();
    let filter = predicate("v", FilterOp::ArrayContains, Value::Integer(42));
    assert!(
        filter
            .matches_binary(&bytes, &CrsContext::builtin_only())
            .unwrap()
    );
}

#[test]
fn malformed_native_filter_bodies_return_errors() {
    let bytes = [0x92, 7, 0x81, 0xa1, b'v', 0x91, 2];
    let filter = predicate("v", FilterOp::IsNull, Value::Null);
    let crs = CrsContext::builtin_only();
    assert!(filter.matches_binary(&bytes, &crs).is_err());
    assert!(
        filter
            .matches_binary_indexed(&bytes, &FieldIndex::empty(), &crs)
            .is_err()
    );
}

/// Every filter answers the same on three routes: the value path, the native
/// tagged format (both binary entry points decode it and call the value path),
/// and plain MessagePack, the only format that reaches the byte-level `eval_op`.
fn answers(row: &Value, filter: &ScanFilter) -> bool {
    let crs = CrsContext::builtin_only();
    let native = zerompk::to_msgpack_vec(row).unwrap();
    let plain = nodedb_types::json_to_msgpack(&serde_json::Value::from(row.clone())).unwrap();
    let value = filter.matches_value(row, &crs).unwrap();
    for (route, bytes) in [("native", &native), ("plain", &plain)] {
        assert_eq!(
            filter.matches_binary(bytes, &crs).unwrap(),
            value,
            "matches_binary on {route} msgpack"
        );
        // The native format decodes and skips the index, and plain MessagePack
        // reads fields through it, so the index must describe the document.
        let index = FieldIndex::build(bytes, 0).unwrap_or_else(FieldIndex::empty);
        assert_eq!(
            filter.matches_binary_indexed(bytes, &index, &crs).unwrap(),
            value,
            "matches_binary_indexed on {route} msgpack"
        );
    }
    value
}

fn list(items: &[Value]) -> Value {
    Value::Array(items.to_vec())
}

fn mgr_row(mgr: Value) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("mgr".to_owned(), mgr),
        ("other".to_owned(), Value::Null),
    ]))
}

#[test]
fn a_comparison_with_a_null_cell_matches_no_row() {
    let row = mgr_row(Value::Null);
    let one = Value::Integer(1);
    for filter in [
        predicate("mgr", FilterOp::Eq, Value::Null),
        predicate("mgr", FilterOp::Eq, one.clone()),
        predicate("mgr", FilterOp::Ne, one.clone()),
        predicate("mgr", FilterOp::In, list(&[one.clone(), Value::Null])),
        predicate(
            "mgr",
            FilterOp::NotIn,
            list(&[one.clone(), Value::Integer(2)]),
        ),
        predicate("mgr", FilterOp::NotIn, list(&[one.clone(), Value::Null])),
        predicate("mgr", FilterOp::EqColumn, Value::String("other".to_owned())),
        predicate("mgr", FilterOp::NeColumn, Value::String("other".to_owned())),
    ] {
        assert!(!answers(&row, &filter), "{filter:?}");
    }
}

#[test]
fn a_null_operand_matches_no_row() {
    let row = mgr_row(Value::Integer(3));
    let one = Value::Integer(1);
    assert!(!answers(&row, &predicate("mgr", FilterOp::Eq, Value::Null)));
    assert!(!answers(&row, &predicate("mgr", FilterOp::Ne, Value::Null)));
    // `NOT IN` with a NULL in the list is never true.
    assert!(!answers(
        &row,
        &predicate("mgr", FilterOp::NotIn, list(&[one.clone(), Value::Null]))
    ));
    // `IN` with a NULL in the list still matches a listed value.
    assert!(answers(
        &row,
        &predicate("mgr", FilterOp::In, list(&[Value::Integer(3), Value::Null]))
    ));
}

#[test]
fn a_comparison_with_a_known_cell_keeps_its_answer() {
    let row = mgr_row(Value::Integer(3));
    let one = Value::Integer(1);
    assert!(answers(&row, &predicate("mgr", FilterOp::Ne, one.clone())));
    assert!(answers(
        &row,
        &predicate(
            "mgr",
            FilterOp::NotIn,
            list(&[one.clone(), Value::Integer(2)])
        )
    ));
    assert!(answers(
        &row,
        &predicate("mgr", FilterOp::Eq, Value::Integer(3))
    ));
    assert!(!answers(&row, &predicate("mgr", FilterOp::Eq, one)));
}

/// Three-valued truth of `cell <op> operand`. `None` is unknown.
fn truth(op: FilterOp, cell: &Value, operand: &Value) -> Option<bool> {
    let scalar = |compare: fn(i64, i64) -> bool| match (cell, operand) {
        (Value::Integer(c), Value::Integer(k)) => Some(compare(*c, *k)),
        _ => None,
    };
    let in_list = || -> Option<bool> {
        let Value::Array(items) = operand else {
            return None;
        };
        if cell.is_null() {
            return None;
        }
        if items.iter().any(|item| item == cell) {
            return Some(true);
        }
        if items.iter().any(Value::is_null) {
            None
        } else {
            Some(false)
        }
    };
    match op {
        FilterOp::Eq => scalar(|c, k| c == k),
        FilterOp::Ne => scalar(|c, k| c != k),
        FilterOp::Gt => scalar(|c, k| c > k),
        FilterOp::Gte => scalar(|c, k| c >= k),
        FilterOp::Lt => scalar(|c, k| c < k),
        FilterOp::Lte => scalar(|c, k| c <= k),
        FilterOp::In => in_list(),
        FilterOp::NotIn => in_list().map(|found| !found),
        other => panic!("no reference truth for {other:?}"),
    }
}

/// Ternary logic partitioning. For a predicate `p`, every row lands in exactly
/// one of `p`, `NOT p` and `p IS NULL` (unknown). The two operators of a pair
/// never both match, and a row in neither is the unknown one. The value path
/// and both binary paths must agree on every cell, through `answers`.
#[test]
fn every_cell_lands_in_exactly_one_ternary_partition() {
    let cells = [
        Value::Null,
        Value::Integer(0),
        Value::Integer(1),
        Value::Integer(2),
        Value::Integer(3),
    ];
    let scalars = [Value::Null, Value::Integer(1), Value::Integer(2)];
    let lists = [
        list(&[Value::Integer(1), Value::Integer(2)]),
        list(&[Value::Integer(1), Value::Null]),
        list(&[Value::Null]),
    ];
    let mut cases: Vec<(FilterOp, FilterOp, &Value)> = Vec::new();
    for operand in &scalars {
        for (p, q) in [
            (FilterOp::Eq, FilterOp::Ne),
            (FilterOp::Gt, FilterOp::Lte),
            (FilterOp::Gte, FilterOp::Lt),
        ] {
            cases.push((p, q, operand));
        }
    }
    for operand in &lists {
        cases.push((FilterOp::In, FilterOp::NotIn, operand));
    }

    for cell in &cells {
        let row = mgr_row(cell.clone());
        for (p, q, operand) in &cases {
            let p_matches = answers(&row, &predicate("mgr", *p, (*operand).clone()));
            let q_matches = answers(&row, &predicate("mgr", *q, (*operand).clone()));
            let p_truth = truth(*p, cell, operand);
            let q_truth = truth(*q, cell, operand);
            let at = format!("cell {cell:?}, {p:?} / {q:?}, operand {operand:?}");
            assert_eq!(p_matches, p_truth == Some(true), "p: {at}");
            assert_eq!(q_matches, q_truth == Some(true), "NOT p: {at}");
            assert!(!(p_matches && q_matches), "p and NOT p both match: {at}");
            assert_eq!(
                !p_matches && !q_matches,
                p_truth.is_none(),
                "a row in neither is the unknown one: {at}"
            );
        }
    }
}
