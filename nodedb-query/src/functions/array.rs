// SPDX-License-Identifier: Apache-2.0

//! Array scalar functions.

use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Value> {
    let v = match name {
        "array_length" | "cardinality" => match args.first() {
            Some(Value::Array(arr)) => Value::Integer(arr.len() as i64),
            _ => Value::Null,
        },
        "array_append" => {
            let mut arr = match args.first() {
                Some(Value::Array(a)) => a.clone(),
                _ => return Some(Value::Null),
            };
            if let Some(val) = args.get(1) {
                arr.push(val.clone());
            }
            Value::Array(arr)
        }
        "array_prepend" => {
            let val = args.first().cloned().unwrap_or(Value::Null);
            let mut arr = match args.get(1) {
                Some(Value::Array(a)) => a.clone(),
                _ => return Some(Value::Null),
            };
            arr.insert(0, val);
            Value::Array(arr)
        }
        "array_remove" => {
            let arr = match args.first() {
                Some(Value::Array(a)) => a,
                _ => return Some(Value::Null),
            };
            let needle = args.get(1).unwrap_or(&Value::Null);
            Value::Array(arr.iter().filter(|v| *v != needle).cloned().collect())
        }
        "array_concat" | "array_cat" => {
            let mut result = match args.first() {
                Some(Value::Array(a)) => a.clone(),
                _ => return Some(Value::Null),
            };
            if let Some(Value::Array(b)) = args.get(1) {
                result.extend(b.iter().cloned());
            }
            Value::Array(result)
        }
        "array_distinct" => {
            let arr = match args.first() {
                Some(Value::Array(a)) => a,
                _ => return Some(Value::Null),
            };
            let mut unique = Vec::new();
            for v in arr {
                if !unique.contains(v) {
                    unique.push(v.clone());
                }
            }
            Value::Array(unique)
        }
        "array_contains" => {
            let arr = match args.first() {
                Some(Value::Array(a)) => a,
                _ => return Some(Value::Bool(false)),
            };
            let needle = args.get(1).unwrap_or(&Value::Null);
            Value::Bool(arr.contains(needle))
        }
        // Three-valued coercing membership for SQL `needle = ANY(array_col)`.
        // Non-array or NULL haystack yields NULL; empty array yields false;
        // NULL needle against a non-empty array yields NULL; a coerced non-NULL
        // match yields true; otherwise NULL if the array held a NULL element,
        // else false.
        "sql_any_eq" => {
            let needle = args.first().unwrap_or(&Value::Null);
            let haystack = args.get(1).unwrap_or(&Value::Null);
            let Value::Array(arr) = haystack else {
                return Some(Value::Null);
            };
            if arr.is_empty() {
                return Some(Value::Bool(false));
            }
            if needle.is_null() {
                return Some(Value::Null);
            }
            let mut saw_null = false;
            for elem in arr {
                if elem.is_null() {
                    saw_null = true;
                } else if crate::value_ops::coerced_eq(needle, elem) {
                    return Some(Value::Bool(true));
                }
            }
            if saw_null {
                Value::Null
            } else {
                Value::Bool(false)
            }
        }
        "array_position" => {
            let arr = match args.first() {
                Some(Value::Array(a)) => a,
                _ => return Some(Value::Null),
            };
            let needle = args.get(1).unwrap_or(&Value::Null);
            match arr.iter().position(|v| v == needle) {
                Some(pos) => Value::Integer((pos + 1) as i64),
                None => Value::Null,
            }
        }
        "array_reverse" => {
            let arr = match args.first() {
                Some(Value::Array(a)) => a,
                _ => return Some(Value::Null),
            };
            let mut reversed = arr.clone();
            reversed.reverse();
            Value::Array(reversed)
        }
        // `ARRAY[a, b, ...]` with a non-literal element lowers to this call,
        // so the array is built per row from the evaluated elements. A NULL
        // element stays a NULL element.
        "make_array" => Value::Array(args.to_vec()),
        _ => return None,
    };
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::try_eval;
    use crate::expr::unary::eval_negate;
    use crate::value_ops::is_truthy;
    use nodedb_types::Value;

    fn any_eq(needle: Value, haystack: Value) -> Value {
        try_eval("sql_any_eq", &[needle, haystack]).expect("sql_any_eq registered")
    }

    #[test]
    fn sql_any_eq_null_needle_yields_unknown_on_non_empty_and_false_on_empty() {
        let with_null = Value::Array(vec![Value::Integer(1), Value::Null]);
        assert_eq!(any_eq(Value::Null, with_null.clone()), Value::Null);
        assert!(!is_truthy(&any_eq(Value::Null, with_null.clone())));
        assert_eq!(
            eval_negate(any_eq(Value::Null, with_null)).unwrap(),
            Value::Null
        );

        assert_eq!(
            any_eq(Value::Null, Value::Array(vec![])),
            Value::Bool(false)
        );
    }

    #[test]
    fn sql_any_eq_non_array_and_null_haystack_yield_unknown() {
        for haystack in [Value::Null, Value::String("x".into()), Value::Integer(1)] {
            let res = any_eq(Value::String("x".into()), haystack);
            assert_eq!(res, Value::Null);
            assert_eq!(eval_negate(res).unwrap(), Value::Null);
        }
    }

    #[test]
    fn sql_any_eq_coerces_values_and_propagates_null_element_on_miss() {
        let ints = Value::Array(vec![Value::Integer(1), Value::Integer(2)]);
        assert_eq!(
            any_eq(Value::String("2".into()), ints.clone()),
            Value::Bool(true)
        );
        assert_eq!(any_eq(Value::Float(2.0), ints.clone()), Value::Bool(true));
        assert_eq!(any_eq(Value::Integer(3), ints), Value::Bool(false));

        let ints_with_null = Value::Array(vec![Value::Integer(1), Value::Null]);
        assert_eq!(
            any_eq(Value::Integer(1), ints_with_null.clone()),
            Value::Bool(true)
        );
        assert_eq!(
            any_eq(Value::Integer(2), ints_with_null.clone()),
            Value::Null
        );
        assert_eq!(
            eval_negate(any_eq(Value::Integer(2), ints_with_null)).unwrap(),
            Value::Null
        );
    }
}
