//! Enumerate every scalar / aggregate / window / table function registered
//! on a default `SessionContext`, one name per line on stdout. Used to keep
//! `gen/datafusion_native.txt` honest.
//!
//! Run with: `cargo run -p datafusion-pg-functions --example enumerate_udfs`.

use std::collections::{BTreeSet, HashMap};

use datafusion::prelude::SessionContext;

fn names<V>(functions: &HashMap<String, V>) -> BTreeSet<String> {
    functions.keys().map(|n| n.to_lowercase()).collect()
}

fn main() {
    let ctx = SessionContext::new();
    let state = ctx.state();

    let scalars = names(state.scalar_functions());
    let aggregates = names(state.aggregate_functions());
    let windows = names(state.window_functions());
    let table_functions = names(state.table_functions());
    let kinds = [
        ("scalar UDFs", &scalars),
        ("aggregate UDFs", &aggregates),
        ("window UDFs", &windows),
        ("table functions", &table_functions),
    ];

    eprintln!(
        "scalar={}, aggregate={}, window={}, table_function={} (total distinct = {})",
        scalars.len(),
        aggregates.len(),
        windows.len(),
        table_functions.len(),
        kinds
            .iter()
            .flat_map(|(_, set)| set.iter())
            .collect::<BTreeSet<_>>()
            .len(),
    );

    for (kind, set) in kinds {
        println!("# {kind}");
        for n in set {
            println!("{n}");
        }
    }

    // Names registered under multiple kinds (e.g. first_value is both agg and window).
    let all_kinds: [(&str, &BTreeSet<String>); 3] = [
        ("scalar", &scalars),
        ("aggregate", &aggregates),
        ("window", &windows),
    ];
    for i in 0..all_kinds.len() {
        for j in (i + 1)..all_kinds.len() {
            let (kind_a, set_a) = all_kinds[i];
            let (kind_b, set_b) = all_kinds[j];
            let overlap: BTreeSet<_> = set_a.intersection(set_b).collect();
            if !overlap.is_empty() {
                eprintln!("overlap [{kind_a} ∩ {kind_b}] ({}):", overlap.len());
                for n in &overlap {
                    eprintln!("  {n}");
                }
            }
        }
    }
}
