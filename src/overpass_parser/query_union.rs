use crate::sql_dialect::sql_dialect::SqlDialect;
use pest::iterators::Pair;

use derivative::Derivative;
use regex::Regex;

use super::{
    Rule,
    query::Query,
    subrequest::{QueryType, SubrequestJoin},
};

use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub enum Operation {
    Union,
    Difference,
}

impl Operation {
    pub const fn as_sql(&self) -> &'static str {
        match self {
            Operation::Union => "UNION",
            Operation::Difference => "EXCEPT",
        }
    }
}

#[derive(Derivative)]
#[derivative(Default)]
#[derive(Debug, Clone)]
pub struct QueryUnion {
    pub queries: Vec<Box<(Operation, QueryType)>>,
    pub asignation: Option<Box<str>>,
}

impl Query for QueryUnion {
    fn from_pest(pair: Pair<Rule>) -> Result<Box<Self>, pest::error::Error<Rule>> {
        let mut query_union = QueryUnion::default();
        let mut operation = Operation::Union;
        for inner_pair in pair.into_inner() {
            match inner_pair.as_rule() {
                Rule::query_sequence => {
                    for query in inner_pair.into_inner() {
                        {
                            let query_type = QueryType::from_pest(query)?;
                            query_union
                        .queries
                        .push(Box::new((operation.clone(), *query_type)))
                        }
                    }
                    operation = Operation::Union;
                }
                Rule::query_difference => {
                    operation = Operation::Difference;
                }
                Rule::asignation => {
                    query_union.asignation = Some(
                        inner_pair
                            .into_inner()
                            .find(|p| p.as_rule() == Rule::ID)
                            .map(|p| p.as_str())
                            .unwrap()
                            .into(),
                    );
                }
                _ => {
                    return Err(pest::error::Error::new_from_span(
                        pest::error::ErrorVariant::CustomError {
                            message: format!(
                                "Unexpected rule in QueryUnion: {:?}",
                                inner_pair.as_rule()
                            ),
                        },
                        inner_pair.as_span(),
                    ));
                }
            }
        }
        Ok(Box::new(query_union))
    }

    fn to_sql(
        &self,
        sql_dialect: &(dyn SqlDialect + Send + Sync),
        srid: &str,
        default_set: &str,
    ) -> Vec<SubrequestJoin> {
        let mut ret = Vec::new();
        let mut precomputed = Vec::new();
        let mut previous_default_set = default_set.to_string();
        let replace = Regex::new(r"^").unwrap();

        let mut clauses = Vec::new();
        self.queries.iter().enumerate().for_each(|(index, query)| {
            let sjs = query
                .1
                .to_sql(sql_dialect, srid, previous_default_set.as_str());
            sjs.iter().for_each(|sj| {
                precomputed.extend(sj.precompute.clone().unwrap_or_default());
                let set = match sj
                    .precompute_set
                    .clone()
                    .or(query.1.asignation().map(|a| a.to_string()))
                {
                    Some(asignation) => asignation.to_string(),
                    None => {
                        previous_default_set = COUNTER.fetch_add(1, Ordering::SeqCst).to_string();
                        previous_default_set.clone()
                    }
                };
                if sj.precompute_set.is_some() {
                    ret.push(sj.clone());
                } else {
                    clauses.push((
                        set,
                        if index == 0 {
                            None
                        } else {
                            Some(query.0.clone())
                        },
                        sj.clauses.clone(),
                    ));
                }
            })
        });

        if !clauses.is_empty() {
            let with = clauses
                .iter()
                .map(|(set, _operation, sql)| {
                    format!("_{set} AS (\n{}\n)", replace.replace_all(sql, ""))
                })
                .collect::<Vec<String>>()
                .join(",\n");

            let asignations = clauses
                .iter()
                .map(|(set, operation, _sql)| {
                    format!(
                        "{}(SELECT * FROM _{set})",
                        if operation.is_some() {
                            format!("{}\n    ", operation.as_ref().unwrap().as_sql())
                        } else {
                            "".to_string()
                        }
                    )
                })
                .collect::<Vec<String>>()
                .join("\n    ");

            ret.push(SubrequestJoin {
                precompute_set: None,
                precompute: Some(precomputed),
                from: None,
                clauses: format!(
                    "WITH
{with}
SELECT DISTINCT ON(osm_type, id)
    *
FROM (
    {asignations}
) AS t
ORDER BY
    osm_type, id"
                ),
            });
        }
        ret
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        overpass_parser::{parse_query, subrequest::SubrequestType},
        sql_dialect::postgres::postgres::Postgres,
    };
    use pretty_assertions::assert_eq;

    fn parse(query: &str) -> QueryUnion {
        match parse_query(query) {
            Ok(parsed) => match parsed.subrequest.queries[0].as_ref() {
                SubrequestType::QueryType(query_type) => match query_type {
                    QueryType::QueryUnion(query_union) => query_union.clone(),
                    _ => panic!(
                        "Expected QueryUnion, found {:?}",
                        parsed.subrequest.queries[1]
                    ),
                },
                _ => panic!(
                    "Expected QueryUnion, found {:?}",
                    parsed.subrequest.queries[0]
                ),
            },
            Err(e) => panic!("Failed to parse query: {e}"),
        }
    }

    #[test]
    fn test_matches_to_sql() {
        let d = &Postgres::default() as &(dyn SqlDialect + Send + Sync);

        assert_eq!(
            "WITH
_a AS (
SELECT
    node_by_geom.*
FROM
    node_by_geom
WHERE
    node_by_geom.osm_type = 'n'
),
_b AS (
SELECT
    way_by_geom.*
FROM
    way_by_geom
WHERE
    way_by_geom.osm_type = 'w'
)
SELECT DISTINCT ON(osm_type, id)
    *
FROM (
    (SELECT * FROM _a)
    EXCEPT
    (SELECT * FROM _b)
) AS t
ORDER BY
    osm_type, id",
            parse("(node->.a; - way->.b;);").to_sql(d, "9999", "_")[0].clauses
        )
    }
}
