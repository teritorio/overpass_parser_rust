use derivative::Derivative;
use pest::iterators::Pair;
use strum_macros::EnumString;

use crate::{overpass_parser::selectors::Selector, sql_dialect::sql_dialect::SqlDialect};

use super::Rule;

#[derive(Debug, Clone, Copy, PartialEq, EnumString)]
#[strum(serialize_all = "lowercase", ascii_case_insensitive)]
pub enum AggFn {
    Set,
    Gcat,
}

#[derive(Derivative)]
#[derivative(Default)]
#[derive(Debug, Clone)]
pub struct Evaluator {
    pub fn_call: Option<Box<str>>,

    pub agg_set: Option<Box<str>>,
    pub fn_agg_call: Option<AggFn>,

    pub param: Option<Box<Evaluator>>,

    pub tag_call: Option<Box<str>>,

    pub static_value: Option<Box<str>>,
}

impl Evaluator {
    pub fn from_pest(pair: Pair<Rule>) -> Result<Self, pest::error::Error<Rule>> {
        let mut evaluator = Evaluator::default();
        for inner_pair in pair.into_inner() {
            match inner_pair.as_rule() {
                Rule::eval_fn => {
                    evaluator.fn_call = Some(
                        inner_pair
                            .into_inner()
                            .find(|p| p.as_rule() == Rule::ID)
                            .map(|p| p.as_str())
                            .unwrap()
                            .into(),
                    );
                }
                Rule::eval_tag => {
                    let tag = Selector::unquote(
                        inner_pair
                            .into_inner()
                            .find(|p| p.as_rule() == Rule::key)
                            .map(|p| p.as_str())
                            .unwrap(),
                    );
                    evaluator.tag_call = Some(tag.into());
                }
                Rule::eval_agg => {
                    for inner_pair in inner_pair.into_inner() {
                        match inner_pair.as_rule() {
                            Rule::ID => {
                                evaluator.agg_set = Some(inner_pair.as_str().into());
                            }
                            Rule::eval_agg_fn => {
                                evaluator.fn_agg_call = Some(
                                    inner_pair
                                        .as_str()
                                        .parse()
                                        .map_err(|e| pest::error::Error::new_from_span(
                                            pest::error::ErrorVariant::CustomError {
                                                message: format!("Evaluator agg function unimplemented {}: {}", inner_pair.as_str(), e),
                                            },
                                            inner_pair.as_span(),
                                        ))?);
                            }
                            Rule::eval => {
                                let param = Evaluator::from_pest(inner_pair)?;
                                evaluator.param = Some(Box::new(param))
                            },
                            _ => {
                                return Err(pest::error::Error::new_from_span(
                                    pest::error::ErrorVariant::CustomError {
                                        message: format!(
                                            "Invalid rule {:?} for eval_agg",
                                            inner_pair.as_rule()
                                        ),
                                    },
                                    inner_pair.as_span(),
                                ));
                            }
                        }
                    }
                }
                Rule::STRING => {
                    evaluator.static_value = Some(inner_pair.as_str().to_string().into());
                }
                Rule::number => {
                    evaluator.static_value = Some(inner_pair.as_str().to_string().into());
                }
                _ => {
                    return Err(pest::error::Error::new_from_span(
                        pest::error::ErrorVariant::CustomError {
                            message: format!(
                                "Invalid rule {:?} for Evaluator",
                                inner_pair.as_rule()
                            ),
                        },
                        inner_pair.as_span(),
                    ));
                }
            }
        }
        Ok(evaluator)
    }

    pub fn to_sql(
        &self,
        sql_dialect: &(dyn SqlDialect + Send + Sync),
        _srid: &str,
        _default_set: &str,
    ) -> String {
        if let Some(static_value) = self.static_value.as_ref() {
            sql_dialect.escape_literal(static_value)
        } else if let Some(fn_call) = &self.fn_call {
            let mut name = fn_call.as_ref();
            if name == "type" {
                name = "osm_type"
            } else if name == "timestamp" {
                name = "created"
            } else if name == "lon" {
                name = "ST_Y(ST_PointOnSurface(geom))"
            } else if name == "lat" {
                name = "ST_X(ST_PointOnSurface(geom))"
            }
            name.to_string()
        } else if let Some(tag_call) = self.tag_call.as_ref() {
            format!("tags ->> {}", sql_dialect.escape_literal(tag_call))
        } else if let Some(fn_agg_call) = self.fn_agg_call.as_ref()
            && let Some(param) = self.param.as_ref()
        {
            match fn_agg_call {
                AggFn::Set => {
                    format!(
                        "(SELECT string_agg(DISTINCT {}, ';') FROM _{})",
                        param.to_sql(sql_dialect, _srid, _default_set),
                        self.agg_set.as_ref().unwrap()
                    )
                }
                AggFn::Gcat => {
                    format!(
                        "(SELECT ST_Union({}) FROM _{})",
                        param.to_sql(sql_dialect, _srid, _default_set),
                        self.agg_set.as_ref().unwrap()
                    )
                }
            }
        } else {
            panic!("Evaluator must have either a static value or a function call")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overpass_parser::parse_query;
    use crate::overpass_parser::subrequest::{QueryType, SubrequestType};
    use pretty_assertions::assert_eq;

    fn parse(query: &str) -> Evaluator {
        match parse_query(format!("convert node a={query};").as_str()) {
            Ok(parsed) => match parsed.subrequest.queries[0].as_ref() {
                SubrequestType::QueryType(query_type) => match query_type {
                    QueryType::QueryConvert(convert) => convert.converts[0].source.clone().unwrap(),
                    _ => panic!(
                        "Expected a QueryConvert, got {:?}",
                        parsed.subrequest.queries[0]
                    ),
                },
                _ => panic!(
                    "Expected QueryForeach, found {:?}",
                    parsed.subrequest.queries[0]
                ),
            },
            Err(e) => panic!("Failed to parse query: {e}"),
        }
    }

    #[test]
    fn test_parse_constant() {
        let query = "a";
        let eval = parse(query);
        assert_eq!(eval.static_value, Some("a".into()));
    }

    #[test]
    fn test_parse_function() {
        let query = "id()";
        let eval = parse(query);
        assert_eq!(eval.fn_call, Some("id".into()));
    }

    #[test]
    fn test_parse_tag() {
        let query = "t['h']";
        let eval = parse(query);
        assert_eq!(eval.tag_call, Some("h".into()));
    }

    #[test]
    fn test_parse_agg_set() {
        let query = "r.set(t['ref'])";
        let eval = parse(query);
        assert_eq!(eval.agg_set, Some("r".into()));
        assert_eq!(eval.param.unwrap().tag_call, Some("ref".into()));
    }

    #[test]
    fn test_parse_agg_gcat() {
        let query = "r.gcat(geom())";
        let eval = parse(query);
        assert_eq!(eval.agg_set, Some("r".into()));
        assert_eq!(eval.fn_agg_call, Some(AggFn::Gcat));
        assert_eq!(eval.param.unwrap().fn_call, Some("geom".into()));
    }
}
