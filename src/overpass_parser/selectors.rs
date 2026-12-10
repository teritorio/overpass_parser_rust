use pest::iterators::Pair;
use regex::Regex;

use derivative::Derivative;
use strum_macros::EnumString;

use crate::sql_dialect::sql_dialect::SqlDialect;
use std::collections::HashMap;

use super::Rule;

#[derive(Debug, Clone, Copy, PartialEq, EnumString)]
#[strum(serialize_all = "lowercase", ascii_case_insensitive)]
pub enum Operator {
    #[strum(serialize = "=")]
    Eq,
    #[strum(serialize = "!=")]
    Neq,
    #[strum(serialize = "~")]
    Regex,
    #[strum(serialize = "!~")]
    NotRegex,
}

impl Operator {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Neq => "!=",
            Self::Regex => "~",
            Self::NotRegex => "!~",
        }
    }
}

#[derive(Derivative)]
#[derivative(Default)]
#[derive(Debug, Clone)]
pub struct Selector {
    #[derivative(Default(value = "false"))]
    pub not: bool,
    pub key: Box<str>,
    pub operator: Option<Operator>,
    pub value: Option<Box<str>>,
    pub value_regex: Option<Regex>,
}

impl Selector {
    pub fn unquote(value: &str) -> &str {
        if (value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\''))
        {
            &value[1..value.len() - 1]
        } else {
            value
        }
    }

    pub fn from_pest(pair: Pair<Rule>) -> Result<Self, pest::error::Error<Rule>> {
        let mut selector = Selector::default();
        for inner_pair in pair.into_inner() {
            match inner_pair.as_rule() {
                Rule::not => {
                    selector.not = inner_pair.as_str() == "!";
                }
                Rule::key => {
                    selector.key = Self::unquote(inner_pair.as_str()).into();
                }
                Rule::operator => {
                    selector.operator = Some(
                    inner_pair
                        .as_str()
                        .parse()
                        .map_err(|e| pest::error::Error::new_from_span(
                            pest::error::ErrorVariant::CustomError {
                                message: format!("Unknown operator {}: {}", inner_pair.as_str(), e),
                            },
                            inner_pair.as_span(),
                        ))?);
                }
                Rule::value => {
                    let value = Self::unquote(inner_pair.as_str());
                    let operator = selector.operator.unwrap();
                    if operator == Operator::Regex || operator == Operator::NotRegex {
                        selector.value_regex = Regex::new(value).ok();
                    } else {
                        selector.value = Some(value.into());
                    }
                }
                _ => {
                    return Err(pest::error::Error::new_from_span(
                        pest::error::ErrorVariant::CustomError {
                            message: format!(
                                "Invalid rule {:?} for Selector",
                                inner_pair.as_rule()
                            ),
                        },
                        inner_pair.as_span(),
                    ));
                }
            }
        }
        Ok(selector)
    }

    pub fn matches(&self, tags: &HashMap<&str, &str>) -> Option<Vec<&str>> {
        let m = if self.operator.is_none() {
            let mut c = tags.contains_key(self.key.as_ref());
            if self.not {
                if !c {
                    return Some(vec![]);
                } else {
                    c = !c;
                }
            }
            c
        } else if !tags.contains_key(self.key.as_ref()) {
            false
        } else {
            let value = tags[self.key.as_ref()];
            let operator = self.operator.unwrap();
            if self.value.is_some() {
                let self_value = self.value.as_deref().unwrap();
                match operator {
                    Operator::Eq => value == self_value,
                    Operator::Neq => value != self_value,
                    _ => panic!("Unsupported operator {:?} here", self.operator),
                }
            } else {
                let self_value = self.value_regex.clone().unwrap();
                match operator {
                    Operator::Regex => self_value.is_match(value),
                    Operator::NotRegex => self_value.is_match(value),
                    _ => panic!("Unsupported operator {:?} here", self.operator),
                }
            }
        };

        if m { Some(vec![&self.key]) } else { None }
    }

    pub fn to_sql(
        &self,
        sql_dialect: &(dyn SqlDialect + Send + Sync),
        table: &str,
        _srid: &str,
    ) -> String {
        let key = sql_dialect.hash_exists(table, &self.key);
        if self.operator.is_none() {
            if self.not { format!("NOT {key}") } else { key }
        } else {
            let op = self.operator.unwrap();
            let value = match self.value.as_deref() {
                Some(value) => sql_dialect.escape_literal(value),
                None => match self.value_regex.as_ref() {
                    Some(regex) => sql_dialect.escape_literal(regex.as_str()),
                    None => panic!("Selector without value or value_regex"),
                },
            };
            match op {
                Operator::Eq => {
                    if value.is_empty() {
                        format!("NOT {key}")
                    } else {
                        format!(
                            "({} AND {} = {})",
                            key,
                            sql_dialect.hash_get(table, &self.key),
                            value
                        )
                    }
                }
                Operator::Neq => {
                    format!(
                        "(NOT {} OR {} != {})",
                        key,
                        sql_dialect.hash_get(table, &self.key),
                        value
                    )
                }
                Operator::Regex => {
                    format!(
                        "({} AND {} ~ {})",
                        key,
                        sql_dialect.hash_get(table, &self.key),
                        value
                    )
                }
                Operator::NotRegex => {
                    format!(
                        "(NOT {} OR {} !~ {})",
                        key,
                        sql_dialect.hash_get(table, &self.key),
                        value
                    )
                }
            }
        }
    }

    fn overpass_quote(&self, value: &str) -> String {
        let simple_quote = value.contains('\'');
        let double_quote = value.contains('"');
        let id_char = Regex::new(r"^[-_a-zA-Z0-9]+$").unwrap().is_match(value);
        if simple_quote || double_quote || !id_char {
            if double_quote && !simple_quote {
                format!("'{value}'")
            } else {
                format!("\"{}\"", value.replace('"', "\\\""))
            }
        } else {
            value.to_string()
        }
    }

    pub fn to_overpass(&self) -> String {
        let mut s = String::new();
        s.push('[');
        if let Some(op) = &self.operator {
            s.push_str(self.overpass_quote(&self.key).as_str());
            s.push_str(op.as_str());
            if let Some(value) = &self.value {
                s.push_str(self.overpass_quote(value).as_str());
            } else if let Some(regex) = &self.value_regex {
                s.push_str(self.overpass_quote(regex.as_str()).as_str())
            }
        } else {
            if self.not {
                s.push('!');
            }
            s.push_str(self.overpass_quote(&self.key).as_str());
        }
        s.push(']');
        s
    }
}

#[derive(Derivative)]
#[derivative(Default)]
#[derive(Debug, Clone)]
pub struct Selectors {
    pub selectors: Vec<Selector>,
}

impl Selectors {
    pub fn from_pest(pair: Pair<Rule>) -> Result<Self, pest::error::Error<Rule>> {
        let mut selectors = Vec::new();
        for inner_pair in pair.into_inner() {
            {
                let selector = Selector::from_pest(inner_pair)?;
                selectors.push(selector)
            }
        }
        Ok(Selectors { selectors })
    }

    pub fn matches(&self, tags: &HashMap<&str, &str>) -> Option<Vec<&str>> {
        let m = self
            .selectors
            .iter()
            .map(|selector| selector.matches(tags))
            .collect::<Vec<Option<Vec<&str>>>>();
        if m.clone().into_iter().any(|n| n.is_none()) {
            None
        } else {
            let mut n = m
                .into_iter()
                .flat_map(|n| n.unwrap())
                .collect::<Vec<&str>>();
            n.sort();
            n.dedup();
            Some(n)
        }
    }

    pub fn to_sql(
        &self,
        sql_dialect: &(dyn SqlDialect + Send + Sync),
        table: &str,
        srid: &str,
    ) -> String {
        self.selectors
            .iter()
            .map(|selector| selector.to_sql(sql_dialect, table, srid))
            .collect::<Vec<String>>()
            .join(" AND ")
    }

    pub fn to_overpass(&self) -> String {
        let mut overpass = self
            .selectors
            .iter()
            .map(|selector| selector.to_overpass())
            .collect::<Vec<String>>();
        overpass.sort();
        overpass.join("")
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use std::collections::HashMap;

    use crate::{
        overpass_parser::{
            parse_query,
            subrequest::{QueryType, SubrequestType},
        },
        sql_dialect::{postgres::postgres::Postgres, sql_dialect::SqlDialect},
    };

    use super::Selectors;

    fn parse(query: &str) -> Selectors {
        match parse_query(format!("node{query};").as_str()) {
            Ok(parsed) => match parsed.subrequest.queries[0].as_ref() {
                SubrequestType::QueryType(query_type) => match query_type {
                    QueryType::QueryObjects(query_objets) => query_objets.selectors.clone(),
                    _ => panic!(
                        "Expected a QueryObjects, got {:?}",
                        parsed.subrequest.queries[0]
                    ),
                },
                _ => panic!(
                    "Expected a QueryObjects, got {:?}",
                    parsed.subrequest.queries[0]
                ),
            },
            Err(e) => panic!("Failed to parse query: {e}"),
        }
    }

    #[test]
    fn test_match_value() {
        let selector = parse("[p]");
        assert_eq!(
            selector.matches(&HashMap::from([("p", "+48")])),
            Some(vec!["p"])
        );

        let selector = parse("[p=\"+48\"]");
        assert_eq!(
            selector.matches(&HashMap::from([("p", "+48")])),
            Some(vec!["p"])
        );
        assert_eq!(selector.matches(&HashMap::from([("p", "+4")])), None);

        let selector = parse("[p~4]");
        assert_eq!(
            selector.matches(&HashMap::from([("p", "+48")])),
            Some(vec!["p"])
        );
        assert_eq!(selector.matches(&HashMap::from([("p", "+5")])), None);

        let selector = parse("[highway=footway][footway=traffic_island]");
        assert_eq!(
            selector.matches(&HashMap::from([("footway", "highway")])),
            None
        );
        assert_eq!(
            selector.matches(&HashMap::from([
                ("highway", "footway"),
                ("footway", "traffic_island")
            ])),
            Some(vec!["footway", "highway"])
        );

        let selector = parse("[highway=footway][!footway]");
        assert_eq!(
            selector.matches(&HashMap::from([("highway", "footway")])),
            Some(vec!["highway"])
        );

        assert_eq!(
            selector.matches(&HashMap::from([
                ("highway", "footway"),
                ("footway", "traffic_island")
            ])),
            None
        );
    }

    #[test]
    fn test_matches_to_overpass() {
        let selector = parse("[amenity]");
        assert_eq!(selector.to_overpass(), "[amenity]");

        let selector = parse("[shop=florist]");
        assert_eq!(selector.to_overpass(), "[shop=florist]");

        let selector = parse("[shop~\"pizza.*\"]");
        assert_eq!(selector.to_overpass(), "[shop~\"pizza.*\"]");

        let selector = parse("[highway=footway][footway=traffic_island]");
        assert_eq!(
            selector.to_overpass(),
            "[footway=traffic_island][highway=footway]"
        );

        let selector = parse("[!amenity]");
        assert_eq!(selector.to_overpass(), "[!amenity]");

        let selector = parse("[phone=+42]");
        assert_eq!(selector.to_overpass(), "[phone=\"+42\"]");
        let selector = parse("[p~4]");
        assert_eq!(selector.to_overpass(), "[p~4]");
    }

    #[test]
    fn test_matches_to_sql() {
        let d = &Postgres::default() as &(dyn SqlDialect + Send + Sync);

        assert_eq!(
            parse("[\"amenity\"]").to_sql(d, "_", "9999"),
            "_.tags?'amenity'"
        );
        assert_eq!(
            parse("['amenity']").to_sql(d, "_", "9999"),
            "_.tags?'amenity'"
        );
        assert_eq!(
            parse("[shop=florist]").to_sql(d, "_", "9999"),
            "(_.tags?'shop' AND _.tags->>'shop' = 'florist')"
        );
        assert_eq!(
            parse("[shop=\"florist\"]").to_sql(d, "_", "9999"),
            "(_.tags?'shop' AND _.tags->>'shop' = 'florist')"
        );
        assert_eq!(
            parse(r#"[shop~"pizza.*"]"#).to_sql(d, "_", "9999"),
            "(_.tags?'shop' AND _.tags->>'shop' ~ 'pizza.*')"
        );
        assert_eq!(
            parse("[highway=footway][footway=traffic_island]").to_sql(d, "_", "9999"),
            "(_.tags?'highway' AND _.tags->>'highway' = 'footway') AND (_.tags?'footway' AND _.tags->>'footway' = 'traffic_island')"
        );
        assert_eq!(
            parse("[!amenity]").to_sql(d, "_", "9999"),
            "NOT _.tags?'amenity'"
        );
    }

    #[test]
    fn test_matches_to_sql_duckdb() {
        let d = &Postgres::default() as &(dyn SqlDialect + Send + Sync);

        assert_eq!(
            parse("[\"amenity\"]").to_sql(d, "_", "9999"),
            "_.tags?'amenity'"
        );
        assert_eq!(
            parse("['amenity']").to_sql(d, "_", "9999"),
            "_.tags?'amenity'"
        );
        assert_eq!(
            parse("[shop=florist]").to_sql(d, "_", "9999"),
            "(_.tags?'shop' AND _.tags->>'shop' = 'florist')"
        );
    }

    #[test]
    fn test_matches_to_sql_quote() {
        let d = &Postgres::default() as &(dyn SqlDialect + Send + Sync);
        assert_eq!(
            parse(r#"[name="l'l"]"#).to_sql(d, "_", "9999"),
            "(_.tags?'name' AND _.tags->>'name' = 'l''l')"
        );
        let d = &Postgres::default() as &(dyn SqlDialect + Send + Sync);
        assert_eq!(
            parse(r#"[name~"l'l"]"#).to_sql(d, "_", "9999"),
            "(_.tags?'name' AND _.tags->>'name' ~ 'l''l')"
        );

        let d = &Postgres {
            postgres_escape_literal: Some(Box::new(|s| format!("_{s}_"))),
            ..Default::default()
        } as &(dyn SqlDialect + Send + Sync);
        assert_eq!(
            parse(r#"[name="l'l"]"#).to_sql(d, "_", "9999"),
            "(_.tags?_name_ AND _.tags->>_name_ = _l'l_)"
        );
    }

    // #[test]
    // fn test_sort() {
    // let d = sql_dialect::postgres::postgres::Postgres::default();
    //     assert_eq!(
    //         parse(r#"[power!~"no|cable|line|minor_line$"][power]"#)
    //             .sort()
    //             .to_sql(&d, "_", 9999),
    //         "_.tags?'power' AND (NOT _.tags?'power' OR _.tags->>'power' !~ '(no|cable|line|minor_line$)')"
    //     );
    // }
}
