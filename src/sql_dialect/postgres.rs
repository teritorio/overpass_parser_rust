pub mod postgres {
    use crate::sql_dialect::sql_dialect::SqlDialect;

    use derivative::Derivative;

    #[derive(Derivative)]
    #[derivative(Default)]
    // #[derive(Debug)]
    pub struct Postgres {
        pub empty_tags_as_null: bool,

        pub postgres_escape_literal: Option<Box<dyn Fn(&str) -> String + Send + Sync>>,
    }

    impl SqlDialect for Postgres {
        fn escape_literal(&self, string: &str) -> String {
            if let Some(postgres_escape_literal) = self.postgres_escape_literal.as_ref() {
                postgres_escape_literal(string)
            } else {
                format!("'{}'", string.replace('\'', "''"))
            }
        }

        fn statement_timeout(&self, timeout: u32) -> Option<String> {
            Some(format!("SET statement_timeout = {timeout};"))
        }

        fn make_geom_fields(&self) -> String {
            "geom".to_string()
        }

        fn is_precompute(&self) -> bool {
            false
        }

        fn precompute(&self, _set: &str, _sql: &str) -> Option<Vec<String>> {
            None
        }

        fn id_in_list(&self, table: &str, field: &str, values: &Vec<i64>) -> String {
            format!(
                "{table}.{field} = ANY (ARRAY[{}])",
                values
                    .iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<String>>()
                    .join(", ")
            )
        }

        fn tags_index_filter(&self, table: &str) -> String {
            if self.empty_tags_as_null {
                format!("{table}.tags IS NOT NULL")
            } else {
                format!("{table}.tags != '{{}}'::jsonb")
            }
        }

        fn hash_exists(&self, table: &str, key: &str) -> String {
            format!("{table}.tags?{}", self.escape_literal(key))
        }

        fn hash_get(&self, table: &str, key: &str) -> String {
            format!("{table}.tags->>{}", self.escape_literal(key))
        }

        fn json_strip_nulls(&self) -> String {
            "jsonb_strip_nulls".to_string()
        }

        fn json_build_object(&self) -> String {
            "jsonb_build_object".to_string()
        }

        fn json_build_bbox(&self, geom: &str, srid: &str) -> String {
            let g = self.st_transform_reverse(geom, srid);
            format!(
                "{}(
    'minlon', ST_XMin({g})::numeric,
    'minlat', ST_YMin({g})::numeric,
    'maxlon', ST_XMax({g})::numeric,
    'maxlat', ST_YMax({g})::numeric
)",
                self.json_build_object()
            )
        }

        fn jsonb_agg(&self) -> String {
            "jsonb_agg".to_string()
        }

        fn st_union(&self) -> String {
            "ST_Union".to_string()
        }

        fn st_dump_points(&self) -> Option<String> {
            Some("ST_DumpPoints".to_string())
        }

        fn table_precompute_geom(&self, other: &str) -> String {
            format!("_{other}.geom")
        }

        fn st_intersects_with_geom(&self, table: &str, other: &str) -> String {
            format!(
                "ST_Intersects(
    {other},
    {table}.geom
)"
            )
        }

        fn st_intersects_extent_with_geom(&self, table: &str, other: &str) -> String {
            format!(
                "ST_Intersects(
    {other},
    {table}.geom
)"
            )
        }

        fn st_transform(&self, geom: &str, srid: &str) -> String {
            format!("ST_Transform({geom}, {srid})")
        }

        fn st_transform_reverse(&self, geom: &str, _srid: &str) -> String {
            format!("ST_Transform({geom}, 4326)")
        }

        fn st_asgeojson(&self, geom: &str, max_decimal_digits: usize) -> String {
            format!("ST_AsGeoJSON({geom}, {max_decimal_digits})")
        }
    }
}
