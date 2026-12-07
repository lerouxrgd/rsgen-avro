
/// "#important"
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct Test {
    #[serde(default = "default_test_a")]
    pub a: i64,
    /// Kept in the embedded schema
    pub b: String,
    pub c: i64,
}

#[inline(always)]
fn default_test_a() -> i64 { 42 }
impl ::apache_avro::AvroSchema for Test {
    fn get_schema() -> ::apache_avro::schema::Schema {
        static SCHEMA: ::std::sync::LazyLock::<apache_avro::Schema> = ::std::sync::LazyLock::new(|| {
            ::apache_avro::schema::Schema::parse_str(r##"{"type":"record","name":"test","doc":"\"#important\"","fields":[{"name":"a","type":"long","default":42},{"name":"b","type":"string","doc":"Kept in the embedded schema"},{"name":"c","type":{"type":"long","logicalType":"timestamp-millis"}}]}"##).expect("parsing of the build schema cannot fail")
        });
        SCHEMA.clone()
    }
}
#[cfg(test)]
#[test]
fn test_test_avro_schema_impl() {
    <Test as ::apache_avro::AvroSchema>::get_schema();
}
