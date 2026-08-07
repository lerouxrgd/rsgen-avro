use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::prelude::*;

use apache_avro::schema::{ArraySchema, DecimalSchema, MapSchema, Name, RecordField, RecordSchema};

use crate::Schema;
use crate::error::{Error, Result};
use crate::templates::*;

/// An input source for generating Rust types.
pub enum Source<'a> {
    /// An Avro schema enum from the `apache-avro` crate.
    Schema(&'a Schema),
    /// A slice of Avro schema enums from the `apache-avro` crate.
    Schemas(&'a [Schema]),
    /// An Avro schema string in json format.
    SchemaStr(&'a str),
    /// Pattern for selecting files containing Avro schemas in json format.
    GlobPattern(&'a str),
}

/// The main component for generating Rust types from a [`Source`](Source).
///
/// It is stateless and can be reused many times.
#[derive(Debug)]
pub struct Generator {
    templater: Templater,
}

impl Generator {
    /// Creates a new [`Generator`](Generator) with default configuration.
    pub fn new() -> Result<Generator> {
        GeneratorBuilder::new().build()
    }

    /// Returns a fluid builder for custom [`Generator`](Generator) instantiation.
    pub fn builder() -> GeneratorBuilder {
        GeneratorBuilder::new()
    }

    /// Generates Rust code from an Avro schema [`Source`](Source).
    /// Writes all generated types to the output.
    pub fn generate(&self, source: &Source, output: &mut impl Write) -> Result<()> {
        match source {
            Source::Schema(schema) => {
                let mut deps = deps_stack(schema, vec![]);
                self.gen_in_order(&mut deps, output)?;
            }

            Source::Schemas(schemas) => {
                let mut deps = schemas
                    .iter()
                    .fold(vec![], |deps, schema| deps_stack(schema, deps));

                self.gen_in_order(&mut deps, output)?;
            }

            Source::SchemaStr(raw_schema) => {
                let schema = Schema::parse_str(raw_schema)?;
                let mut deps = deps_stack(&schema, vec![]);
                self.gen_in_order(&mut deps, output)?;
            }

            Source::GlobPattern(pattern) => {
                let mut raw_schemas = vec![];
                let mut paths = glob::glob(pattern)?.peekable();
                if paths.peek().is_none() {
                    return Err(Error::GlobPattern(glob::PatternError {
                        pos: 0,
                        msg: "No files with the given glob pattern were found",
                    }));
                }
                for path in paths {
                    let path = path.map_err(|e| e.into_error())?;
                    if !path.is_dir() {
                        raw_schemas.push(fs::read_to_string(path)?);
                    }
                }

                let schemas = &raw_schemas.iter().map(|s| s.as_str()).collect::<Vec<_>>();
                let schemas = Schema::parse_list(schemas)?;
                self.generate(&Source::Schemas(&schemas), output)?;
            }
        }

        Ok(())
    }

    /// Given an Avro `schema`:
    /// * Find its ordered, nested dependencies with `deps_stack(schema)`
    /// * Pops sub-schemas and generate appropriate Rust types
    /// * Keeps tracks of nested schema->name with `GenState` mapping
    /// * Appends generated Rust types to the output
    fn gen_in_order(
        &self,
        deps: &mut Vec<(Schema, Option<NamespacePath>)>,
        output: &mut impl Write,
    ) -> Result<()> {
        let mut gs = GenState::new(deps)?
            .with_chrono_dates(self.templater.use_chrono_dates)
            .with_namespace_modules(self.templater.use_namespace_modules);

        if !self.templater.field_overrides.is_empty() {
            // This rechecks no_eq for all schemas, so only do it if there are actually overrides.
            gs = gs.with_field_overrides(deps, &self.templater.field_overrides)?;
        }

        // When namespace modules are enabled, generated types are grouped by
        // their namespace and wrapped in `pub mod` blocks so that qualified
        // references resolve. Otherwise the output stays flat.
        let mut modules = ModuleTree::default();

        while let Some((s, scope)) = deps.pop() {
            gs.current_schema_ns = scope.clone();
            match s {
                // Simply generate code
                Schema::Fixed { .. } => {
                    let code = &self.templater.str_fixed(&s)?;
                    emit(
                        &mut modules,
                        output,
                        &scope,
                        code,
                        self.templater.use_namespace_modules,
                    )?;
                }
                Schema::Enum { .. } => {
                    let code = &self.templater.str_enum(&s)?;
                    emit(
                        &mut modules,
                        output,
                        &scope,
                        code,
                        self.templater.use_namespace_modules,
                    )?;
                }

                // Generate code with potentially nested types
                Schema::Record { .. } => {
                    let code = &self.templater.str_record(&s, &gs)?;
                    emit(
                        &mut modules,
                        output,
                        &scope,
                        code,
                        self.templater.use_namespace_modules,
                    )?;
                }

                // Register inner type for it to be used as a nested type later
                Schema::Array(ArraySchema {
                    items: ref inner, ..
                }) => {
                    let type_str = array_type(inner, &gs)?;
                    gs.put_type(&s, type_str)
                }
                Schema::Map(MapSchema {
                    types: ref inner, ..
                }) => {
                    let type_str = map_type(inner, &gs)?;
                    gs.put_type(&s, type_str)
                }

                Schema::Union(ref union) => {
                    // Generate custom enum with potentially nested types
                    if (union.is_nullable() && union.variants().len() > 2)
                        || (!union.is_nullable() && !union.variants().is_empty())
                    {
                        let code = &self.templater.str_union_enum(&s, &gs)?;
                        emit(
                            &mut modules,
                            output,
                            &scope,
                            code,
                            self.templater.use_namespace_modules,
                        )?;
                    }

                    // Register inner union for it to be used as a nested type later
                    let type_str = union_type(union, &gs, true)?;
                    gs.put_type(&s, type_str)
                }

                _ => return Err(Error::Schema(format!("Not a valid root schema: {s:?}"))),
            }
        }

        if self.templater.use_namespace_modules {
            modules.render(output)?;
        }
        Ok(())
    }
}

/// Emits a generated code chunk either into the namespace module tree or
/// directly to the output when namespace modules are disabled.
fn emit(
    modules: &mut ModuleTree,
    output: &mut impl Write,
    scope: &Option<NamespacePath>,
    code: &str,
    use_namespace_modules: bool,
) -> Result<()> {
    if use_namespace_modules {
        modules.insert(
            scope.as_ref().map(|p| p.segments.as_slice()).unwrap_or(&[]),
            code,
        );
        Ok(())
    } else {
        output.write_all(code.as_bytes())?;
        Ok(())
    }
}

/// A tree of generated code chunks grouped by namespace module path.
#[derive(Default)]
struct ModuleTree {
    children: std::collections::BTreeMap<String, ModuleTree>,
    chunks: Vec<String>,
}

impl ModuleTree {
    /// Inserts `code` into the module identified by `segments`.
    fn insert(&mut self, segments: &[String], code: &str) {
        if segments.is_empty() {
            self.chunks.push(code.to_string());
            return;
        }
        let node = self.children.entry(segments[0].clone()).or_default();
        node.insert(&segments[1..], code);
    }

    /// Renders the module tree as nested `pub mod` blocks with the code chunks
    /// at the leaves. Modules are emitted in sorted order; chunks at a given
    /// level are emitted before its submodules.
    fn render(&self, output: &mut impl Write) -> Result<()> {
        self.render_at(output, 0)
    }

    fn render_at(&self, output: &mut impl Write, indent: usize) -> Result<()> {
        let pad = "    ".repeat(indent);
        for chunk in &self.chunks {
            write!(output, "{chunk}")?;
        }
        for (name, child) in &self.children {
            writeln!(output, "{pad}pub mod {name} {{")?;
            child.render_at(output, indent + 1)?;
            writeln!(output, "{pad}}}")?;
        }
        Ok(())
    }
}

/// Utility function to find the ordered, nested dependencies of an Avro `schema`.
/// Explores nested `schema`s in a breadth-first fashion, pushing them on a stack at the
/// same time in order to have them ordered.  It is similar to traversing the `schema`
/// tree in a post-order fashion.
///
/// Each dependency is paired with the namespace scope in which it is generated:
/// named types (Record, Enum, Fixed) generate under their own namespace, while
/// anonymous containers (Union, Array, Map) generate under the namespace of the
/// enclosing named type.
fn deps_stack(
    schema: &Schema,
    mut deps: Vec<(Schema, Option<NamespacePath>)>,
) -> Vec<(Schema, Option<NamespacePath>)> {
    fn push_unique(
        deps: &mut Vec<(Schema, Option<NamespacePath>)>,
        s: Schema,
        scope: Option<NamespacePath>,
    ) {
        // Check if the schema is already in the stack.
        // For named types (Record, Enum, Fixed), we check if the name is the same.
        // This is important because sometimes `apache-avro` produces unequal schema objects
        // for the same named type (e.g. when resolving references or loading from different files),
        // which would result in duplicate code generation if we only checked for object equality.
        // For other types, we fallback to object equality.
        let existing = deps.iter().position(|(d, _)| match (d, &s) {
            (Schema::Record(r1), Schema::Record(r2)) => r1.name == r2.name,
            (Schema::Enum(e1), Schema::Enum(e2)) => e1.name == e2.name,
            (Schema::Fixed(f1), Schema::Fixed(f2)) => f1.name == f2.name,
            _ => d == &s,
        });

        if let Some(i) = existing {
            deps.remove(i);
        }
        deps.push((s, scope));
    }

    fn own_namespace(schema: &Schema) -> Option<NamespacePath> {
        match schema {
            Schema::Fixed(f) => {
                NamespacePath::from_namespace(f.name.namespace.as_deref().unwrap_or_default())
            }
            Schema::Enum(e) => {
                NamespacePath::from_namespace(e.name.namespace.as_deref().unwrap_or_default())
            }
            Schema::Record(r) => {
                NamespacePath::from_namespace(r.name.namespace.as_deref().unwrap_or_default())
            }
            _ => None,
        }
    }

    let mut q = VecDeque::new();

    q.push_back((schema.clone(), None));
    while let Some((s, scope)) = q.pop_front() {
        // The namespace scope in which schemas nested in `s` are declared. Named types
        // introduce their own scope; anonymous containers inherit the enclosing scope.
        let nested_scope = own_namespace(&s).or_else(|| scope.clone());

        match &s {
            // No nested schemas, add them to the result stack
            Schema::Enum { .. } => push_unique(&mut deps, s.clone(), nested_scope),
            Schema::Fixed { .. } => push_unique(&mut deps, s.clone(), nested_scope),
            Schema::Decimal(DecimalSchema { inner, .. })
                if matches!(inner.as_ref(), Schema::Fixed { .. }) =>
            {
                push_unique(&mut deps, s.clone(), scope)
            }

            // Explore the record fields for potentially nested schemas
            Schema::Record(RecordSchema { fields, .. }) => {
                push_unique(&mut deps, s.clone(), nested_scope.clone());

                let by_pos = fields
                    .iter()
                    .map(|f| (f.position, f))
                    .collect::<HashMap<_, _>>();
                let mut i = 0;
                while let Some(RecordField { schema: sr, .. }) = by_pos.get(&i) {
                    match sr {
                        // No nested schemas, add them to the result stack
                        Schema::Fixed { .. } => {
                            push_unique(&mut deps, sr.clone(), own_namespace(sr))
                        }
                        Schema::Enum { .. } => {
                            push_unique(&mut deps, sr.clone(), own_namespace(sr))
                        }

                        // Push to the exploration queue for further checks
                        Schema::Record { .. } => q.push_back((sr.clone(), nested_scope.clone())),

                        // Push to the exploration queue, depending on the inner schema format
                        Schema::Map(MapSchema { types: sc, .. })
                        | Schema::Array(ArraySchema { items: sc, .. }) => match sc.as_ref() {
                            Schema::Fixed { .. }
                            | Schema::Enum { .. }
                            | Schema::Record { .. }
                            | Schema::Map(..)
                            | Schema::Array(..)
                            | Schema::Union(..) => {
                                q.push_back(((**sc).clone(), nested_scope.clone()));
                                push_unique(&mut deps, s.clone(), nested_scope.clone());
                            }
                            _ => (),
                        },
                        Schema::Union(union) => {
                            if (union.is_nullable() && union.variants().len() > 2)
                                || (!union.is_nullable() && !union.variants().is_empty())
                            {
                                push_unique(&mut deps, sr.clone(), nested_scope.clone());
                            }

                            union.variants().iter().for_each(|sc| match sc {
                                Schema::Fixed { .. }
                                | Schema::Enum { .. }
                                | Schema::Record { .. }
                                | Schema::Map(..)
                                | Schema::Array(..)
                                | Schema::Union(..) => {
                                    q.push_back((sc.clone(), nested_scope.clone()));
                                    push_unique(&mut deps, sc.clone(), own_namespace(sc));
                                }

                                _ => (),
                            });
                        }
                        _ => (),
                    };
                    i += 1;
                }
            }

            // Depending on the inner schema type ...
            Schema::Map(MapSchema { types: sc, .. })
            | Schema::Array(ArraySchema { items: sc, .. }) => match sc.as_ref() {
                // ... Needs further checks, push to the exploration queue
                Schema::Fixed { .. }
                | Schema::Enum { .. }
                | Schema::Record { .. }
                | Schema::Map(..)
                | Schema::Array(..)
                | Schema::Union(..) => {
                    q.push_back(((**sc).clone(), nested_scope.clone()));
                    push_unique(&mut deps, s.clone(), scope);
                }
                // ... Not nested, can be pushed to the result stack
                _ => push_unique(&mut deps, s, scope),
            },

            Schema::Union(union) => {
                if (union.is_nullable() && union.variants().len() > 2)
                    || (!union.is_nullable() && union.variants().len() > 1)
                {
                    push_unique(&mut deps, s.clone(), scope.clone());
                }

                union.variants().iter().for_each(|sc| match sc {
                    // ... Needs further checks, push to the exploration queue
                    Schema::Fixed { .. }
                    | Schema::Enum { .. }
                    | Schema::Record { .. }
                    | Schema::Map(..)
                    | Schema::Array(..)
                    | Schema::Union(..) => {
                        q.push_back((sc.clone(), nested_scope.clone()));
                        push_unique(&mut deps, s.clone(), scope.clone());
                    }
                    // ... Not nested, can be pushed to the result stack
                    _ => push_unique(&mut deps, s.clone(), scope.clone()),
                });
            }

            // Ignore all other schema formats
            _ => (),
        }
    }

    deps
}

/// A builder class to customize `Generator`.
pub struct GeneratorBuilder {
    precision: usize,
    nullable: bool,
    use_avro_rs_unions: bool,
    use_chrono_dates: bool,
    use_namespace_modules: bool,
    derive_builders: bool,
    impl_schemas: ImplementAvroSchema,
    extra_derives: Vec<String>,
    field_overrides: HashMap<Name, Vec<FieldOverride>>,
}

impl Default for GeneratorBuilder {
    fn default() -> Self {
        Self {
            precision: 3,
            nullable: false,
            use_avro_rs_unions: false,
            use_chrono_dates: false,
            use_namespace_modules: false,
            derive_builders: false,
            impl_schemas: ImplementAvroSchema::None,
            extra_derives: vec![],
            field_overrides: HashMap::new(),
        }
    }
}

#[derive(PartialEq, Debug, Clone, Copy, Default)]
#[cfg_attr(feature = "build-cli", derive(clap::ValueEnum))]
/// How to implement [`AvroSchema`][avsc].
///
/// [avsc]: apache_avro::schema::AvroSchema
pub enum ImplementAvroSchema {
    /// Use the [`AvroSchema`][derive] derive.
    ///
    /// This might result in a slightly different schema, as names can have different
    /// capitalisation.
    ///
    /// [derive]: derive@apache_avro::AvroSchema
    Derive,

    /// Copy the schema used at build time.
    ///
    /// This will use the [canonical form](Schema::canonical_form) to create an exact
    /// (canonical) match. Implementations generated by this functionality won't use the
    /// [`AvroSchemaComponent`][avsc-compo] implementation of subtypes.
    ///
    /// [avsc-compo]: apache_avro::schema::derive::AvroSchemaComponent
    CopyBuildSchema,

    /// Do not implement or derive [`AvroSchema`][avsc].
    ///
    /// [avsc]: apache_avro::schema::AvroSchema
    #[default]
    None,
}

impl std::fmt::Display for ImplementAvroSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Override (part of) the generated code for a [`Schema`] field.
///
/// Currently only possible for Record schemas.
///
/// When changing the type of the field, `implements_eq` must also be changed.
/// `serde_with` and `default` might also need to be changed. If this is not done
/// it will result in a compiler error.
#[derive(Debug, Clone)]

pub struct FieldOverride {
    /// Name of the schema the field is in.
    pub schema: Name,
    /// Name of the field as in the schema.
    pub field: String,
    /// Change the documentation of the field.
    pub docstring: Option<String>,
    /// Change the type of the field.
    ///
    /// This type *must* implement [`Debug`], [`PartialEq`], and [`Clone`].
    /// If extra derives are configured (including `Builder` and [`AvroSchema`](apache_avro::AvroSchema))
    /// then the type *must* also implement these.
    pub type_name: Option<String>,
    /// Does the type implement [`Eq`].
    ///
    /// This *must* be set if the type is changed.
    pub implements_eq: Option<bool>,
    /// Module name to use for `#[serde(with = ...)]`.
    ///
    /// This *must* be set if the type was changed and the type does not implement `Serialize` or `Deserialize`.
    pub serde_with: Option<String>,
    /// Default value for this field, can be a function call that generates the default value.
    ///
    /// This *must* be set if the field is nullable and the type was changed and the outer type is not an [`Option`].
    pub default: Option<String>,
}

impl GeneratorBuilder {
    /// Creates a new [`GeneratorBuilder`](GeneratorBuilder).
    pub fn new() -> GeneratorBuilder {
        GeneratorBuilder::default()
    }

    /// Sets the precision for default values of f32/f64 fields.
    pub fn precision(mut self, precision: usize) -> GeneratorBuilder {
        self.precision = precision;
        self
    }

    /// Puts default value when deserializing `null` field.
    ///
    /// Doesn't apply to union fields ["null", "Foo"], which are `Option<Foo>`.
    pub fn nullable(mut self, nullable: bool) -> GeneratorBuilder {
        self.nullable = nullable;
        self
    }

    /// Adds support for deserializing union types from the `apache-avro` crate.
    ///
    /// Only necessary for unions of 3 or more types or 2-type unions without "null".
    /// Note that only int, long, float, double, boolean and bytes values are currently supported.
    pub fn use_avro_rs_unions(mut self, use_avro_rs_unions: bool) -> GeneratorBuilder {
        self.use_avro_rs_unions = use_avro_rs_unions;
        self
    }

    /// Use chrono::NaiveDateTime for date/timestamps logical types
    pub fn use_chrono_dates(mut self, use_chrono_dates: bool) -> GeneratorBuilder {
        self.use_chrono_dates = use_chrono_dates;
        self
    }

    /// Adds support to derive builders using the `rust-derive-builder` crate.
    ///
    /// Applies to record structs.
    pub fn derive_builders(mut self, derive_builders: bool) -> GeneratorBuilder {
        self.derive_builders = derive_builders;
        self
    }

    /// Add an implementation of [`AvroSchema`][avsc].
    ///
    /// This implementation can either use a derive or copy the schema used to generate the type.
    /// See [`ImplementAvroSchema`] for more information.
    ///
    /// Applies to record structs.
    ///
    /// [avsc]: apache_avro::schema::AvroSchema
    pub fn implement_avro_schema(mut self, impl_schemas: ImplementAvroSchema) -> GeneratorBuilder {
        self.impl_schemas = impl_schemas;
        self
    }

    /// Adds support to derive custom macros.
    ///
    /// Applies to record structs.
    pub fn extra_derives(mut self, extra_derives: Vec<String>) -> GeneratorBuilder {
        self.extra_derives = extra_derives;
        self
    }

    /// Override (part of) the code generated for a field.
    ///
    /// Applies to record structs.
    pub fn override_fields(mut self, overrides: Vec<FieldOverride>) -> GeneratorBuilder {
        for over in overrides {
            self.field_overrides
                .entry(over.schema.clone())
                .or_default()
                .push(over);
        }
        self
    }

    /// Override (part of) the code generated for a field.
    ///
    /// Applies to record structs.
    pub fn override_field(mut self, over: FieldOverride) -> GeneratorBuilder {
        self.field_overrides
            .entry(over.schema.clone())
            .or_default()
            .push(over);
        self
    }

    /// Qualify cross-namespace type references with their Avro namespace, e.g. a record
    /// `Event` in namespace `com.example` is referenced as `com::example::Event` from types
    /// defined in other namespaces. Disabled by default, in which case namespaces are ignored.
    pub fn use_namespace_modules(mut self, use_namespace_modules: bool) -> GeneratorBuilder {
        self.use_namespace_modules = use_namespace_modules;
        self
    }

    /// Create a [`Generator`](Generator) with the builder parameters.
    pub fn build(self) -> Result<Generator> {
        let mut templater = Templater::new()?;
        templater.precision = self.precision;
        templater.nullable = self.nullable;
        templater.use_avro_rs_unions = self.use_avro_rs_unions;
        templater.use_chrono_dates = self.use_chrono_dates;
        templater.use_namespace_modules = self.use_namespace_modules;
        templater.derive_builders = self.derive_builders;
        templater.derive_schemas = self.impl_schemas == ImplementAvroSchema::Derive;
        templater.impl_schemas = self.impl_schemas == ImplementAvroSchema::CopyBuildSchema;
        templater.extra_derives = self.extra_derives;
        templater.field_overrides = self.field_overrides;
        Ok(Generator { templater })
    }
}

#[cfg(test)]
mod tests {
    use apache_avro::schema::{EnumSchema, Name};
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn deps() {
        let raw_schema = r#"
{
  "type": "record",
  "name": "User",
  "fields": [
    {"name": "name", "type": "string", "default": "unknown"},
    {"name": "address",
     "type": {
       "type": "record",
       "name": "Address",
       "fields": [
         {"name": "city", "type": "string", "default": "unknown"},
         {"name": "country",
          "type": {"type": "enum", "name": "Country", "symbols": ["FR", "JP"]}
         }
       ]
     }
    }
  ]
}
"#;

        let schema = Schema::parse_str(raw_schema).unwrap();
        let mut deps = deps_stack(&schema, vec![]);

        let (s, _) = deps.pop().unwrap();
        assert!(
            matches!(s, Schema::Enum(EnumSchema{ name: Name { ref name, ..}, ..}) if name == "Country")
        );

        let (s, _) = deps.pop().unwrap();
        assert!(
            matches!(s, Schema::Record(RecordSchema{ name: Name { ref name, ..}, ..}) if name == "Address")
        );

        let (s, _) = deps.pop().unwrap();
        assert!(
            matches!(s, Schema::Record(RecordSchema{ name: Name { ref name, ..}, ..}) if name == "User")
        );

        let s = deps.pop();
        assert!(s.is_none());
    }

    #[test]
    fn cross_deps() -> std::result::Result<(), Box<dyn std::error::Error>> {
        use std::fs::File;
        use std::io::Write;
        use tempfile::tempdir;

        let dir = tempdir()?;

        let mut schema_a_file = File::create(dir.path().join("schema_a.avsc"))?;
        let schema_a_str = r#"
{
  "name": "A",
  "type": "record",
  "fields": [ {"name": "field_one", "type": "float"} ]
}
"#;
        schema_a_file.write_all(schema_a_str.as_bytes())?;

        let mut schema_b_file = File::create(dir.path().join("schema_b.avsc"))?;
        let schema_b_str = r#"
{
  "name": "B",
  "type": "record",
  "fields": [ {"name": "field_one", "type": "A"} ]
}
"#;
        schema_b_file.write_all(schema_b_str.as_bytes())?;

        let expected = r#"
#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct B {
    pub field_one: A,
}

#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct A {
    pub field_one: f32,
}
"#;

        let pattern = format!("{}/*.avsc", dir.path().display());
        let source = Source::GlobPattern(pattern.as_str());
        let g = Generator::new()?;
        let mut buf = vec![];
        g.generate(&source, &mut buf)?;
        let res = String::from_utf8(buf)?;

        assert_eq!(expected, res);

        drop(schema_a_file);
        drop(schema_b_file);
        dir.close()?;
        Ok(())
    }
}
