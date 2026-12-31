use std::sync::{Arc, LazyLock};

use super::attribute::{Attribute, write_attributes_json_into};

/// Instrumentation scope dimensions, shared by every record of one OTLP
/// scope group (`ScopeLogs` or `ScopeSpans`).
///
/// The canonical flat JSON rendering of the scope attributes is computed
/// exactly once in [`InstrumentationScope::new`] and cached; the raw attribute
/// vector is not retained because persistence reads only the rendered JSON, so
/// the mapping layer can precompute it on the parallel ingest path and the
/// writer binds the bytes without per-record sorting or serialization.
#[derive(Debug, Clone, PartialEq)]
pub struct InstrumentationScope {
    name: String,
    version: String,
    schema_url: String,
    attributes_json: String,
}

impl InstrumentationScope {
    pub fn new(
        name: String,
        version: String,
        attributes: Vec<Attribute>,
        schema_url: String,
    ) -> Self {
        let mut attributes_json = String::new();
        let mut order = Vec::new();
        write_attributes_json_into(&attributes, &mut order, &mut attributes_json);
        Self {
            name,
            version,
            schema_url,
            attributes_json,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn schema_url(&self) -> &str {
        &self.schema_url
    }

    /// Canonical JSON object of the scope attributes, rendered once at
    /// construction.
    pub fn attributes_json(&self) -> &str {
        &self.attributes_json
    }
}

impl Default for InstrumentationScope {
    fn default() -> Self {
        Self::new(String::new(), String::new(), Vec::new(), String::new())
    }
}

/// Shared empty scope for defaulted records, so defaulted records (tests,
/// benches, fuzz harnesses) neither allocate a scope nor render `{}` per call.
static EMPTY_SCOPE: LazyLock<Arc<InstrumentationScope>> =
    LazyLock::new(|| Arc::new(InstrumentationScope::default()));

pub(crate) fn empty_scope() -> Arc<InstrumentationScope> {
    Arc::clone(&EMPTY_SCOPE)
}
