# Implementing New Aggregation Pipeline Stages

This guide explains how to implement a new aggregation pipeline stage in the MongoDB
server. It covers the full architecture—from BSON parsing and lite parsing through the
`DocumentSource` planning layer and down to the `exec::agg::Stage` execution layer—and
walks through three representative implementation patterns found in the codebase.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Key Concepts](#key-concepts)
3. [The Document/Value System](#the-documentvalue-system)
4. [Variables and ExpressionContext](#variables-and-expressioncontext)
5. [BinData and Binary Vectors](#bindata-and-binary-vectors)
6. [The Three Implementation Patterns](#the-three-implementation-patterns)
7. [Pattern A: Streaming / Single-Document Transformation Stage](#pattern-a-streaming--single-document-transformation-stage)
8. [Pattern B: Multi-Stage Alias (Desugaring)](#pattern-b-multi-stage-alias-desugaring)
9. [Pattern C: Blocking Stage (Direct DocumentSource Subclass)](#pattern-c-blocking-stage-direct-documentsource-subclass)
10. [Stage Constraints](#stage-constraints)
11. [Registration Mechanics](#registration-mechanics)
12. [The Execution Layer: exec::agg::Stage](#the-execution-layer-execaggstage)
13. [Pipeline Optimization In Depth](#pipeline-optimization-in-depth)
14. [Buffering, Memory Management, and Spilling](#buffering-memory-management-and-spilling)
15. [Additional Stage Categories](#additional-stage-categories)
    - Sub-Pipeline Stages, Write Stages, Initial Source Stages
    - Cardinality-Changing Stages, Streaming Group, Internal Stages
    - LiteParsed Traits, Recursive Lookup, Redact, Densify
    - Hybrid Search/Scoring, Time-Series, Cursor, Variable Binding
    - Desugaring Examples, Test Stages, Registration Macro Variants
16. [Distributed (Sharded) Execution](#distributed-sharded-execution)
17. [SBE Compatibility](#sbe-compatibility)
18. [Build System Integration](#build-system-integration)
19. [Testing](#testing)
20. [End-to-End Checklist](#end-to-end-checklist)

---

## Architecture Overview

An aggregation pipeline stage exists at three levels of the stack:

```
User BSON ──► LiteParsedDocumentSource  (lightweight validation, privilege checks)
                     │
                     ▼
              DocumentSource            (planning: constraints, optimization, serialization)
                     │
                     ▼
              exec::agg::Stage          (execution: doGetNext(), document processing)
```

**LiteParsedDocumentSource** performs fast, early validation without fully parsing
expressions. It is used for privilege checks, namespace introspection, and API version
gating. Each stage registers a lite parser via the `REGISTER_LITE_PARSED_DOCUMENT_SOURCE`
family of macros.

**DocumentSource** is the planning-layer representation. It holds parsed expressions,
declares stage constraints (streaming vs. blocking, position requirements, etc.), and
participates in pipeline optimization. It does *not* execute queries. Each subclass
registers a mapping from `StageParams` to `DocumentSource` using the
`REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT` or
`REGISTER_DOCUMENT_SOURCE_CONTAINER_WITH_STAGE_PARAMS_DEFAULT` macros.

**exec::agg::Stage** is the execution-layer representation. Each concrete stage implements
`doGetNext()` to produce documents. The `DocumentSource` → `exec::agg::Stage` conversion
is registered via `REGISTER_AGG_STAGE_MAPPING`.

---

## Key Concepts

### Streaming vs. Blocking (StreamType)

A **streaming** stage (`StreamType::kStreaming`) can produce an output document based solely
on the current input document, without examining subsequent documents. Examples: `$addFields`,
`$project`, `$limit`, `$match`.

A **blocking** stage (`StreamType::kBlocking`) must consume some or all upstream documents
before producing any output. Examples: `$group`, `$sort`, `$_internalSetWindowFields`.

This distinction affects optimizer behavior (e.g., blocking stages cannot be in change
stream pipelines), memory management (blocking stages may need to spill to disk), and
sharded execution planning.

### DocumentSource::Id

Every concrete `DocumentSource` subclass is assigned a unique integer `Id` at process
startup via the `ALLOCATE_DOCUMENT_SOURCE_ID` macro. This enables O(1) type identification
without RTTI:

```cpp
// In document_source_foo.h:
static const Id& id;

Id getId() const override {
    return id;
}

// In document_source_foo.cpp:
ALLOCATE_DOCUMENT_SOURCE_ID(foo, DocumentSourceFoo::id)
```

The base class provides `isInstanceOf<T>()` which compares IDs, used throughout the
optimizer and execution layer.

### StageParams

`StageParams` is a lightweight parameter object produced during lite parsing. It carries
enough information (typically just the original `BSONElement`) to later construct the full
`DocumentSource`. Stages define their own params class using
`DECLARE_STAGE_PARAMS_DERIVED_DEFAULT(StageName)`, which generates a class
`StageNameStageParams` with its own unique `StageParams::Id`.

### Parser Types

There are two parser signatures:

- `SimpleParser`: Returns a single `boost::intrusive_ptr<DocumentSource>`. Used for stages
  that are a 1:1 mapping from BSON spec to `DocumentSource`.
- `Parser`: Returns a `std::list<boost::intrusive_ptr<DocumentSource>>`. Used for
  "multi-stage aliases" that desugar into multiple internal stages.

---

## The Document/Value System

Understanding the `Document` and `Value` types is essential for implementing stages that
are both correct and performant. These types are the universal currency of the aggregation
pipeline.

**Key files:**
- `src/mongo/db/exec/document_value/document.h`
- `src/mongo/db/exec/document_value/document_internal.h`
- `src/mongo/db/exec/document_value/value.h`
- `src/mongo/db/exec/document_value/value_internal.h`

### Document: Immutable Handle with Copy-on-Write

`Document` is a thin handle: a `boost::intrusive_ptr<const DocumentStorage>`. It behaves
like an immutable map from field names to `Value`s. You cannot mutate fields through a
`Document`; mutations go through `MutableDocument`.

**Copying a `Document`** only copies the intrusive pointer (a refcount bump). All data
lives in `DocumentStorage`, which inherits `RefCountable`. Multiple `Document` handles can
share the same `DocumentStorage` cheaply.

**`DocumentStorage` layout:** A single growable buffer contains:
1. A packed array of `ValueElement` records (each holds a `Value`, the field name inline,
   and a collision-chain pointer for hash lookups).
2. A trailing hash table (array of `Position` slots, keyed by field name hash) that is
   activated when the field count exceeds 4.
3. An optional backing `BSONObj` for lazy field materialization.

**Lazy BSON conversion:** When a `Document` is constructed from a `BSONObj`, fields are
*not* eagerly converted to `Value`s. Instead, on first access (`getField`), the
`BSONElement` is materialized into the cache via `constructInCache`. This means merely
reading a field has a one-time cost, and unread fields never pay conversion overhead.

### MutableDocument: The COW Write Path

`MutableDocument` is the mutation interface. On every write (`setField`, `addField`,
`operator[]`), it checks `DocumentStorage::isShared()` (refcount > 1). If shared, it
clones the entire `DocumentStorage` before writing—this is the **copy-on-write** trigger.

Stages should produce output documents by:

1. **Starting from the input:** `MutableDocument md(input.releaseDocument())` — if
   `releaseDocument()` was used, the refcount is 1, so no clone is needed.
2. **Mutating:** `md["newField"] = computedValue;`
3. **Freezing:** `return md.freeze();` — transfers ownership to the returned `Document`
   without an extra refcount bump.

For building documents from scratch, `MutableDocument md(expectedFieldCount)` preallocates
the cache and hash table to avoid repeated reallocations.

### Value: 16-Byte Tagged Union

`Value` is exactly 16 bytes (`sizeof(Value) == 16`, enforced by `static_assert`). The
internal `ValueStorage` union packs:

- **Byte 0:** BSON type tag.
- **Byte 1 flags:** `refCounter` (heap-backed), `shortStr` (small-string optimization).
- **Payload:** scalars inline (`int`, `long long`, `double`, `bool`, `Date_t`,
  `Timestamp`, `OID`), or a refcounted pointer to heap storage (`RCString` for
  strings/BinData, `RCVector<Value>` for arrays, `DocumentStorage` for nested objects,
  `RCDecimal`, `RCCodeWScope`, `RCDBRef`).

**Small-string optimization:** Strings shorter than ~14 bytes are stored directly in the
`ValueStorage` union without a heap allocation.

**Copy semantics:** Copying a `Value` memcpys the 16 bytes, then bumps the refcount on
the heap pointer if `refCounter` is set. This makes passing `Value` by value cheap for
scalars and amortized-cheap for large values.

### Document Metadata

Metadata (text score, sort key, search scores, etc.) is stored separately from regular
fields in `DocumentStorage::_metadataFields` (a `DocumentMetadataFields` struct), not as
ordinary document fields.

Available metadata types include:

| MetaType | Source |
|----------|--------|
| `kTextScore` | `$text` queries |
| `kSortKey` | Sort key for merge-sort in sharded execution |
| `kRandVal` | `$sample` random value |
| `kGeoNearDist` / `kGeoNearPoint` | `$geoNear` |
| `kSearchScore` / `kSearchHighlights` / `kSearchScoreDetails` | Atlas Search |
| `kVectorSearchScore` | Vector search |
| `kIndexKey` | Covered index key |
| `kScore` / `kScoreDetails` | Generic scoring |
| `kRecordId` | Internal record identifier |

**Lazy metadata loading:** When a `Document` is constructed from BSON that contains `$`-prefixed
metadata fields, they are not parsed until first access via `loadLazyMetadata()`.

**Metadata transfer:** `releaseMetadata()` moves the metadata struct out; `setMetadata()`
installs it. `copyMetaDataFrom()` merges metadata from another document. Stages that produce
new metadata (e.g., setting sort keys) should use these methods.

**Serialization:** `toBson()` strips metadata fields. `toBsonWithMetaData()` preserves them
as `$`-prefixed top-level fields. `$meta` expressions in the aggregation language map to
these metadata types.

### Performance Rules of Thumb

| Operation | Cost |
|-----------|------|
| Pass `Document` / `Value` by value | Cheap (pointer + refcount) |
| Multiple readers of same `Document` | Cheap (shared storage) |
| `MutableDocument` write when `isShared()` | Expensive (full storage clone) |
| First field access on BSON-backed `Document` | Moderate (materialization) |
| `toBson()` on modified document | Moderate (full BSON rebuild) |

**Critical pattern: `releaseDocument()`** — When a stage receives a `GetNextResult`, calling
`releaseDocument()` instead of `getDocument()` transfers the `Document` out of the result
via move, leaving the result slot empty. This ensures the downstream stage holds the sole
reference, avoiding a copy-on-write clone when mutations are needed.

**Do not hold documents across `getNext()` calls** in streaming stages. The Stage base class
documentation warns that holding references forces extra copies due to the COW mechanism
when the same data has multiple consumers.

---

## Variables and ExpressionContext

### ExpressionContext

`ExpressionContext` (or `expCtx`) is the per-pipeline (and often per-subpipeline)
context object. It holds:

- **`OperationContext*`** — the current operation, used for interrupt checking and
  resource management.
- **`Variables variables`** and **`VariablesParseState variablesParseState`** — the
  runtime variable bindings and parse-time name → ID mapping.
- **Namespace and collation** — the collection being aggregated, its collation.
- **Feature flags and knobs** — SBE compatibility tracking, query framework settings.
- **Explain mode** — verbosity level for explain output.
- **`MongoProcessInterface`** — access to storage and catalog operations.
- **`allowDiskUse`** — whether stages may spill to disk.
- **`subPipelineDepth`** — nesting depth for `$lookup` / `$facet` subpipelines.
- **`inRouter`** — whether running on a router (mongoS).

Stages access the context via `getExpCtx()` (inherited from `DocumentSource`). Expressions
receive it as `ExpressionContext*` during parsing and hold a reference for evaluation.

### The Variables System

Variables are identified by `Variables::Id` (an `int64_t`). Negative IDs are reserved for
system builtins; non-negative IDs are user-defined.

**System variables:**

| Variable | ID | Notes |
|----------|-----|-------|
| `$$ROOT` | `kRootId` (-1) | Current input document; not stored, resolved to the `root` parameter of `evaluate()` |
| `$$CURRENT` | Aliases to `kRootId` | Equivalent to `$$ROOT` unless explicitly redefined in scope |
| `$$REMOVE` | `kRemoveId` (-2) | The missing value; assigning to this effectively removes a field |
| `$$NOW` | `kNowId` | Query-wide constant: current timestamp |
| `$$CLUSTER_TIME` | `kClusterTimeId` | Query-wide constant: current cluster time |
| `$$SEARCH_META` | `kSearchMetaId` | Search metadata from mongot |
| `$$USER_ROLES` | `kUserRolesId` | Current user's roles |

**User-defined variables** come from `let` parameters on commands or stages like `$lookup`.
They get IDs from `Variables::IdGenerator` (monotonically increasing from 0).

**Storage:** Runtime values live in two maps inside `Variables`:
1. `_definitions` — user variables and `$$SEARCH_META`.
2. `_queryConstantDefinitions` (shared pointer) — query-wide constants like `$$NOW` and
   `$$CLUSTER_TIME`. This map is shared across subpipeline copies so constants stay
   identical throughout the query.

**Lazy initialization:** System variables like `$$NOW`, `$$CLUSTER_TIME`, and `$$USER_ROLES`
are only initialized (via `initializeReferencedSystemVariables()`) if they were actually
referenced during parsing. The parser records references via
`expCtx->setSystemVarReferencedInQuery(varId)`.

### VariablesParseState and Scoping

During parsing, `VariablesParseState` maps variable names to IDs. `getVariable(name)`:
1. Checks user-defined names in the current scope.
2. Falls back to builtin names (`kBuiltinVarNameToId`).
3. Maps `"CURRENT"` to `kRootId` (the implicit `$$CURRENT` → `$$ROOT` equivalence).
4. Otherwise throws `uassert 17276`.

Stages that introduce inner scopes (e.g., `$filter`, `$map`, `$let`) call
`defineVariable(name)` to shadow outer names with a new ID. The scoped
`VariablesParseState` is passed to child expression parsers.

### Expressions

All aggregation expressions inherit from `Expression` and implement:
- **`evaluate(const Document& root, Variables* variables)`** — produces a `Value`.
- **`optimize()`** — folds constants, simplifies trees.
- **`serialize(SerializationOptions)`** — produces BSON for round-trip or explain.
- **`addDependencies(DepsTracker*)`** — declares field requirements.
- **`addVariableRefs(std::set<Variables::Id>*)`** — declares variable references.

Key subclasses:
- **`ExpressionFieldPath`** — resolves `"$field"` (via `$$CURRENT.field`) or `"$$VAR.path"`.
- **`ExpressionConstant`** — wraps a literal `Value`.
- **`ExpressionObject` / `ExpressionArray`** — compound expressions.

When implementing a new stage, you will typically parse user-provided expressions using
`Expression::parseOperand(expCtx, bsonElement, vps)` and evaluate them per-document in
your `doGetNext()`.

---

## BinData and Binary Vectors

### BinData in BSON

BinData is BSON type 5. On the wire, it is: `<int32 length> <uint8 subtype> <bytes>`.

The `BinDataType` enum defines subtypes:

| Subtype | Value | Purpose |
|---------|-------|---------|
| `BinDataGeneral` | 0 | Generic binary data |
| `Function` | 1 | Function scope |
| `ByteArrayDeprecated` | 2 | Legacy (extra int32 size prefix) |
| `bdtUUID` | 3 | Deprecated UUID |
| `newUUID` | 4 | Language-independent UUID |
| `MD5Type` | 5 | MD5 hash |
| `Encrypt` | 6 | Encrypted data (FLE) |
| `Column` | 7 | Compressed column data |
| `Sensitive` | 8 | Data requiring redaction |
| **`Vector`** | **9** | **Dense numeric vector encoding** |
| `bdtCustom` | 128 | User-defined |

### BinData in the Document/Value Layer

`Value` stores BinData payloads using the same `RCString` refcounted storage as strings.
The subtype is stored in a separate `binSubType` field of `ValueStorage`. Construction:

```cpp
Value myBinData(BSONBinData(data, length, BinDataType::Vector));
```

Retrieval rebuilds a `BSONBinData` view:

```cpp
BSONBinData bd = myValue.getBinData();
// bd.data, bd.length, bd.type
```

BinData does *not* use the small-string optimization—it is always heap-allocated.

**Comparison:** BinData values compare by length first, then subtype (as unsigned byte),
then `memcmp` of the payload.

### Binary Vectors (Subtype 9)

The `Vector` subtype (9) follows the BSON Binary Vector specification. The payload layout
after the BSON-level length and subtype byte is:

| Byte | Content |
|------|---------|
| 0 | `dtype` — `0x10` (PACKED_BIT), `0x03` (INT8), `0x27` (FLOAT32) |
| 1 | Padding (bit count for PACKED_BIT; 0 for others) |
| 2.. | Packed element data |

**Conversion utilities** in `src/mongo/db/exec/convert_utils.h`:
- `convertBinDataVectorToArray(value)` — decodes Vector BinData into `std::vector<Value>`
  (booleans for PACKED_BIT, ints for INT8, doubles for FLOAT32).
- `$convert` can transform between arrays and Vector BinData (behind `gFeatureFlagConvertBinDataVectors`).

### Expressions That Operate on Binary Vectors

The vector similarity expressions accept both arrays and BinData vectors transparently:
- `$similarityDotProduct`
- `$similarityCosine`
- `$similarityEuclidean`

These expressions check if the input `Value` is an array or a `BinData` with
`type == Vector`. For BinData vectors, they decode via `convertBinDataVectorToArray` into a
temporary `std::vector<Value>` and then run the same numeric logic as for arrays.

`$vectorSearch` is a separate stage that communicates with mongot for index-based vector
search—it does not decode BinData vectors in-process for similarity math.

---

## The Three Implementation Patterns

| Pattern | StreamType | DocumentSource inheritance | Example stages |
|---------|-----------|---------------------------|----------------|
| **A. Single-doc transformation** | Streaming | Factory class → `DocumentSourceSingleDocumentTransformation` | `$addFields`/`$set`, `$project`, `$replaceRoot` |
| **B. Multi-stage alias** | N/A (desugars) | Factory class only (no runtime instance) | `$sortByCount`, `$bucket`, `$setWindowFields` |
| **C. Direct subclass** | Either | Extends `DocumentSource` directly | `$group`, `$limit`, `$sort`, `$_internalSetWindowFields` |

---

## Pattern A: Streaming / Single-Document Transformation Stage

This is the simplest pattern for stages that transform each document independently (1:1
mapping). The stage does not subclass `DocumentSource` directly—instead, it constructs a
`DocumentSourceSingleDocumentTransformation` wrapping a `TransformerInterface`
implementation.

### Reference: `$addFields` / `$set`

**Files:**
- `src/mongo/db/pipeline/document_source_add_fields.h`
- `src/mongo/db/pipeline/document_source_add_fields.cpp`

#### Step 1: Define the header

The class is a factory—it is never instantiated at runtime. All public methods are static:

```cpp
// document_source_add_fields.h
DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(AddFields);

class DocumentSourceAddFields final {
public:
    static constexpr StringData kStageName = "$addFields"_sd;
    static constexpr StringData kAliasNameSet = "$set"_sd;

    static boost::intrusive_ptr<DocumentSource> create(
        BSONObj addFieldsSpec,
        const boost::intrusive_ptr<ExpressionContext>& expCtx,
        StringData stageName = kStageName);

    static boost::intrusive_ptr<DocumentSource> createFromBson(
        BSONElement elem,
        const boost::intrusive_ptr<ExpressionContext>& expCtx);

private:
    DocumentSourceAddFields() = default;  // Never instantiated
};
```

The `DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(AddFields)` macro generates both
`AddFieldsStageParams` and `AddFieldsLiteParsed` classes with default implementations (no
special privileges, no foreign namespaces).

#### Step 2: Implement the .cpp with registration

```cpp
// document_source_add_fields.cpp

// Register the lite parser for "$addFields" and "$set"
REGISTER_LITE_PARSED_DOCUMENT_SOURCE(addFields,
                                     AddFieldsLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);
REGISTER_LITE_PARSED_DOCUMENT_SOURCE(set,
                                     AddFieldsLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);

// Register the StageParams → DocumentSource mapping
REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(addFields,
                                                   DocumentSourceAddFields,
                                                   AddFieldsStageParams);

intrusive_ptr<DocumentSource> DocumentSourceAddFields::createFromBson(
    BSONElement elem, const intrusive_ptr<ExpressionContext>& expCtx) {
    uassert(40272, "... must be an object ...", elem.type() == BSONType::object);
    return DocumentSourceAddFields::create(elem.Obj(), expCtx, elem.fieldNameStringData());
}

intrusive_ptr<DocumentSource> DocumentSourceAddFields::create(
    BSONObj addFieldsSpec,
    const intrusive_ptr<ExpressionContext>& expCtx,
    StringData userSpecifiedName) {

    return make_intrusive<DocumentSourceSingleDocumentTransformation>(
        expCtx,
        projection_executor::AddFieldsProjectionExecutor::create(expCtx, addFieldsSpec),
        userSpecifiedName,
        /*isIndependentOfAnyCollection=*/false);
}
```

The actual execution happens through `DocumentSourceSingleDocumentTransformation`, which
delegates to `AddFieldsProjectionExecutor` (a `TransformerInterface` implementation).

At the execution layer, `SingleDocumentTransformationStage::doGetNext()` simply pulls one
document from upstream, applies the transform, and returns it:

```cpp
GetNextResult SingleDocumentTransformationStage::doGetNext() {
    auto input = pSource->getNext();
    if (!input.isAdvanced()) return input;
    return _transformationProcessor->process(input.releaseDocument());
}
```

#### Step 3: The exec::agg::Stage mapping

Because `DocumentSourceSingleDocumentTransformation` is a shared implementation used by
`$addFields`, `$project`, `$replaceRoot`, etc., it has a single registration:

```cpp
REGISTER_AGG_STAGE_MAPPING(singleDocumentTransformation,
                           DocumentSourceSingleDocumentTransformation::id,
                           documentSourceSingleDocumentTransformationToStageFn)
```

If your stage uses `DocumentSourceSingleDocumentTransformation`, you get execution-layer
support for free.

---

## Pattern B: Multi-Stage Alias (Desugaring)

Some user-facing stages desugar into multiple internal stages during parsing. The class
itself is never a runtime `DocumentSource` instance—it only provides a `createFromBson`
that returns a list.

### Reference: `$sortByCount`

**Files:**
- `src/mongo/db/pipeline/document_source_sort_by_count.h`
- `src/mongo/db/pipeline/document_source_sort_by_count.cpp`

`$sortByCount` desugars into `$group` + `$sort`:

```cpp
// document_source_sort_by_count.h
DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(SortByCount);

class DocumentSourceSortByCount final {
public:
    static constexpr StringData kStageName = "$sortByCount"_sd;

    static std::list<boost::intrusive_ptr<DocumentSource>> createFromBson(
        BSONElement elem,
        const boost::intrusive_ptr<ExpressionContext>& pExpCtx);

private:
    DocumentSourceSortByCount() = default;
};
```

The implementation constructs BSON for `$group` and `$sort` and delegates to their parsers:

```cpp
// document_source_sort_by_count.cpp

REGISTER_LITE_PARSED_DOCUMENT_SOURCE(sortByCount,
                                     SortByCountLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);

// Note: REGISTER_DOCUMENT_SOURCE_*CONTAINER*_... for multi-stage returns
REGISTER_DOCUMENT_SOURCE_CONTAINER_WITH_STAGE_PARAMS_DEFAULT(sortByCount,
                                                             DocumentSourceSortByCount,
                                                             SortByCountStageParams);

list<intrusive_ptr<DocumentSource>> DocumentSourceSortByCount::createFromBson(
    BSONElement elem, const intrusive_ptr<ExpressionContext>& pExpCtx) {
    // Validate the input...

    BSONObj groupObj = BSON("$group" << BSON("_id" << elem << "count" << BSON("$sum" << 1)));
    BSONObj sortObj  = BSON("$sort"  << BSON("count" << -1));

    auto groupSource = DocumentSourceGroup::createFromBson(groupObj.firstElement(), pExpCtx);
    auto sortSource  = DocumentSourceSort::createFromBson(sortObj.firstElement(), pExpCtx);

    return {groupSource, sortSource};
}
```

Key differences from Pattern A:

- Returns a `std::list<...>` (multiple stages), not a single `intrusive_ptr`.
- Uses `REGISTER_DOCUMENT_SOURCE_CONTAINER_WITH_STAGE_PARAMS_DEFAULT` instead of
  `REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT`.
- No `ALLOCATE_DOCUMENT_SOURCE_ID` needed since no runtime `DocumentSource` instance exists.
- No exec-layer registration needed—the desugared stages each have their own.

### Reference: `$setWindowFields`

`$setWindowFields` is a more complex desugaring example. It expands into up to four stages:

```
$setWindowFields: {partitionBy: {$foo: "$x"}, sortBy: {y: 1}, output: {...}}
    │
    ▼
$set: {__tmp: {$foo: "$x"}}           ← (only if partitionBy is a complex expression)
$sort: {__tmp: 1, y: 1}               ← (combined partition + sort key)
$_internalSetWindowFields: {...}       ← (the actual window function execution)
$unset: '__tmp'                        ← (only if $set was added)
```

The public-facing `$setWindowFields` is a factory in a namespace (not a class):

```cpp
namespace document_source_set_window_fields {
constexpr StringData kStageName = "$setWindowFields"_sd;

std::list<boost::intrusive_ptr<DocumentSource>> createFromBson(
    BSONElement elem, const boost::intrusive_ptr<ExpressionContext>& pExpCtx);
}
```

The actual execution logic lives in `DocumentSourceInternalSetWindowFields`, which is a
Pattern C (direct subclass, blocking) stage.

---

## Pattern C: Blocking Stage (Direct DocumentSource Subclass)

For stages that need full control over their behavior—buffering, spilling, custom
optimization—you subclass `DocumentSource` directly. This is the most common pattern for
blocking stages, but also used by streaming stages that need custom logic (e.g., `$limit`).

### Reference: `$_internalSetWindowFields` (blocking)

```cpp
// document_source_set_window_fields.h
class DocumentSourceInternalSetWindowFields final : public DocumentSource {
public:
    static constexpr StringData kStageName = "$_internalSetWindowFields"_sd;

    static boost::intrusive_ptr<DocumentSource> createFromBson(
        BSONElement elem, const boost::intrusive_ptr<ExpressionContext>& pExpCtx);

    // --- Required overrides ---

    const char* getSourceName() const override { return kStageName.data(); }

    static const Id& id;
    Id getId() const override { return id; }

    StageConstraints constraints(PipelineSplitState) const final {
        return StageConstraints(StreamType::kBlocking,           // Must buffer
                                PositionRequirement::kNone,
                                HostTypeRequirement::kNone,
                                DiskUseRequirement::kWritesTmpData,  // May spill
                                FacetRequirement::kAllowed,
                                TransactionRequirement::kAllowed,
                                LookupRequirement::kAllowed,
                                UnionRequirement::kAllowed);
    }

    Value serialize(const SerializationOptions& opts) const final;
    DepsTracker::State getDependencies(DepsTracker* deps) const final;
    void addVariableRefs(std::set<Variables::Id>* refs) const final;
    GetModPathsReturn getModifiedPaths() const final;

    boost::optional<DistributedPlanLogic> distributedPlanLogic(
        const DistributedPlanContext* ctx) override {
        return DistributedPlanLogic{nullptr, this, boost::none};  // Merge on one node
    }

    boost::intrusive_ptr<DocumentSource> optimize();
    DocumentSourceContainer::iterator optimizeAt(
        DocumentSourceContainer::iterator itr, DocumentSourceContainer* container);
};
```

Registration in the `.cpp`:

```cpp
ALLOCATE_DOCUMENT_SOURCE_ID(_internalSetWindowFields,
                            DocumentSourceInternalSetWindowFields::id)

REGISTER_LITE_PARSED_DOCUMENT_SOURCE(_internalSetWindowFields,
                                     InternalSetWindowFieldsLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);

REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(_internalSetWindowFields,
                                                   DocumentSourceInternalSetWindowFields,
                                                   InternalSetWindowFieldsStageParams);
```

And the exec-layer registration:

```cpp
REGISTER_AGG_STAGE_MAPPING(_internalSetWindowFields,
                           DocumentSourceInternalSetWindowFields::id,
                           documentSourceInternalSetWindowFieldsToStageFn);
```

The `doGetNext()` for the blocking execution stage uses a `PartitionIterator` to buffer
documents within each partition and evaluates window function executors against the current
document in context of its partition window.

### Reference: `$limit` (streaming, direct subclass)

```cpp
class DocumentSourceLimit final : public DocumentSource {
public:
    static constexpr StringData kStageName = "$limit"_sd;

    StageConstraints constraints(PipelineSplitState) const final {
        return StageConstraints{StreamType::kStreaming,          // No buffering needed
                                PositionRequirement::kNone,
                                HostTypeRequirement::kNone,
                                DiskUseRequirement::kNoDiskUse,
                                FacetRequirement::kAllowed,
                                TransactionRequirement::kAllowed,
                                LookupRequirement::kAllowed,
                                UnionRequirement::kAllowed};
    }

    static const Id& id;
    Id getId() const override { return id; }

    boost::optional<DistributedPlanLogic> distributedPlanLogic(
        const DistributedPlanContext* ctx) final {
        // Optimization: run $limit on shards too, then merge with another $limit
        return DistributedPlanLogic{
            this, DocumentSourceLimit::create(getExpCtx(), _limit), boost::none};
    }
};
```

---

## Stage Constraints

Every `DocumentSource` must implement `constraints()` returning a `StageConstraints` struct.
The constructor takes these required parameters:

| Parameter | Type | Values |
|-----------|------|--------|
| `streamType` | `StreamType` | `kStreaming`, `kBlocking` |
| `requiredPosition` | `PositionRequirement` | `kNone`, `kFirst`, `kLast`, `kCustom` |
| `hostRequirement` | `HostTypeRequirement` | `kNone`, `kLocalOnly`, `kRunOnceAnyNode`, `kAnyShard`, `kRouter`, `kAllShardHosts` |
| `diskRequirement` | `DiskUseRequirement` | `kNoDiskUse`, `kWritesTmpData`, `kWritesPersistentData` |
| `facetRequirement` | `FacetRequirement` | `kAllowed`, `kNotAllowed` |
| `transactionRequirement` | `TransactionRequirement` | `kAllowed`, `kNotAllowed` |
| `lookupRequirement` | `LookupRequirement` | `kAllowed`, `kNotAllowed` |
| `unionRequirement` | `UnionRequirement` | `kAllowed`, `kNotAllowed` |

Additionally, there are many boolean flags that can be set on the returned struct:

| Flag | Default | Purpose |
|------|---------|---------|
| `requiresInputDocSource` | `true` | `false` for stages that generate their own data |
| `outputDependsOnSingleInput` | `false` | `true` if each output traces to exactly one input |
| `preservesCardinality` | `false` | `true` if the stage does not change the number of documents |
| `canSwapWithMatch` | `false` | Enables `$match` push-down past this stage |
| `canSwapWithSkippingOrLimitingStage` | `false` | Enables `$skip`/`$limit` swapping |
| `canSwapWithSingleDocTransformOrRedact` | `false` | Enables projection/redact swapping |
| `isAllowedWithinUpdatePipeline` | `false` | Enables use in pipeline-style updates |
| `canAppearOnlyOnceInPipeline` | `false` | Enforced during validation |
| `preservesOrderAndMetadata` | `false` | Indicates the stage does not disturb sort order |
| `isIndependentOfAnyCollection` | `false` | For stages like `$currentOp` |
| `canRunOnTimeseries` | `true` | Set to `false` to disallow on time-series collections |

The constructor enforces invariants via `tassert`—for example, blocking stages cannot be
allowlisted for change streams, and stages allowed in `$facet` cannot have position
requirements.

---

## Registration Mechanics

There are three independent registration systems, each using `MONGO_INITIALIZER_GENERAL`
to run at process startup in a specific order.

### 1. Lite Parser Registration

Registers the stage name (e.g., `"$addFields"`) → `LiteParsedDocumentSource::Parser`.

```cpp
REGISTER_LITE_PARSED_DOCUMENT_SOURCE(addFields,
                                     AddFieldsLiteParsed::parse,
                                     AllowedWithApiStrict::kAlways);
```

Variants:
- `REGISTER_LITE_PARSED_DOCUMENT_SOURCE_WITH_FEATURE_FLAG(...)` — gated by a feature flag.
- `REGISTER_INTERNAL_LITE_PARSED_DOCUMENT_SOURCE(...)` — internal-only stages.
- `REGISTER_TEST_LITE_PARSED_DOCUMENT_SOURCE(...)` — test-only stages.
- `REGISTER_LITE_PARSED_DOCUMENT_SOURCE_CONDITIONALLY(...)` — most general form.

For the common case where a stage has no special privileges, namespaces, or custom lite
parsing, use `DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(StageName)` in the header. This
macro generates both the `StageParams` class and the `LiteParsed` class.

### 2. StageParams → DocumentSource Registration

Maps `StageParams::Id` → factory function that produces `DocumentSource` from
`StageParams`.

For stages that return a single `DocumentSource`:
```cpp
REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(addFields,
                                                   DocumentSourceAddFields,
                                                   AddFieldsStageParams);
```

For stages that return a `std::list<DocumentSource>` (multi-stage aliases):
```cpp
REGISTER_DOCUMENT_SOURCE_CONTAINER_WITH_STAGE_PARAMS_DEFAULT(sortByCount,
                                                             DocumentSourceSortByCount,
                                                             SortByCountStageParams);
```

Both macros assume the `DocumentSource` class has a `static createFromBson(BSONElement,
ExpressionContext)` method and that the `StageParams` class has `getOriginalBson()`.

### 3. DocumentSource → exec::agg::Stage Registration

Maps `DocumentSource::Id` → factory function that builds the execution stage.

```cpp
// In src/mongo/db/exec/agg/my_stage.cpp:
REGISTER_AGG_STAGE_MAPPING(myStage,
                           DocumentSourceMyStage::id,
                           documentSourceMyStageToStageFn);
```

The factory function typically `dynamic_cast`s the `DocumentSource` to the concrete type,
extracts the parsed state, and constructs the `exec::agg::Stage`:

```cpp
StagePtr documentSourceMyStageToStageFn(const intrusive_ptr<DocumentSource>& ds) {
    auto* myDS = dynamic_cast<DocumentSourceMyStage*>(ds.get());
    tassert(..., "expected DocumentSourceMyStage", myDS);
    return make_intrusive<exec::agg::MyStage>(
        myDS->kStageName,
        myDS->getExpCtx(),
        /* ...transfer parsed state... */);
}
```

---

## The Execution Layer: exec::agg::Stage

Every `exec::agg::Stage` implements a single virtual method:

```cpp
virtual GetNextResult doGetNext() = 0;
```

`GetNextResult` is a tagged union with these states:
- `kAdvanced` — contains a `Document` result.
- `kEOF` — the stage is exhausted.
- `kPauseExecution` — not ready yet, but more results may come (must be propagated).
- `kAdvancedControlDocument` — a change stream control event.

The base class `Stage` provides:
- `pSource` — pointer to the upstream stage (set via `buildStageAndStitch`).
- `pExpCtx` — the expression context.
- `getNext()` — public API that calls `doGetNext()` with interrupt checking and optional timing.
- `dispose()` — cleanup hook (override `doDispose()`).
- `doForceSpill()` — override for stages that can spill to disk.

### Streaming doGetNext() pattern

```cpp
GetNextResult MyStreamingStage::doGetNext() {
    auto input = pSource->getNext();
    if (!input.isAdvanced()) return input;  // Propagate EOF/pause
    return transformDocument(input.releaseDocument());
}
```

### Blocking doGetNext() pattern

```cpp
GetNextResult MyBlockingStage::doGetNext() {
    if (!_populated) {
        // Consume all upstream input
        for (auto input = pSource->getNext(); input.isAdvanced(); input = pSource->getNext()) {
            _buffer.add(input.releaseDocument());
        }
        _populated = true;
    }

    if (_buffer.hasNext()) {
        return GetNextResult{_buffer.next()};
    }
    return GetNextResult::makeEOF();
}
```

### Pipeline construction

The `exec::agg::PipelineBuilder` converts a full `Pipeline` (list of `DocumentSource`
objects) into a chain of `exec::agg::Stage` objects:

```cpp
for each DocumentSource ds in pipeline:
    stages.push_back(buildStageAndStitch(ds, stages.back()));
```

`buildStageAndStitch` looks up the registered factory by `ds->getId()`, constructs the
stage, and calls `newStage->setSource(previousStage)`.

---

## Pipeline Optimization In Depth

Pipeline optimization is driven by a rule-based rewrite engine. The entry point is
`pipeline_optimization::optimizePipeline()` in `src/mongo/db/pipeline/optimization/optimize.cpp`.

### The Optimization Loop

The engine applies three passes of rule-based rewrites:

1. **Testing rules** — additional experimental rules, gated by a query knob.
2. **Reordering rules** — stage reordering (`$match` push-down, sort reordering, etc.).
3. **InPlace rules** — per-stage simplification (`optimize()` on expressions, empty stage
   removal, etc.).

For each position in the pipeline, the engine enqueues applicable rules (registered per
`DocumentSource` type), pops the highest-priority rule, checks its precondition, and runs
its transform. If the transform modified the pipeline, the engine re-queues rules at the
affected position. Otherwise it advances.

Stages participate through two hooks:

### Per-stage optimization: `optimize()`

Called on each `DocumentSource` during the InPlace pass. Simplifies internal expressions:

```cpp
boost::intrusive_ptr<DocumentSource> DocumentSourceInternalSetWindowFields::optimize() {
    if (_partitionBy) {
        _partitionBy = _partitionBy->get()->optimize();
    }
    for (auto&& outputField : _outputFields) {
        outputField.expr->optimize();
    }
    return this;
}
```

Return `this` to keep the stage, or `nullptr` to remove it from the pipeline (e.g., an
empty `$addFields` with no fields to add).

### Cross-stage optimization: `optimizeAt()`

Called during the Reordering pass to examine a stage in context of its neighbors. Can
reorder, merge, or remove stages:

```cpp
DocumentSourceContainer::iterator MyStage::optimizeAt(
    DocumentSourceContainer::iterator itr,
    DocumentSourceContainer* container) {
    // `itr` points to `this` in the pipeline container.
    // Examine neighbors with std::prev(itr) and std::next(itr).
    // Use container->erase() to remove, std::swap to reorder.
    // Return an iterator to the next stage to examine.
    return std::next(itr);
}
```

The engine wraps `optimizeAt()` in `optimizeAtWrapper<DS>()`, which detects whether the
stage list changed by comparing adjacent-stage pointers before and after the call. If
something changed, it re-queues rules from the updated position.

### `$match` Push-Down

`$match` push-down is the most important optimization pattern. It moves filter predicates
as early in the pipeline as possible, reducing the number of documents that later stages
must process.

**How it works:**

1. The optimizer finds a `$match` stage and looks at the preceding stage.
2. If the preceding stage has `constraints().canSwapWithMatch == true`, the optimizer
   attempts to push the `$match` before it.
3. The `$match` predicates are split using `DocumentSourceMatch::splitMatchByModifiedFields`,
   which calls `getModifiedPaths()` on the preceding stage.
4. Predicates that depend only on unmodified (or renamed) paths are pushed before the stage.
   Remaining predicates stay in place.

**Predicate splitting** is the key mechanism. Given `getModifiedPaths()` returns:
- `kFiniteSet{a, b}` — predicates on `a` and `b` stay; predicates on other fields move.
- `kAllExcept{x, y}` — only predicates on `x` and `y` can move.
- `kAllPaths` — nothing can move.
- `kNotSupported` — nothing can move (conservative).

**Renames** in `getModifiedPaths()` (e.g., `$project: {newName: "$oldName"}`) allow the
optimizer to rewrite the predicate's field path when pushing it before the rename. Complex
renames (involving dotted paths into arrays) are handled conditionally via
`internalQueryPermitMatchSwappingForComplexRenames`.

**`$match` + `$match` coalescing:** When two adjacent `$match` stages are found, they are
merged with `$and` into a single `$match`.

### Sort Optimization

`DocumentSourceSort::optimizeAt()` performs:

1. **Limit absorption:** A `$limit` following a `$sort` (possibly separated by stages with
   `canSwapWithSkippingOrLimitingStage`) is folded into the sort executor's limit, enabling
   top-K sort instead of full sort.
2. **Redundant sort removal:** If two adjacent `$sort` stages exist and the first has no
   limit, the first is removed (sort is not stable).
3. **Same-key coalescing:** Two adjacent sorts with the same key pattern take the minimum
   of their limits.

`$_internalSetWindowFields` also optimizes adjacent sorts by detecting when a following
`$sort` is redundant relative to the window function's own sort requirement, or when the
sort can be pushed before the window stage.

### Stage Coalescing

| Adjacent stages | Optimization |
|----------------|--------------|
| `$match` + `$match` | Merged with `$and` |
| `$limit` + `$limit` | Take minimum |
| `$skip` + `$skip` | Sum (overflow-aware) |
| Adjacent exclusion `$project`s | Union of excluded paths |

### Projection Push-Down

`TransformerInterface` exposes `extractComputedProjections()` and
`extractProjectOnFieldAndRename()` so that computed fields can be extracted from a
`$project`/`$addFields` and pushed closer to their data source. This is used by the
time-series `$_internalUnpackBucket` stage to push meta-field projections before bucket
unpacking.

### Modified Paths: `getModifiedPaths()`

This method is the foundation of most optimization decisions. The return type
`GetModPathsReturn` includes:

- `type` — one of `kNotSupported`, `kAllPaths`, `kFiniteSet`, `kAllExcept`.
- `paths` — the set of modified (or unmodified, for `kAllExcept`) paths.
- `renames` — a map from new name to old name for fields that were renamed.
- `complexRenames` — renames involving dotted paths (may involve arrays).

**Every stage implementing `canSwapWithMatch = true` must also implement
`getModifiedPaths()`**, or `$match` push-down will conservatively refuse to move any
predicates past it.

### Dependency Analysis: `DepsTracker`

`DepsTracker` accumulates field and metadata dependencies across the pipeline. It tracks:
- `fields` — set of field paths needed.
- `needWholeDocument` — if any stage needs the entire document.
- `metadataDeps` — which metadata types are read.
- State flags: `EXHAUSTIVE_FIELDS` (all field deps known), `EXHAUSTIVE_META` (all metadata
  deps known), `SEE_NEXT` (examine the next stage too).

`Pipeline::getDependenciesForContainer()` walks stages left-to-right, merging per-stage
`getDependencies()`. Fields generated by earlier stages (tracked via `getModifiedPaths()`)
are excluded from the dependency set, since they don't need to come from the collection.
If no stage ever returns `EXHAUSTIVE_FIELDS`, the tracker conservatively sets
`needWholeDocument = true`.

---

## Buffering, Memory Management, and Spilling

Blocking stages must buffer documents in memory. This section covers the infrastructure
for managing memory, spilling to disk, and the data structures involved.

### Memory Tracking

The `MemoryUsageTracker` hierarchy provides per-stage memory accounting:

- **`SimpleMemoryUsageTracker`** — tracks a single memory counter against a maximum.
  `withinMemoryLimit()` checks `inUseBytes <= maxAllowed`.
- **`MemoryUsageTracker`** — holds named child `SimpleMemoryUsageTracker` instances (e.g.,
  per accumulator field in `$group`, or `"PartitionIterator"` for window functions).
- **`OperationMemoryUsageTracker`** — connects stage memory to the operation-wide tracker
  (visible in CurOp and cursor state).

Stages should use `OperationMemoryUsageTracker::createChunkedMemoryUsageTrackerForStage()`
to get a tracker that reports usage to CurOp in discrete chunks (reducing lock contention).

### How Blocking Stages Buffer

**`$group` (GroupProcessor):**
- Groups are stored in a `ValueUnorderedMap<vector<AccumulatorState>>`.
- Each new group key charges `key.getApproximateSize()` to the tracker.
- Per-accumulator memory is tracked via named sub-trackers updated on every `accumulate()`.
- When memory is tight and disk is disallowed, `freeMemory()` calls
  `reduceMemoryConsumptionIfAble()` on accumulators before considering uassert.
- When disk is allowed and memory exceeds the limit, the group processor spills sorted
  runs to disk using `SorterFile` + `FileBasedSorterStorage`.

**`$sort` (SortExecutor):**
- The sort executor wraps a `Sorter<Value, Document>` configured with `MaxMemoryUsageBytes`.
- During loading, each `add(sortKey, doc)` goes to the sorter. The sorter's internal logic
  enforces the memory budget and spills sorted runs to disk when allowed.
- After `loadingDone()`, results come from a merge iterator over in-memory and on-disk runs.
- The bounded/time-based sort (`_timeSorter`) only holds one partition at a time.

**`$_internalSetWindowFields` (PartitionIterator):**
- Documents within a partition are buffered in a `SpillableDeque`: an in-memory
  `std::deque<Document>` that can overflow to a `SpillTable` on disk.
- The `PartitionIterator` pulls from upstream only as needed (`operator[]` / `advance`).
- **Retention control:** Each window function executor registers a `PartitionAccessor`
  with a retention policy. `releaseExpired()` computes the minimum index still needed
  across all accessors and calls `freeUpTo(minIndex)`, preventing unbounded memory growth.

### SpillableDeque

`SpillableDeque` is the general-purpose spillable buffer used by window functions,
`$graphLookup`, and other stages:

- Appends documents to an in-memory deque, tracking size via a `SimpleMemoryUsageTracker`.
- On each `addDocument`, if `!withinMemoryLimit()` and `allowDiskUse`, calls `spillToDisk()`.
- If memory exceeds the limit and disk is not allowed, it throws a uassert with a message
  suggesting `allowDiskUse: true`.
- Spill writes are batched (up to 1000 records or 16MB per flush) via `SpillTableBatchWriter`.

### The `doForceSpill()` Mechanism

The `forceSpill()` method on `Stage` propagates spill pressure through the pipeline:

```cpp
void forceSpill() {
    pExpCtx->checkForInterrupt();
    doForceSpill();       // Spill this stage's data
    if (pSource) {
        pSource->forceSpill();  // Recurse upstream
    }
}
```

`Pipeline::forceSpill()` starts at the last stage and propagates backward toward the
source. Stages that hold spillable state should override `doForceSpill()`:

- **SortStage:** Calls `_sortExecutor->forceSpill()`.
- **GroupBaseStage:** Calls `_groupProcessor->spill()`.
- **InternalSetWindowFieldsStage:** Calls `_iterator.spillToDisk()`.
- **GraphLookUpStage, BucketAutoStage:** Spill their respective data structures.
- **CursorStage:** Forwards to the plan executor's `forceSpill` (so nested find execution
  can spill too).

### Exchange Stage for Parallel Processing

`DocumentSourceExchange` (`$_internalExchange`) enables multi-threaded pipeline execution:

- Owns a shared `Exchange` object with an inner pipeline, mutex, condition variable, and
  one `ExchangeBuffer` per consumer.
- **Producer:** One consumer thread at a time runs `loadNextBatch()`, pulling from the inner
  pipeline and routing documents by policy (broadcast, round-robin, or key-range).
- **Backpressure:** Each `ExchangeBuffer` tracks `_bytesInBuffer`. When it exceeds the
  configured limit (up to 100MB), loading pauses until consumers drain.
- **Broadcast mode** clones documents for thread safety.

### Document Caching

`DocumentSourceSequentialDocumentCache` provides replay of a fixed document sequence:

- **Building phase:** Documents are added via `add()`. If total size exceeds `_maxSizeBytes`,
  the cache is abandoned (falls back to re-executing upstream).
- **Serving phase:** After `freeze()`, the cache replays documents from memory via an
  iterator, avoiding re-execution of the upstream pipeline.

### Best Practices for Memory-Efficient Stages

1. **Prefer streaming** — do not hold `Document` references across `getNext()` calls unless
   necessary. Releasing immediately avoids COW clones.
2. **Use the right tracker** — create via
   `OperationMemoryUsageTracker::createChunkedMemoryUsageTrackerForStage()` so CurOp and
   cursor stash reflect your memory usage.
3. **For unbounded retention** — use `SpillableDeque` / `SpillableDocumentMap` or the
   `Sorter` and gate on `expCtx->getAllowDiskUse()`.
4. **Before failing or spilling** — follow `$group`'s pattern: try
   `reduceMemoryConsumptionIfAble()` before falling back to disk or throwing.
5. **For window-like access** — use explicit expiration policies (`PartitionAccessor` +
   `freeUpTo`) so the cache does not grow with the collection.
6. **Report spill stats** — use `SpillingStats` / `updateSpillingStats` consistently for
   explain output.
7. **Implement `doForceSpill()`** if the stage holds spillable state.

---

## Additional Stage Categories

The three core patterns (A, B, C) cover the basic mechanisms, but several categories of
stages have additional requirements worth understanding.

### Stages with Sub-Pipelines ($lookup, $facet, $unionWith)

Stages that reference child pipelines need a custom `LiteParsedDocumentSource` that extends
`LiteParsedDocumentSourceNestedPipelines<Derived>` (defined in
`lite_parsed_document_source_nested_pipelines.h`). This template provides:

- `getInvolvedNamespaces()` — aggregates namespaces from the foreign collection and all
  sub-pipeline stages.
- `getForeignExecutionNamespaces()` — namespaces needed for execution locking.
- `getMutableSubPipelines()` — returns the stored `std::vector<LiteParsedPipeline>` for
  privilege checks and namespace tracking.
- `requiredPrivilegesBasic()` — computes required privileges by iterating sub-pipelines.

**`$lookup`** uses this with a single sub-pipeline and a foreign namespace. It also supports
`let` variables to pass values from the outer document into the sub-pipeline. At the
`DocumentSource` level, it holds a `LookUpSharedState` containing the resolved pipeline,
the exec pipeline, and introspection pipeline.

**`$facet`** uses it with multiple named sub-pipelines (one per facet). Each sub-pipeline
runs independently against the same input. `$facet` is a blocking stage — it buffers all
input into a `TeeBuffer` shared across facet sub-pipelines, then each sub-pipeline
consumes from the buffer. It produces a single output document containing an array per facet.
`$facet` uses `FacetRequirement::kNotAllowed` in its own constraints (facets cannot be nested).

**`$unionWith`** takes a single sub-pipeline over a different (or same) collection and
appends its results after the main pipeline's results.

**Key considerations for sub-pipeline stages:**
- Override `getSubPipeline()` to return the sub-pipeline's `DocumentSourceContainer` for
  introspection.
- Override `addInvolvedCollections()` to report foreign namespaces.
- Override `detachSourceFromOperationContext()` and `reattachSourceToOperationContext()` to
  propagate across sub-pipelines.
- Override `validateSourceOperationContext()` to validate across sub-pipelines.

### Write Stages ($out, $merge)

Write stages inherit from `DocumentSourceWriter`, which provides:

- `getDependencies()` returns `needWholeDocument = true` and `EXHAUSTIVE_ALL`.
- `distributedPlanLogic()` returns `{nullptr, this, boost::none}` — write stages always
  run on the merge node.
- `canRunInParallelBeforeWriteStage()` returns `true`.
- `computeMergeShardId()` delegates to `MongoProcessInterface` to find the shard owning
  the output namespace.

Write stages use `PositionRequirement::kLast` and `DiskUseRequirement::kWritesPersistentData`.
They manipulate the `OperationContext` read concern via `DocumentSourceWriteBlock` (an RAII
guard that temporarily switches to local read concern and no-timestamp reads for the write
operation).

**`$out`** replaces the output collection atomically (via a temp collection + rename).
**`$merge`** upserts/replaces/merges into an existing collection with configurable behavior
on match and no-match.

### Initial Source Stages ($geoNear, $currentOp, $documents, $changeStream)

Stages that generate their own data instead of consuming from an input collection use
`setConstraintsForNoInputSources()`, which sets:

```cpp
requiresInputDocSource = false;
consumesLogicalCollectionData = false;
preservesCardinality = false;
outputDependsOnSingleInput = false;
```

**`$geoNear`** requires `PositionRequirement::kFirst` — it must be the first stage because
it uses a special index scan internally. It produces sorted output (ranked by distance).

**`$currentOp`** uses `HostTypeRequirement::kLocalOnly` and
`isIndependentOfAnyCollection = true` — it reads operation metadata, not collection data.

**`$documents`** generates documents from literal expressions — useful for testing or
generating data. It requires no input collection.

**`$changeStream`** is a Pattern B desugaring stage that expands into a chain of internal
change stream stages (oplog match, transform, check resumability, etc.). Each internal
stage uses `ChangeStreamRequirement::kChangeStreamStage` and must be streaming.

### Cardinality-Changing Streaming Stages ($unwind)

`$unwind` is streaming (`StreamType::kStreaming`) but it changes the number of documents —
it can produce zero, one, or many output documents per input document (by expanding an array
field). This is a valid streaming stage because it processes one input at a time without
buffering. Its constraints set `preservesCardinality = false`.

### Streaming Group ($\_internalStreamingGroup)

When the optimizer detects that the input to a `$group` is sorted on a prefix of the group
key, it can replace the blocking `$group` with `$_internalStreamingGroup`. This stage
processes groups in batches — all groups sharing the same monotonic key value form one batch.
When a new monotonic key value is encountered, the current batch is finalized and drained
before starting the next. This uses significantly less memory than the full hash-based group
because only one batch of groups exists in memory at a time.

### Internal Stages (naming convention)

Internal stages use the `$_internal` prefix (e.g., `$_internalSetWindowFields`,
`$_internalStreamingGroup`, `$_internalUnpackBucket`, `$_internalInhibitOptimization`).
They are registered with `REGISTER_INTERNAL_LITE_PARSED_DOCUMENT_SOURCE` which sets
`AllowedWithApiStrict::kInternal` and `AllowedWithClientType::kInternal`, preventing use by
external clients.

### Custom LiteParsedDocumentSource

For stages with special privilege requirements, foreign namespace tracking, or custom read
concern behavior, you need a custom `LiteParsedDocumentSource` instead of the
`DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED` macro. Options include:

- **`LiteParsedDocumentSourceDefault<Derived>`** — no privileges, no namespaces (most stages).
- **`LiteParsedDocumentSourceInternal<Derived>`** — requires `ActionType::internal` privilege.
- **`LiteParsedDocumentSourceForeignCollection<Derived>`** — tracks one foreign namespace.
- **`LiteParsedDocumentSourceNestedPipelines<Derived>`** — tracks sub-pipelines and their
  namespaces/privileges.
- **Full custom class** — for stages like `$changeStream` or `$out` that need custom
  read concern checks, authz, or view handling.

Custom `LiteParsed` classes override methods like:
- `requiredPrivileges()` — declare auth requirements.
- `getInvolvedNamespaces()` — list foreign collections.
- `supportsReadConcern()` — validate read concern level.
- `assertSupportsMultiDocumentTransaction()` — validate transaction compatibility.
- `isInitialSource()` / `generatesOwnDataOnce()` — for self-generating stages.
- `isChangeStream()` / `isWriteStage()` — identify special stage types.

### LiteParsed Trait Methods

`LiteParsedDocumentSource` defines several boolean trait methods that downstream systems
use for classification without requiring the full `DocumentSource` to be constructed:

- `isChangeStream()` — true for `$changeStream`.
- `isWriteStage()` — true for `$out`, `$merge`.
- `generatesOwnDataOnce()` — true for stages like `$documents` that produce finite output.
- `isInitialSource()` — true for stages that don't consume input from a collection.
- `isSearchStage()` — true for `$search`, `$vectorSearch`.
- `isHybridSearchStage()` — true for `$rankFusion`, `$scoreFusion`.
- `isRankedStage()` — true for stages producing sorted/ranked output (`$geoNear`, `$sort`,
  `$rankFusion`).
- `isScoredStage()` — true for stages that set score metadata (`$score`).
- `isSelectionStage()` — true for stages that filter/select without modifying document
  fields (`$sample`, `$_internalInhibitOptimization`, `$score`).
- `requiresCollationForParsingUnshardedAggregate()` — true for stages like `$bucket` that
  need collation info at parse time to validate boundaries.

These traits are used by the query system for early validation, pipeline classification,
and hybrid search pipeline verification.

### Recursive Lookup ($graphLookup)

`$graphLookup` performs recursive graph traversal across a foreign collection. It uses
`LiteParsedDocumentSourceForeignCollection<LiteParsed>` for single-foreign-namespace
tracking and requires `ActionType::find` on the foreign collection. It takes a
`startWith` expression, `connectFromField`, `connectToField`, optional `maxDepth`, and
optional `restrictSearchWithMatch`. The result is an array of all reachable documents
appended as a new field.

Unlike `$lookup`, which runs a sub-pipeline once per input document, `$graphLookup`
performs iterative queries expanding from the seed values until no new documents are found
or `maxDepth` is reached.

### Recursive Document Processing ($redact)

`$redact` applies an expression recursively to each level of a document's nested structure.
It uses `$$DESCEND`, `$$PRUNE`, and `$$KEEP` to control which parts of the document tree
survive. Despite its recursive nature, it is a streaming stage
(`StreamType::kStreaming`, `outputDependsOnSingleInput = true`). It processes documents
one-at-a-time via a `RedactProcessor` that walks the document tree.

### Document-Generating Stages ($densify)

`$densify` is a streaming stage that can insert new documents into the output stream. For
example, when filling gaps in time-series data, it generates synthetic documents between
existing ones. It desugars `$densify` into `$_internalDensify` (the internal implementation)
with an optional preceding `$sort`. `$_internalDensify` is registered as an internal stage.

### Hybrid Search / Scoring Stages ($score, $rankFusion, $scoreFusion)

These stages support MongoDB's hybrid search functionality:

**`$score`** is a Pattern B desugaring stage that computes score metadata from an
expression. It sets `isScoredStage() = true` and `isSelectionStage() = true` because it
only modifies metadata, not document fields. It desugars into internal metadata-setting
stages.

**`$rankFusion`** is a Pattern B desugaring stage that takes multiple named sub-pipelines
(using `LiteParsedDocumentSourceNestedPipelines`), each producing ranked results. It
desugars into a complex pipeline involving the first sub-pipeline, followed by `$group`,
`$unwind`, `$addFields` for per-pipeline rank/score, then `$unionWith` stages for
remaining sub-pipelines, a final `$group` to merge, `$addFields` for combined score, and
`$sort` for the final ranking. It reports `isHybridSearchStage() = true` and
`isRankedStage() = true`.

**`$scoreFusion`** is similar but uses score-based fusion rather than rank-based.

### Time-Series Stages ($_internalUnpackBucket)

`$_internalUnpackBucket` is a core internal stage for time-series collections. It takes
compressed bucket documents (where measurements are stored columnar) and unpacks them into
individual event documents. It has extensive optimization logic:

- It can absorb `$match` predicates and push them into bucket-level filters
  (`_wholeBucketFilter` for predicates that apply to all events in a bucket,
  `_eventFilter` for per-event filtering).
- It tracks field inclusion/exclusion to minimize unpacking.
- It participates in the SBE compatibility system with an explicit `sbeCompatible` flag.
- It uses `BucketUnpacker` from `src/mongo/db/exec/timeseries/bucket_unpacker.h` for the
  actual unpacking logic.

### The Cursor Stage ($cursor)

`$cursor` is the internal initial-source stage that wraps a `PlanExecutor` to feed documents
into the pipeline. It is never created by users — the query system inserts it automatically.
It supports `CursorType::kRegular` for normal documents and `CursorType::kEmptyDocuments`
for count-like operations. It holds a `CursorSharedState` containing the `PlanExecutor`,
execution status, and cursor-specific stats.

### Variable Binding from Sub-Pipeline ($setVariableFromSubPipeline)

`$setVariableFromSubPipeline` is an internal stage that runs a sub-pipeline and assigns
its result to a pipeline variable. It inherits constraints from its sub-pipeline
(forwarding the strictest requirements). This is used by constructs like `$lookup` with
`let` bindings and `$$SEARCH_META`.

### Additional Desugaring Examples

Beyond the core patterns documented above:

- **`$bucket`** desugars into `$group` + `$sort` (similar to `$sortByCount` but with
  user-defined boundaries). It requires collation at parse time to validate boundary
  ordering.
- **`$bucketAuto`** is similar but computes boundaries automatically.
- **`$fill`** desugars into `$setWindowFields` + `$addFields`, using locf (last
  observation carried forward) or linear interpolation to fill missing values.
- **`$count`** desugars into `$group` with `$sum: 1`.

### Test and Debug Stages

`$_internalInhibitOptimization` is a passthrough streaming stage that deliberately opts
out of all optimizations (`preservesCardinality = false`,
`outputDependsOnSingleInput = false`). It prevents the optimizer from swapping,
coalescing, or pushing down stages across it. Registered with
`REGISTER_TEST_LITE_PARSED_DOCUMENT_SOURCE` which is only enabled when test commands are
active (`AllowedWithApiStrict::kNeverInVersion1`, condition
`getTestCommandsEnabled()`).

### Registration Macro Variants

The full set of registration macros for the lite parser:

| Macro | Client Access | API Strict | Condition |
|---|---|---|---|
| `REGISTER_LITE_PARSED_DOCUMENT_SOURCE` | Any | Allowed in 1 | Always |
| `REGISTER_INTERNAL_LITE_PARSED_DOCUMENT_SOURCE` | Internal only | Internal | Always |
| `REGISTER_TEST_LITE_PARSED_DOCUMENT_SOURCE` | Any | Never in V1 | `getTestCommandsEnabled()` |
| `REGISTER_LITE_PARSED_DOCUMENT_SOURCE_CONDITIONALLY` | Configurable | Configurable | Custom (feature flag or expression) |

All macros delegate to `REGISTER_LITE_PARSED_DOCUMENT_SOURCE_CONDITIONALLY`, which is a
`MONGO_INITIALIZER` that calls `LiteParsedDocumentSource::registerParser()`.

### Diagnostic and Metadata Stages

Many internal stages serve as data sources for diagnostic or metadata purposes. These
follow Pattern C (direct `DocumentSource` subclass) with internal registration and
typically use `HostTypeRequirement::kLocalOnly` or `kAnyShard`:

- `$collStats` / `$indexStats` / `$planCacheStats` — read collection/index/plan cache
  statistics. These use `PositionRequirement::kFirst` and produce documents from metadata.
- `$currentOp` / `$listLocalSessions` / `$listSessions` — read session and operation
  metadata, independent of any collection.
- `$listCatalog` / `$_internalListCollections` / `$listClusterCatalog` — enumerate
  collections and catalog entries.
- `$queryStats` / `$querySettings` — expose query-related diagnostics.
- `$_internalShardServerInfo` — returns shard topology information.
- `$shardedDataDistribution` — reports data distribution across shards.
- `$_internalShredDocuments` — decomposes documents into column-oriented representation.

These stages don't introduce new implementation patterns — they all use the same
registration and constraint machinery described throughout this guide. They are mentioned
here for completeness.

---

## Distributed (Sharded) Execution

The `distributedPlanLogic()` method controls how the stage behaves in a sharded cluster:

```cpp
boost::optional<DistributedPlanLogic> distributedPlanLogic(
    const DistributedPlanContext* ctx);
```

Return `boost::none` if the stage can run in parallel across shards unchanged. Otherwise,
return a `DistributedPlanLogic` specifying:

- `shardsStage` — a stage to run on each shard (e.g., a partial `$group`).
- `mergingStages` — stage(s) to run on the merge node.
- `mergeSortPattern` — if the merge needs to merge-sort results from shards.

Examples:
- `$limit` returns `{this, new $limit, none}` — apply limit on both shards and merger.
- `$_internalSetWindowFields` returns `{nullptr, this, none}` — run only on the merger.
- `$addFields` returns `boost::none` — runs in parallel.

---

## SBE Compatibility

The Slot-Based Execution (SBE) engine is an alternative execution backend. Stages and
expressions must declare their SBE compatibility level so the query planner can decide
which engine to use.

### Compatibility Levels

```cpp
enum struct SbeCompatibility {
    notCompatible,       // Not implemented in SBE
    requiresSbeFull,     // Requires featureFlagSbeFull (under development)
    requiresTrySbe,      // Requires internalQueryFrameworkControl = "trySbeEngine"
    noRequirements,      // Always SBE-compatible (unless SBE is completely disabled)
};
```

The enum values are ordered: `notCompatible < requiresSbeFull < requiresTrySbe < noRequirements`.
Higher values mean the construct is easier to run under SBE.

### How Stages Report SBE Compatibility

During parsing, expressions and stages call `expCtx->setSbeCompatibility(level)` when they
encounter constructs not implemented in SBE. The context tracks the **minimum** compatibility
level across all expressions.

`ExpressionContext` stores three separate SBE compatibility fields:
- `sbeCompatibility` — global minimum over all expressions.
- `sbeGroupCompatibility` — reset per `$group` parse (transient).
- `sbeWindowCompatibility` — reset per `$_internalSetWindowFields` parse (transient).

These per-stage fields are reset to `noRequirements` at the start of parsing each stage,
then `std::min`'d with the global compatibility after parsing completes.

### SBE Pushdown Decision

The query framework compares the accumulated compatibility level against the active query
framework control knob and feature flags:

```cpp
bool meetsRequirements(SbeCompatibility stageCompat) {
    return stageCompat >= minRequiredCompatibility;
}
```

If a pipeline's overall compatibility is below the threshold, it falls back to the classic
`exec::agg` engine.

### Implementing SBE Compatibility for New Stages

- If your stage or its expressions are not implemented in SBE, call
  `expCtx->setSbeCompatibility(SbeCompatibility::notCompatible)` during parsing.
- If partially implemented, use `requiresSbeFull` or `requiresTrySbe` as appropriate.
- When optimizing expressions, recalculate SBE compatibility (save and restore the
  context's SBE level around the optimization, as `$group` and `$_internalSetWindowFields`
  demonstrate).

---

## Build System Integration

### Adding source files

Most pipeline stages are compiled into the main `pipeline` library. Add your `.cpp` file
to the `srcs` list in `src/mongo/db/pipeline/BUILD.bazel`:

```python
mongo_cc_library(
    name = "pipeline",
    srcs = [
        # ...existing sources...
        "document_source_my_stage.cpp",
    ],
    # ...
)
```

### Adding exec-layer stage files

Exec-layer stage implementations live in `src/mongo/db/exec/agg/`. Their `.cpp` files
are referenced from the `pipeline` library's `srcs` using cross-package labels:

```python
mongo_cc_library(
    name = "pipeline",
    srcs = [
        # ...
        "//src/mongo/db/exec/agg:my_stage.cpp",
    ],
)
```

### IDL-backed stages

If your stage's spec is complex enough to warrant IDL parsing (like `$setWindowFields`),
create an `.idl` file and wire it through:

1. Define the IDL spec:
   ```
   src/mongo/db/pipeline/document_source_my_stage.idl
   ```

2. Add an `idl_generator` target in `BUILD.bazel`:
   ```python
   idl_generator(
       name = "document_source_my_stage_gen",
       src = "document_source_my_stage.idl",
       deps = ["//src/mongo/db:basic_types_gen"],
   )
   ```

3. Add the generated target to the `document_sources_idl` library:
   ```python
   mongo_cc_library(
       name = "document_sources_idl",
       srcs = [
           # ...
           "document_source_my_stage_gen",
       ],
   )
   ```

---

## Testing

### Unit test structure

Tests use the `AggregationContextFixture` which provides `getExpCtx()`:

```cpp
#include "mongo/db/pipeline/aggregation_context_fixture.h"

using MyStageTest = AggregationContextFixture;

TEST_F(MyStageTest, BasicBehavior) {
    auto myStage = DocumentSourceMyStage::createFromBson(
        BSON("$myStage" << BSON("field" << "$x")).firstElement(), getExpCtx());

    auto mock = exec::agg::MockStage::createForTest(
        {Document{{"x", 1}}, Document{{"x", 2}}}, getExpCtx());
    auto execStage = exec::agg::buildStageAndStitch(myStage, mock);

    auto next = execStage->getNext();
    ASSERT_TRUE(next.isAdvanced());
    // ... assert on next.getDocument() ...

    ASSERT_TRUE(execStage->getNext().isEOF());
}
```

### What to test

1. **Parsing** — valid and invalid BSON specs, including edge cases.
2. **Serialization round-trip** — `serialize()` → `createFromBson()` produces equivalent stage.
3. **Execution** — feed documents through `MockStage`, verify output.
4. **Pause propagation** — streaming stages must forward `kPauseExecution`.
5. **Dependencies** — `getDependencies()` returns correct field requirements.
6. **Modified paths** — `getModifiedPaths()` returns correct information for optimizer.
7. **Optimization** — `optimize()` simplifies expressions correctly.
8. **Error handling** — invalid inputs produce clear error messages.
9. **For desugaring stages** — verify the correct internal stages are produced.

### Test file naming

Follow the convention: `document_source_my_stage_test.cpp` in the same directory as the
implementation.

### Adding to BUILD.bazel

```python
mongo_cc_test(
    name = "document_source_my_stage_test",
    srcs = ["document_source_my_stage_test.cpp"],
    deps = [
        ":pipeline",
        "//src/mongo/db/exec/agg:mock_stage",
        "//src/mongo/unittest",
    ],
)
```

---

## End-to-End Checklist

Here is a step-by-step checklist for adding a new aggregation pipeline stage.

### 1. Choose your pattern

- [ ] **Pattern A** if your stage transforms each document independently (1:1). You only
  need a factory class and a `TransformerInterface` implementation.
- [ ] **Pattern B** if your stage desugars into existing stages. You only need a factory
  class with `createFromBson` returning a list.
- [ ] **Pattern C** if your stage needs custom buffering, blocking behavior, or control
  over execution. You subclass `DocumentSource` directly.

### 2. Create the header file

- [ ] Define `kStageName` as a `static constexpr StringData`.
- [ ] Use `DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(YourStage)` for default lite parsing,
  or define a custom `LiteParsedDocumentSource` subclass if you need special privilege
  checks or namespace introspection.
- [ ] For Pattern C: declare `static const Id& id` and `Id getId() const override`.
- [ ] Declare `createFromBson` (and optionally `create` convenience methods).

### 3. Create the implementation file

- [ ] Register the lite parser:
  `REGISTER_LITE_PARSED_DOCUMENT_SOURCE(name, parser, apiStrictPolicy)`.
- [ ] Register the DocumentSource builder:
  `REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT` (single) or
  `REGISTER_DOCUMENT_SOURCE_CONTAINER_WITH_STAGE_PARAMS_DEFAULT` (multi-stage).
- [ ] For Pattern C: allocate the ID with `ALLOCATE_DOCUMENT_SOURCE_ID(name, Class::id)`.
- [ ] Implement `createFromBson`: validate the BSON element type and contents, parse
  sub-expressions, construct the `DocumentSource`.
- [ ] Implement `constraints()` with appropriate `StageConstraints`.
- [ ] Implement `serialize()` for round-trip fidelity and explain output.
- [ ] Implement `getDependencies()` to declare field requirements.
- [ ] Implement `addVariableRefs()` to declare variable references.
- [ ] Implement `getModifiedPaths()` to enable optimizer push-downs.
- [ ] Implement `distributedPlanLogic()` for sharded execution.
- [ ] Optionally implement `optimize()` and/or `optimizeAt()`.

### 4. Create the exec-layer stage (Pattern C only)

- [ ] Create `src/mongo/db/exec/agg/my_stage.{h,cpp}`.
- [ ] Subclass `exec::agg::Stage` and implement `doGetNext()`.
- [ ] Write the factory function and register with `REGISTER_AGG_STAGE_MAPPING`.
- [ ] For blocking stages: implement the buffer-then-drain pattern with
  `MemoryUsageTracker`.
- [ ] For stages that can spill: use `SpillableDeque` or `Sorter`, gate on
  `expCtx->getAllowDiskUse()`, and override `doForceSpill()`.
- [ ] Use `releaseDocument()` on `GetNextResult` to avoid unnecessary COW clones.
- [ ] Do not hold `Document` references across `getNext()` calls in streaming stages.

### 5. Handle optimization

- [ ] If `canSwapWithMatch = true`: implement `getModifiedPaths()` returning `kFiniteSet`
  or `kAllExcept` with accurate modified/renamed paths.
- [ ] If expressions can be simplified: implement `optimize()` on the `DocumentSource`.
- [ ] If adjacent stages can be merged: implement `optimizeAt()`.
- [ ] If sort order is preserved: set `preservesOrderAndMetadata = true`.
- [ ] Report SBE compatibility via `expCtx->setSbeCompatibility(...)` during parsing.

### 6. Handle memory and buffering (blocking stages)

- [ ] Create a `MemoryUsageTracker` via
  `OperationMemoryUsageTracker::createChunkedMemoryUsageTrackerForStage()`.
- [ ] Track memory consumption of buffered documents using `getApproximateSize()`.
- [ ] Before exceeding the memory limit with disk disallowed, try
  `reduceMemoryConsumptionIfAble()`.
- [ ] When disk is allowed, spill using `SpillableDeque` / `Sorter` / custom spill path.
- [ ] For sliding-window access, use retention policies to free expired documents.
- [ ] Report spill statistics via `SpillingStats`.

### 7. Wire up the build system

- [ ] Add `.cpp` files to `src/mongo/db/pipeline/BUILD.bazel` (`pipeline` library `srcs`).
- [ ] Add exec `.cpp` files to the same `pipeline` library using cross-package labels.
- [ ] If using IDL: create the `.idl` file, add `idl_generator`, and add the generated
  target to `document_sources_idl`.

### 8. Write tests

- [ ] Create `document_source_my_stage_test.cpp`.
- [ ] Test parsing (valid + invalid specs).
- [ ] Test serialization round-trip.
- [ ] Test execution with `MockStage`.
- [ ] Test pause propagation (streaming stages).
- [ ] Test dependencies and modified paths.
- [ ] Test optimization behavior (`$match` push-down, stage coalescing).
- [ ] Test error handling.
- [ ] For desugaring stages: verify the correct internal stages are produced.
- [ ] Test memory limits and spilling (blocking stages).
- [ ] Test `doForceSpill()` if implemented.
- [ ] Add the test target to `BUILD.bazel`.
