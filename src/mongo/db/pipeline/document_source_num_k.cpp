#include "mongo/db/pipeline/document_source_num_k.h"

#include "mongo/db/pipeline/lite_parsed_document_source.h"
#include "mongo/db/pipeline/stage_params_to_document_source_registry.h"
#include "mongo/util/str.h"

namespace mongo {

using boost::intrusive_ptr;

ALLOCATE_DOCUMENT_SOURCE_ID(numK, DocumentSourceNumK::id)

REGISTER_LITE_PARSED_DOCUMENT_SOURCE(numK, NumKLiteParsed::parse, AllowedWithApiStrict::kAlways);

REGISTER_DOCUMENT_SOURCE_WITH_STAGE_PARAMS_DEFAULT(numK, DocumentSourceNumK, NumKStageParams);

namespace {
const StringData kPathField = "path"_sd;
const StringData kKField = "k"_sd;
const StringData kMetricField = "metric"_sd;
const StringData kQueryVectorField = "queryVector"_sd;
const StringData kScoreFieldField = "scoreField"_sd;
const StringData kDefaultScoreField = "score"_sd;

const StringSet kKnownFields = {
    kPathField, kKField, kMetricField, kQueryVectorField, kScoreFieldField};
}  // namespace

DocumentSourceNumK::DocumentSourceNumK(const intrusive_ptr<ExpressionContext>& expCtx,
                                       intrusive_ptr<Expression> queryVectorExpr,
                                       std::string path,
                                       long long k,
                                       std::string metric,
                                       std::string scoreField)
    : DocumentSource(kStageName, expCtx),
      _queryVectorExpr(std::move(queryVectorExpr)),
      _path(std::move(path)),
      _k(k),
      _metric(std::move(metric)),
      _scoreField(std::move(scoreField)) {}

intrusive_ptr<DocumentSource> DocumentSourceNumK::createFromBson(
    BSONElement elem, const intrusive_ptr<ExpressionContext>& expCtx) {

    uassert(9800000,
            str::stream() << kStageName << " spec must be an object, got "
                          << typeName(elem.type()),
            elem.type() == BSONType::Object);

    auto spec = elem.embeddedObject();

    expCtx->setSbeCompatibility(SbeCompatibility::notCompatible);

    // path
    auto pathElem = spec[kPathField];
    uassert(9800001,
            str::stream() << kStageName << " requires 'path' as a string",
            pathElem && pathElem.type() == BSONType::String);
    std::string path = pathElem.str();
    uassert(9800002, str::stream() << kStageName << " 'path' must not be empty", !path.empty());

    // k
    auto kElem = spec[kKField];
    uassert(9800003,
            str::stream() << kStageName << " requires 'k' as a positive integer",
            kElem && kElem.isNumber());
    long long k = kElem.safeNumberLong();
    uassert(9800004, str::stream() << kStageName << " 'k' must be >= 1", k >= 1);
    uassert(9800011, str::stream() << kStageName << " 'k' must be <= 10000, got " << k, k <= 10000);

    // metric
    auto metricElem = spec[kMetricField];
    uassert(9800005,
            str::stream() << kStageName << " requires 'metric' as a string",
            metricElem && metricElem.type() == BSONType::String);
    std::string metric = metricElem.str();
    uassert(9800006,
            str::stream() << kStageName
                          << " 'metric' must be 'cosine', 'dotProduct', or 'euclidean', got '"
                          << metric << "'",
            metric == "cosine" || metric == "dotProduct" || metric == "euclidean");

    // queryVector
    auto qvElem = spec[kQueryVectorField];
    uassert(9800007, str::stream() << kStageName << " requires 'queryVector'", qvElem);
    auto queryVectorExpr =
        Expression::parseOperand(expCtx.get(), qvElem, expCtx->variablesParseState);

    // scoreField (optional)
    std::string scoreField = kDefaultScoreField.toString();
    if (auto sf = spec[kScoreFieldField]) {
        uassert(
            9800008, str::stream() << kStageName << " 'scoreField' must be a string", sf.type() == BSONType::String);
        scoreField = sf.str();
        uassert(9800009,
                str::stream() << kStageName << " 'scoreField' must not be empty",
                !scoreField.empty());
    }

    // Reject unknown fields.
    for (auto&& field : spec) {
        uassert(9800010,
                str::stream() << kStageName << ": unknown field '" << field.fieldNameStringData()
                              << "'",
                kKnownFields.contains(field.fieldNameStringData()));
    }

    return make_intrusive<DocumentSourceNumK>(
        expCtx, std::move(queryVectorExpr), std::move(path), k, std::move(metric), std::move(scoreField));
}

Value DocumentSourceNumK::serialize(const SerializationOptions& opts) const {
    MutableDocument spec;
    spec[kPathField] = opts.serializeLiteral(_path);
    spec[kKField] = opts.serializeLiteral(_k);
    spec[kMetricField] = opts.serializeLiteral(_metric);
    spec[kQueryVectorField] = _queryVectorExpr->serialize(opts);
    if (_scoreField != kDefaultScoreField) {
        spec[kScoreFieldField] = opts.serializeLiteral(_scoreField);
    }
    return Value(DOC(kStageName << spec.freeze()));
}

DepsTracker::State DocumentSourceNumK::getDependencies(DepsTracker* deps) const {
    deps->fields.insert(_path);
    _queryVectorExpr->addDependencies(deps);
    return DepsTracker::State::SEE_NEXT;
}

void DocumentSourceNumK::addVariableRefs(std::set<Variables::Id>* refs) const {
    expression::addVariableRefs(_queryVectorExpr.get(), refs);
}

DocumentSource::GetModPathsReturn DocumentSourceNumK::getModifiedPaths() const {
    return {GetModPathsReturn::Type::kFiniteSet, OrderedPathSet{_scoreField}, {}};
}

}  // namespace mongo
