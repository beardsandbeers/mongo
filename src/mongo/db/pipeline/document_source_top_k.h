#pragma once

#include <string>

#include "mongo/db/pipeline/document_source.h"
#include "mongo/db/pipeline/expression.h"
#include "mongo/db/pipeline/lite_parsed_document_source.h"

namespace mongo {

DEFINE_LITE_PARSED_STAGE_DEFAULT_DERIVED(TopK);

class DocumentSourceTopK final : public DocumentSource {
public:
    static constexpr StringData kStageName = "$topK"_sd;

    static const Id& id;

    Id getId() const override {
        return id;
    }

    const char* getSourceName() const override {
        return kStageName.data();
    }

    StageConstraints constraints(PipelineSplitState) const final {
        return StageConstraints(StreamType::kBlocking,
                                PositionRequirement::kNone,
                                HostTypeRequirement::kNone,
                                DiskUseRequirement::kNoDiskUse,
                                FacetRequirement::kAllowed,
                                TransactionRequirement::kAllowed,
                                LookupRequirement::kAllowed,
                                UnionRequirement::kAllowed);
    }

    static boost::intrusive_ptr<DocumentSource> createFromBson(
        BSONElement elem, const boost::intrusive_ptr<ExpressionContext>& expCtx);

    Value serialize(const SerializationOptions& opts = SerializationOptions{}) const final;
    DepsTracker::State getDependencies(DepsTracker* deps) const final;
    void addVariableRefs(std::set<Variables::Id>* refs) const final;
    GetModPathsReturn getModifiedPaths() const final;

    boost::optional<DistributedPlanLogic> distributedPlanLogic(
        const DistributedPlanContext*) override {
        return DistributedPlanLogic{nullptr, this, boost::none};
    }

    const boost::intrusive_ptr<Expression>& getQueryVectorExpr() const {
        return _queryVectorExpr;
    }
    const std::string& getPath() const {
        return _path;
    }
    long long getK() const {
        return _k;
    }
    const std::string& getMetric() const {
        return _metric;
    }
    const std::string& getScoreField() const {
        return _scoreField;
    }

    DocumentSourceTopK(const boost::intrusive_ptr<ExpressionContext>& expCtx,
                       boost::intrusive_ptr<Expression> queryVectorExpr,
                       std::string path,
                       long long k,
                       std::string metric,
                       std::string scoreField);

private:
    boost::intrusive_ptr<Expression> _queryVectorExpr;
    std::string _path;
    long long _k;
    std::string _metric;
    std::string _scoreField;
};

}  // namespace mongo
