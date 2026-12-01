#include "plume/plan/transfer/relation.hpp"

#include "plume/catalog/catalog.hpp"

#include <limits>

namespace plume::plan::transfer {

namespace {

// Every scan reachable from the root, depth-first and left to right.
std::vector<NodeId> CollectScans(const LogicalPlan &plan) {
    std::vector<NodeId> scans;
    std::vector<bool> visited(plan.size(), false);
    std::vector<NodeId> stack{plan.root};
    while (!stack.empty()) {
        const NodeId n = stack.back();
        stack.pop_back();
        if (visited[n]) {
            continue;
        }
        visited[n] = true;
        if (plan[n].kind == NodeKind::SCAN) {
            scans.push_back(n);
            continue;
        }
        const auto &inputs = plan[n].inputs;
        for (auto it = inputs.rbegin(); it != inputs.rend(); ++it) {
            stack.push_back(*it);
        }
    }
    return scans;
}

bool ExtendsChain(const Node &consumer) {
    return consumer.inputs.size() == 1 && consumer.kind != NodeKind::UNION;
}

} // namespace

RelationSet RelationSet::Discover(const LogicalPlan &plan) {
    const auto &consumers = plan.Consumers();
    RelationSet set;
    set.plan_ = &plan;

    auto add = [&](NodeId scan, const std::vector<NodeId> &chain, bool forked) {
        // The topmost estimate on the chain, else the source's row count.
        double card = std::numeric_limits<double>::infinity();
        for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
            if (plan[*it].estimated_rows) {
                card = static_cast<double>(*plan[*it].estimated_rows);
                break;
            }
        }
        const auto &source = *plan[scan].scan->source;
        if (card == std::numeric_limits<double>::infinity() && source.cardinality_total > 0) {
            card = static_cast<double>(source.cardinality_total);
        }
        Relation rel;
        rel.id = static_cast<uint32_t>(set.relations_.size());
        rel.scan = scan;
        rel.top = chain.back();
        rel.card = card;
        // A filter at a forked chain's scan would thin the other branches too.
        rel.filterable = !forked && source.type == catalog::DataSourceType::REMOTE_PARQUET;
        set.by_top_.emplace(rel.top, rel.id);
        set.relations_.push_back(rel);
    };

    auto walk = [&](auto &self, NodeId scan, std::vector<NodeId> chain, bool forked) -> void {
        const NodeId cur = chain.back();
        const std::vector<NodeId> next = cur == plan.root ? std::vector<NodeId>{} : consumers[cur];
        if (next.size() == 1 && ExtendsChain(plan[next[0]])) {
            chain.push_back(next[0]);
            self(self, scan, std::move(chain), forked);
            return;
        }
        add(scan, chain, forked);
        if (next.size() > 1) {
            for (NodeId c : next) {
                if (ExtendsChain(plan[c])) {
                    auto branch = chain;
                    branch.push_back(c);
                    self(self, scan, std::move(branch), /*forked=*/true);
                }
            }
        }
    };

    for (NodeId scan : CollectScans(plan)) {
        walk(walk, scan, {scan}, /*forked=*/false);
    }
    return set;
}

std::optional<uint32_t> RelationSet::FindByTop(NodeId top) const {
    auto it = by_top_.find(top);
    if (it == by_top_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<ScanColumn> RelationSet::ScanColumnOf(RelationColumn col) const {
    const Relation &rel = relations_[col.relation];
    auto traced = plan_->TraceToScan(rel.top, col.column);
    if (!traced || traced->scan != rel.scan) {
        return std::nullopt;
    }
    return traced;
}

RelationColumn RelationSet::Canonical(RelationColumn col) const {
    const auto scan_column = ScanColumnOf(col);
    if (!scan_column) {
        return col;
    }
    for (const auto &c : (*plan_)[relations_[col.relation].top].columns) {
        if (c.id == col.column) {
            break;
        }
        auto other = ScanColumnOf({col.relation, c.id});
        if (other && other->scan_column == scan_column->scan_column) {
            return {col.relation, c.id};
        }
    }
    return col;
}

} // namespace plume::plan::transfer
