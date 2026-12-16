#include "plume/plan/physical_plan.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"

#include <algorithm>
#include <sstream>

#ifdef PLUME_COLORED_PRINTS
#define ANSI_BOLD    "\033[1m"
#define ANSI_GRAY    "\033[38;5;251m"
#define ANSI_MAGENTA "\033[38;5;86m"
#define ANSI_CYAN    "\033[38;5;87m"
#define ANSI_BLUE    "\033[38;5;80m"
#define ANSI_RESET   "\033[0m"
#else
#define ANSI_BOLD    ""
#define ANSI_GRAY    ""
#define ANSI_MAGENTA ""
#define ANSI_CYAN    ""
#define ANSI_BLUE    ""
#define ANSI_RESET   ""
#endif

#define PRINT_BLUE(x) ANSI_BLUE << x << ANSI_RESET

namespace plume::plan {

//===----------------------------------------------------------------------===//
// Stage / LeafStage / MaterializedStage
//===----------------------------------------------------------------------===//

namespace {

std::string StageHeader(const Stage &s) {
    if (s.IsLeaf()) {
        const std::string st = SourceTypeName(static_cast<const LeafStage &>(s).scan->source->type);
        return "LEAF (" + st + ")";
    }
    if (s.IsMaterialized()) {
        return "MATERIALIZED (" + static_cast<const MaterializedStage &>(s).set_name + ")";
    }
    const std::string t = StageTypeName(s.type);
    return "STAGE (" + t + ")";
}

} // namespace

const char *StageTypeName(StageType s) {
    switch (s) {
    case StageType::COMMON:       return "COMMON";
    case StageType::JOIN:         return "JOIN";
    case StageType::LEAF:         return "LEAF";
    case StageType::UNION:        return "UNION";
    case StageType::MATERIALIZED: return "MATERIALIZED";
    }
    return "?";
}

bool Stage::PrunesByDynFilter() const {
    return std::any_of(dynamic_filter_inputs.begin(), dynamic_filter_inputs.end(),
                       [](const DynamicFilterInput &in) { return in.prune; });
}

bool Stage::RunsOnEmptyInput(size_t in_idx) const {
    for (const auto &op : pipeline.operators) {
        if (op->type == exec::OpType::AGGREGATE &&
            static_cast<const exec::AggregateTemplate &>(*op).group_keys.empty()) {
            return true;
        }
    }
    if (!LeadsWithJoin()) {
        return false;
    }
    switch (static_cast<const exec::JoinTemplate &>(*pipeline.operators[0]).kind) {
    case exec::JoinKind::OUTER:
        return true;
    case exec::JoinKind::LEFT:
    case exec::JoinKind::ANTI:
    case exec::JoinKind::SINGLE:
    case exec::JoinKind::MARK:
        return in_idx == 1; // every probe row survives an empty build side
    case exec::JoinKind::RIGHT:
    case exec::JoinKind::RIGHT_ANTI:
        return in_idx == 0; // every build row survives an empty probe side
    default:
        return false;
    }
}

std::vector<uint32_t> Stage::DynFilterSourceStages(bool prune_only) const {
    std::vector<uint32_t> out;
    for (const auto &in : dynamic_filter_inputs) {
        if (!prune_only || in.prune) {
            out.push_back(in.source_stage);
        }
    }
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
}

void Stage::Print(std::ostream &out, const std::string &prefix) const {
    if (LeadsWithJoin()) {
        auto join = std::static_pointer_cast<exec::JoinTemplate>(pipeline.operators[0]);
        out << PRINT_BLUE(prefix) << "schema_left:  " << pipeline.input_schema.ToString() << '\n';
        out << PRINT_BLUE(prefix) << "schema_right: " << join->right_schema.ToString() << '\n';
    } else {
        out << PRINT_BLUE(prefix) << "schema_in:    " << pipeline.input_schema.ToString() << '\n';
    }
    out << PRINT_BLUE(prefix) << "schema_out:   " << output_schema.ToString() << '\n';
    
    if (pipeline.output_split.partitions > 1) {
        out << PRINT_BLUE(prefix) << "split:        " << pipeline.output_split.partitions << " partitions by [";
        const auto &keys = pipeline.output_split.key_columns;
        for (size_t i = 0; i < keys.size(); i++) {
            out << (i ? ", " : "") << keys[i];
        }
        out << "]\n";
    }

    if (!dynamic_filter_inputs.empty()) {
        out << PRINT_BLUE(prefix) << ANSI_GRAY << "─────\n" << ANSI_RESET;
        out << PRINT_BLUE(prefix) << "dynamic filters applied:\n";
        const auto &in_cols = pipeline.input_schema.columns;
        for (const auto &in : dynamic_filter_inputs) {
            out << PRINT_BLUE(prefix) << " #" << in.filter_id << ": ";
            if (in.scan_column < in_cols.size()) {
                out << in_cols[in.scan_column].name;
            } else {
                out << '#' << in.scan_column;
            }
            out << " (file column " << in.file_column << ") ← Stage #" << in.source_stage;
            if (in.prune) {
                out << " [PRUNE]";
            }
            out << '\n';
        }
    }
    if (!dynamic_filter_outputs.empty()) {
        if (dynamic_filter_inputs.empty()) {
            out << PRINT_BLUE(prefix) << ANSI_GRAY << "─────\n" << ANSI_RESET;
        }
        out << PRINT_BLUE(prefix) << "dynamic filters produced:\n";
        for (uint32_t f : dynamic_filter_outputs) {
            out << PRINT_BLUE(prefix) << " #" << f << '\n';
        }
    }

    out << PRINT_BLUE(prefix) << ANSI_GRAY << "─────\n" << ANSI_RESET;
    out << PRINT_BLUE(prefix) << "operators:\n";
    Schema current = pipeline.input_schema;
    for (size_t i = 0; i < pipeline.operators.size(); i++) {
        const auto &op = pipeline.operators[i];
        out << PRINT_BLUE(prefix) << ANSI_CYAN << ' ' << i << ": " << op->ToString(&current) << '\n' << ANSI_RESET;
        current = op->SchemaAfter(std::move(current));
    }
}

std::string Stage::ToString(const std::string &prefix) const {
    std::ostringstream out;
    Print(out, prefix);
    return out.str();
}

void LeafStage::Print(std::ostream &out, const std::string &prefix) const {
    const auto &src = *scan->source;
    if (src.type == SourceType::LOCAL_TABLE) {
        out << PRINT_BLUE(prefix) << "table:        " << src.name << " (local)\n";
    } else {
        out << PRINT_BLUE(prefix) << "path:         " << src.name << '\n';
    }
    out << PRINT_BLUE(prefix) << "src_splits:   " << source_splits << '\n';
    Stage::Print(out, prefix);
}

std::string LeafStage::ToString(const std::string &prefix) const {
    std::ostringstream out;
    Print(out, prefix);
    return out.str();
}

//===----------------------------------------------------------------------===//
// PhysicalPlan
//===----------------------------------------------------------------------===//

namespace {

static void PrintStageTree(std::ostream &out, const PhysicalPlan &plan, size_t idx,
                           const std::string &indent, bool is_last,
                           const std::string &label = "") {
    const Stage *stage = plan.stages.at(idx).get();

    // header line
    const std::string connector = indent.empty() ? "" : (is_last ? "┗━ " : "┣━ ");
    out << ANSI_BLUE << indent << connector << ANSI_RESET ANSI_BOLD ANSI_MAGENTA 
        << "Stage #" << idx << ANSI_RESET << " " << StageHeader(*stage);
    if (!label.empty()) out << " " << label;
    out << '\n';

    const std::string child_ident = indent + (is_last || indent.empty() ? "   " : "┃  ");
    const std::string body_ident = child_ident + (stage->input_stages.empty() ? "  " : "┃ ");

    stage->Print(out, body_ident);

    // print children
    if (!stage->input_stages.empty()) {
        out << PRINT_BLUE(body_ident) << '\n';
        for (size_t i = 0; i < stage->input_stages.size(); i++) {
            bool child_last = (i + 1 == stage->input_stages.size());
            std::string child_label;
            if (stage->LeadsWithJoin() && stage->input_stages.size() == 2)
                child_label = (i == 0) ? "← probe" : "← build";
            PrintStageTree(out, plan, stage->input_stages[i], child_ident, child_last, child_label);
            
            if (!child_last) out << ANSI_BLUE << child_ident << "│\n" << ANSI_RESET;
        }
    }
}

} // namespace

std::string PhysicalPlan::OutputName(size_t stage) const {
    if (stages[stage]->IsMaterialized()) {
        return static_cast<const MaterializedStage &>(*stages[stage]).set_name;
    }
    const std::string idx = std::to_string(stage);
    return aqe_round == 0 ? "out_" + idx : "out_r" + std::to_string(aqe_round) + "_" + idx;
}

std::string PhysicalPlan::ToString() const {
    std::ostringstream out;
    out << "PhysicalPlan (" << stages.size() << " stage" << (stages.size() == 1 ? "" : "s");

    if (aqe_round > 0) {
        out << ", aqe_round=" << aqe_round;
    }

    if (output_stages.size() == 1 && output_stages[0] == root_idx) {
        out << ", root=" << root_idx;
    } else {
        out << ", outputs=[";
        for (size_t i = 0; i < output_stages.size(); i++) {
            out << (i ? "," : "") << output_stages[i];
        }
        out << "]";
    }
    out << '\n';
    
    out << "output: " << output_schema.ToString() << '\n';
    for (size_t s : output_stages) {
        out << '\n';
        PrintStageTree(out, *this, s, "", true);
    }
    out << '\n';

    return out.str();
}

} // namespace plume::plan
