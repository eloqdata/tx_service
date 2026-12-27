/**
 * @file LeaderTerms-Test.cpp
 * @brief Deterministic checks of the leader term and the candidate leader
 * term a node reads for a node group while it passes from candidate leader to
 * leader, and of which transactions TransactionExecution::CheckLeaderTerm()
 * accepts for each pair of terms.
 *
 * The checks set the terms of the test node's own node group directly, the way
 * the cc node sets them at leader start, replay finish and stepdown, and
 * restore them before the node shuts down.
 */
#include "harness/test_node.h"
#include "sharder.h"
#include "tx_execution.h"
#include "tx_util.h"

// After the engine's headers: Catch2's CHECK must replace the glog CHECK they
// bring in.
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <memory>

using namespace txservice;
using namespace txservice::test;

namespace
{
/**
 * @brief Sets this node's leader term and candidate leader term of a node
 * group.
 *
 * @param ng_id The node group.
 * @param leader The leader term; -1 if this node does not lead the group.
 * @param candidate The candidate leader term; -1 if this node is not replaying
 * the group's log.
 */
void SetTerms(NodeGroupId ng_id, int64_t leader, int64_t candidate)
{
    Sharder::Instance().SetLeaderTerm(ng_id, leader);
    Sharder::Instance().SetCandidateTerm(ng_id, candidate);
}

/**
 * @brief Promotes this node from candidate leader to leader of a node group,
 * in the order CcNode::FinishLogGroupReplay() uses: the leader term is stored
 * before the candidate leader term is cleared.
 *
 * @param ng_id The node group.
 * @param term The term in which this node was elected.
 */
void Promote(NodeGroupId ng_id, int64_t term)
{
    Sharder::Instance().SetLeaderTerm(ng_id, term);
    Sharder::Instance().SetCandidateTerm(ng_id, -1);
}

/**
 * @brief Restores a node group's terms when the check ends, also when an
 * assertion fails, so the test node shuts down as the leader it started as.
 */
struct TermsRestorer
{
    ~TermsRestorer()
    {
        SetTerms(ng_id_, terms_.leader_, terms_.candidate_);
    }

    NodeGroupId ng_id_;     ///< The node group whose terms are restored.
    NodeGroupTerms terms_;  ///< The terms to restore.
};

/**
 * @brief A transaction number whose coordinator is the given node group, as
 * TransactionExecution::TxCcNodeId() decodes it.
 *
 * @param ng_id The node group.
 * @return The transaction number.
 */
uint64_t TxnOfNodeGroup(NodeGroupId ng_id)
{
    return (static_cast<uint64_t>(ng_id) << 42) | 1;
}

/**
 * @brief The single test node of this process; main() shuts it down after the
 * test cases have run, before static destruction begins.
 *
 * The engine's Sharder is a process-wide singleton whose RPC services register
 * once, so a process can bring up only one TestNode (see
 * TestNodeSmoke-Test.cpp). Both test cases share this one.
 */
std::unique_ptr<TestNode> test_node;

/**
 * @brief The single test node of this process, brought up on first use, so
 * that listing the test cases does not start a node.
 *
 * @return The test node.
 */
TestNode &Node()
{
    if (test_node == nullptr)
    {
        test_node = std::make_unique<TestNode>(TestNodeOptions{}.CoreNum(1));
    }
    return *test_node;
}
}  // namespace

TEST_CASE(
    "LeaderTerms never misses the term when the candidate leader is "
    "promoted between its two loads",
    "[leader_terms]")
{
    Node();
    Sharder &sharder = Sharder::Instance();
    const NodeGroupId ng_id = sharder.NativeNodeGroup();
    const NodeGroupTerms initial = sharder.LeaderTerms(ng_id);
    REQUIRE(initial.leader_ > 0);
    REQUIRE(initial.candidate_ < 0);
    TermsRestorer restorer{ng_id, initial};
    const int64_t term = initial.leader_ + 1;

    // The promotion lands between the two loads. Read leader term first,
    // the pair would be (-1, -1): the leader term loaded before it was set,
    // the candidate leader term loaded after it was cleared.
    SetTerms(ng_id, -1, term);
    NodeGroupTerms terms =
        sharder.LeaderTerms(ng_id, [&] { Promote(ng_id, term); });
    CHECK(terms.candidate_ == term);
    CHECK(terms.leader_ == term);
    CHECK(terms.LeadershipTerm() == term);
    CHECK_FALSE(terms.Replaying());

    // The promotion lands after both loads: the node is still replaying.
    SetTerms(ng_id, -1, term);
    terms = sharder.LeaderTerms(ng_id);
    CHECK(terms.candidate_ == term);
    CHECK(terms.leader_ < 0);
    CHECK(terms.LeadershipTerm() == term);
    CHECK(terms.Replaying());

    // The promotion lands before both loads: the node leads the group.
    Promote(ng_id, term);
    terms = sharder.LeaderTerms(ng_id);
    CHECK(terms.candidate_ < 0);
    CHECK(terms.leader_ == term);
    CHECK(terms.LeadershipTerm() == term);
    CHECK_FALSE(terms.Replaying());
}

TEST_CASE(
    "CheckLeaderTerm accepts a recovered transaction only in its own "
    "term",
    "[leader_terms]")
{
    Node();
    Sharder &sharder = Sharder::Instance();
    const NodeGroupId ng_id = sharder.NativeNodeGroup();
    const NodeGroupTerms initial = sharder.LeaderTerms(ng_id);
    REQUIRE(initial.leader_ > 0);
    REQUIRE(initial.candidate_ < 0);
    const int64_t term = initial.leader_;

    // A transaction that replay recovered in the node's current term.
    TransactionExecution *recovered = Node().Service()->NewTx();
    recovered->SetRecoverTxState(TxnOfNodeGroup(ng_id), term, 1);
    REQUIRE(recovered->TxStatus() == TxnStatus::Recovering);
    REQUIRE(recovered->TxCcNodeId() == ng_id);

    // An ordinary transaction, begun while the node leads the group.
    TxHandle ordinary = Node().BeginTx();
    REQUIRE(ordinary.Txm()->TxTerm() == term);

    {
        TermsRestorer restorer{ng_id, initial};

        SECTION("the node leads the group in the transaction's term")
        {
            SetTerms(ng_id, term, -1);
            CHECK(recovered->CheckLeaderTerm());
            CHECK(ordinary.Txm()->CheckLeaderTerm());
        }

        SECTION("the node replays the group's log in the transaction's term")
        {
            // Only a recovered transaction runs before replay has finished.
            SetTerms(ng_id, -1, term);
            CHECK(recovered->CheckLeaderTerm());
            CHECK_FALSE(ordinary.Txm()->CheckLeaderTerm());
        }

        SECTION("the node lost the group and replays it in a newer term")
        {
            // The newer term's replay recovers the transaction again; the
            // one recovered in the older term must stop.
            SetTerms(ng_id, -1, term + 1);
            CHECK_FALSE(recovered->CheckLeaderTerm());
            CHECK_FALSE(ordinary.Txm()->CheckLeaderTerm());
        }

        SECTION("the node lost the group and leads it in a newer term")
        {
            SetTerms(ng_id, term + 1, -1);
            CHECK_FALSE(recovered->CheckLeaderTerm());
            CHECK_FALSE(ordinary.Txm()->CheckLeaderTerm());
        }

        SECTION("the node neither leads the group nor replays its log")
        {
            SetTerms(ng_id, -1, -1);
            CHECK_FALSE(recovered->CheckLeaderTerm());
            CHECK_FALSE(ordinary.Txm()->CheckLeaderTerm());
        }
    }

    // Both transactions end in the term they were begun in.
    txservice::AbortTx(recovered);
    CHECK(ordinary.Commit());
}

/**
 * @brief Runs the Catch2 session, then shuts the test node down if a test
 * case brought it up.
 *
 * @param argc Argument count.
 * @param argv Arguments.
 * @return Catch2's exit code.
 */
int main(int argc, char **argv)
{
    const int result = Catch::Session().run(argc, argv);
    test_node.reset();
    return result;
}
