#include <async/blocking_context.hpp>
#include <async/detail/coroutine_node.hpp>

#include <cstddef>
#include <utility>

#include <gtest/gtest.h>

namespace {

    using shuttle::async::detail::CoroutineNode;

    struct FrameAllocationResult {
        bool independentNodes{};
        bool aligned{};
    };

    shuttle::async::Task<void> deallocatesFramesOutOfOrder(
        FrameAllocationResult* result) {
        void* const first = CoroutineNode::allocateForCoroutine(
            96, 64);
        void* const second = CoroutineNode::allocateForCoroutine(
            192, 128);
        if (first == nullptr || second == nullptr) {
            CoroutineNode::deallocateCoroutineFrame(first);
            CoroutineNode::deallocateCoroutineFrame(second);
            co_return;
        }

        result->independentNodes =
            CoroutineNode::nodeForFrame(first)
            != CoroutineNode::nodeForFrame(second);
        result->aligned =
            reinterpret_cast<std::uintptr_t>(first) % 64U == 0
            && reinterpret_cast<std::uintptr_t>(second) % 128U == 0;
        CoroutineNode::deallocateCoroutineFrame(first);
        CoroutineNode::deallocateCoroutineFrame(second);
    }

    TEST(CoroutineNodeTest, TracksCoroutineNodeAndAlignment) {
        void* const frame = CoroutineNode::allocateForCoroutine(
            96, 64);
        ASSERT_NE(frame, nullptr);
        auto* const node = CoroutineNode::nodeForFrame(frame);

        EXPECT_NE(node, nullptr);
        EXPECT_EQ(reinterpret_cast<std::uintptr_t>(frame) % 64U, 0U);

        CoroutineNode::deallocateCoroutineFrame(frame);
    }

    TEST(CoroutineNodeTest, AllocatesIndependentNodes) {
        void* const frame = CoroutineNode::allocateForCoroutine(
            8, alignof(std::max_align_t));
        ASSERT_NE(frame, nullptr);
        void* const secondFrame = CoroutineNode::allocateForCoroutine(
            8, alignof(std::max_align_t));
        ASSERT_NE(secondFrame, nullptr);
        EXPECT_NE(
            CoroutineNode::nodeForFrame(frame),
            CoroutineNode::nodeForFrame(secondFrame));
        CoroutineNode::deallocateCoroutineFrame(secondFrame);
        CoroutineNode::deallocateCoroutineFrame(frame);
    }

    TEST(CoroutineNodeTest, UsesIndependentNodesAndMimallocFrames) {
        FrameAllocationResult allocationResult{};
        auto task = deallocatesFramesOutOfOrder(
            &allocationResult);
        auto result = shuttle::async::runBlocking(
            std::move(task));

        ASSERT_TRUE(result.has_value());
        EXPECT_TRUE(allocationResult.independentNodes);
        EXPECT_TRUE(allocationResult.aligned);
    }

}
