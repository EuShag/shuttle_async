#include <async/task_state.hpp>

#include <cstdint>

#include <gtest/gtest.h>

namespace {

    using shuttle::async::CancellationState;
    using shuttle::async::ExecutionState;
    using shuttle::async::StateWord;

    TEST(StateWordTest, BuilderSetsIndependentFields) {
        StateWord state{ExecutionState::Running};

        state = state.with()
            .setExecutionState(ExecutionState::Suspend)
            .setCancellationState(CancellationState::CancelPending)
            .setCancellationDepth(17)
            .incrementEpoch();

        EXPECT_EQ(state.executionState(), ExecutionState::Suspend);
        EXPECT_EQ(state.cancellationState(), CancellationState::CancelPending);
        EXPECT_EQ(state.cancellationDepth(), 17U);
        EXPECT_EQ(state.epoch(), 1U);
    }

    TEST(StateWordTest, CancellationDepthDoesNotUnderflowOrOverflow) {
        StateWord state;
        auto builder = state.with();

        EXPECT_FALSE(builder.tryDecrementCancellationDepth());
        for (std::uint64_t depth = 0; depth < 0x7ff; ++depth) {
            ASSERT_TRUE(builder.tryIncrementCancellationDepth());
        }
        EXPECT_FALSE(builder.tryIncrementCancellationDepth());
        const StateWord saturated{static_cast<std::uint64_t const&>(builder)};
        EXPECT_EQ(saturated.cancellationDepth(), 0x7ffU);

        for (std::uint64_t depth = 0; depth < 0x7ff; ++depth) {
            ASSERT_TRUE(builder.tryDecrementCancellationDepth());
        }
        EXPECT_FALSE(builder.tryDecrementCancellationDepth());
    }

    TEST(StateWordTest, EpochWrapsWithinItsField) {
        constexpr std::uint64_t maxEpoch = 0xFFFFFFFFFFFFULL;
        StateWord state{maxEpoch << 16};

        state = state.with().incrementEpoch();

        EXPECT_EQ(state.epoch(), 0U);
    }

    TEST(StateWordTest, SettersPreserveUnrelatedFields) {
        StateWord state{0x123456789ABC0000ULL};
        state = state.with()
            .setExecutionState(ExecutionState::Running)
            .setCancellationState(CancellationState::Cancelled)
            .setCancellationDepth(7);
        const auto raw = static_cast<std::uint64_t const&>(state);

        EXPECT_EQ(state.epoch(), 0x123456789ABCULL);
        EXPECT_EQ(state.executionState(), ExecutionState::Running);
        EXPECT_EQ(state.cancellationState(), CancellationState::Cancelled);
        EXPECT_EQ(state.cancellationDepth(), 7U);
        EXPECT_EQ(raw & 0xFFFF000000000000ULL, 0x1234000000000000ULL);
    }

    TEST(StateWordTest, SettersMaskValuesToTheirBitFields) {
        StateWord state;
        state = state.with()
            .setExecutionState(0xFFU)
            .setCancellationDepth(0xFFFFU);

        EXPECT_EQ(static_cast<std::uint64_t const&>(state) & 0x7U, 0x7U);
        EXPECT_EQ(state.cancellationDepth(), 0x7FFU);
    }

}
