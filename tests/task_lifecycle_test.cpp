#include <async/blocking_context.hpp>

#include <gtest/gtest.h>

namespace {

    struct SectionSnapshot {
        shuttle::async::CancellationState enteredState{};
        std::uint64_t enteredDepth{};
        shuttle::async::CancellationState exitedState{};
        std::uint64_t exitedDepth{};
        bool entered{};
        bool exited{};
    };

    struct CancellationSectionAwaitable {
        SectionSnapshot* snapshot{};
        bool cleanup{};
        shuttle::async::TaskControlBlockBase* promise{};

        [[nodiscard]] bool await_ready() const noexcept {
            return false;
        }

        template<typename Promise>
        [[nodiscard]] bool await_suspend(
            std::coroutine_handle<Promise> coroutine) noexcept {
            promise = &coroutine.promise();
            snapshot->entered = cleanup
                ? promise->enterCleanupSection()
                : promise->enterNonCancellableSection();
            shuttle::async::StateWord enteredState{
                promise->node()->m_state.load(std::memory_order_acquire)};
            snapshot->enteredState = enteredState.cancellationState();
            snapshot->enteredDepth = enteredState.cancellationDepth();

            const bool cancellationRequested = cleanup
                ? promise->leaveCleanupSection()
                : promise->leaveNonCancellableSection();
            snapshot->exited = !cancellationRequested;
            shuttle::async::StateWord exitedState{
                promise->node()->m_state.load(std::memory_order_acquire)};
            snapshot->exitedState = exitedState.cancellationState();
            snapshot->exitedDepth = exitedState.cancellationDepth();
            return false;
        }

        void await_resume() const noexcept {}
    };

    shuttle::async::Task<SectionSnapshot> exerciseSection(
        bool cleanup) {
        SectionSnapshot snapshot{};
        co_await CancellationSectionAwaitable{&snapshot, cleanup};
        co_return snapshot;
    }

    TEST(TaskLifecycleTest, NonCancellableSectionRestoresActiveState) {
        auto result = shuttle::async::runBlocking(
            exerciseSection(false));

        ASSERT_TRUE(result.has_value());
        EXPECT_TRUE(result->entered);
        EXPECT_EQ(result->enteredState, shuttle::async::CancellationState::NonCancellable);
        EXPECT_EQ(result->enteredDepth, 1U);
        EXPECT_TRUE(result->exited);
        EXPECT_EQ(result->exitedState, shuttle::async::CancellationState::Active);
        EXPECT_EQ(result->exitedDepth, 0U);
    }

    TEST(TaskLifecycleTest, CleanupSectionRestoresActiveState) {
        auto result = shuttle::async::runBlocking(
            exerciseSection(true));

        ASSERT_TRUE(result.has_value());
        EXPECT_TRUE(result->entered);
        EXPECT_EQ(result->enteredState, shuttle::async::CancellationState::NonCancellable);
        EXPECT_EQ(result->enteredDepth, 1U);
        EXPECT_TRUE(result->exited);
        EXPECT_EQ(result->exitedState, shuttle::async::CancellationState::Active);
        EXPECT_EQ(result->exitedDepth, 0U);
    }

}
