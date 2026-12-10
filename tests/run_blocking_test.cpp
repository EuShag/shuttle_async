#include <async/blocking_context.hpp>
#include <async/coroutine_scope.hpp>
#include <async/i_executor.hpp>
#include <async/task.hpp>

#include <atomic>
#include <coroutine>
#include <memory>
#include <thread>
#include <utility>

#include <gtest/gtest.h>

namespace {

    using shuttle::async::CoroutineScope;
    using shuttle::async::Task;

    Task<int> returnValue(int value) {
        co_return value;
    }

    Task<void> returnVoid() {
        co_return;
    }

    Task<int> awaitChild(int value) {
        co_return (co_await returnValue(value)).value() + 1;
    }

    Task<int> awaitNestedChild() {
        co_return (co_await awaitChild(37)).value() + 1;
    }

    Task<int> invokeNestedRunBlocking() {
        co_return shuttle::async::runBlocking(returnValue(23)).value();
    }

    Task<void> countCompletion(std::atomic<int>* completions) {
        completions->fetch_add(1, std::memory_order_relaxed);
        co_return;
    }

    struct MoveOnlyValue {
        explicit MoveOnlyValue(int value) noexcept : value(value) {}
        MoveOnlyValue(MoveOnlyValue&&) noexcept = default;
        MoveOnlyValue& operator=(MoveOnlyValue&&) noexcept = default;
        MoveOnlyValue(MoveOnlyValue const&) = delete;
        MoveOnlyValue& operator=(MoveOnlyValue const&) = delete;

        int value;
    };

    Task<MoveOnlyValue> returnMoveOnlyValue() {
        co_return MoveOnlyValue{31};
    }

    struct WorkerResumeAwaitable {
        std::shared_ptr<std::atomic_bool> resumed;

        [[nodiscard]] bool await_ready() const noexcept {
            return false;
        }

        void await_suspend(std::coroutine_handle<> continuation) const {
            auto signal = resumed;
            std::thread([continuation, signal = std::move(signal)] {
                shuttle::async::detail::resumeCoroutine({continuation});
                signal->store(true, std::memory_order_release);
                signal->notify_one();
            }).detach();
        }

        [[nodiscard]] int await_resume() const noexcept {
            return 64;
        }
    };

    Task<int> awaitWorkerResume(std::shared_ptr<std::atomic_bool> resumed) {
        co_return co_await WorkerResumeAwaitable{std::move(resumed)};
    }

    struct CancelFromScopeAwaitable {
        CoroutineScope& scope;
        bool& cancelled;
        shuttle::async::TaskControlBlockBase* controlBlock{};

        bool await_ready() const noexcept {
            return false;
        }

        template<typename Promise>
        bool await_suspend(std::coroutine_handle<Promise> coroutine) noexcept {
            controlBlock = &coroutine.promise();
            return coroutine.promise().trySuspend(
                []() noexcept { return false; },
                [this](shuttle::async::detail::CoroutineNode*) noexcept {
                    scope.cancelAll();
                });
        }

        void await_resume() const noexcept {
            cancelled = controlBlock->isCancelled();
        }
    };

    Task<void> cancelWhenStarted(CoroutineScope& scope, bool& cancelled) {
        co_await CancelFromScopeAwaitable{scope, cancelled};
    }

    Task<int> spawnAndJoinChildren(std::atomic<int>& completions) {
        auto* executor = shuttle::async::IExecutor::getThreadPinnedExecutor();
        CoroutineScope scope{*executor};
        if (!scope.spawn(countCompletion(&completions)) ||
            !scope.spawn(countCompletion(&completions))) {
            co_return -1;
        }
        co_await scope.join();
        co_return completions.load(std::memory_order_relaxed);
    }

    Task<bool> cancelChildren() {
        auto* executor = shuttle::async::IExecutor::getThreadPinnedExecutor();
        CoroutineScope scope{*executor};
        bool childCancelled = false;
        if (!scope.spawn(cancelWhenStarted(scope, childCancelled))) {
            co_return false;
        }
        co_await scope.join();
        co_return childCancelled;
    }

    TEST(RunBlockingTest, ReturnsValueFromTask) {
        EXPECT_EQ(shuttle::async::runBlocking(returnValue(42)), 42);
    }

    TEST(RunBlockingTest, WaitsForVoidTask) {
        EXPECT_TRUE(shuttle::async::runBlocking(returnVoid()).has_value());
    }

    TEST(RunBlockingTest, RunsNestedAwaitChain) {
        EXPECT_EQ(shuttle::async::runBlocking(awaitNestedChild()).value(), 39);
    }

    TEST(RunBlockingTest, ReturnsMoveOnlyResult) {
        auto result = shuttle::async::runBlocking(returnMoveOnlyValue());

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->value, 31);
    }

    TEST(RunBlockingTest, AllowsNestedRunBlocking) {
        EXPECT_EQ(shuttle::async::runBlocking(invokeNestedRunBlocking()), 23);
    }

    TEST(RunBlockingTest, ScopeSpawnRunsChildrenAndJoinWaitsForThem) {
        std::atomic<int> completions{};

        EXPECT_EQ(
            shuttle::async::runBlocking(spawnAndJoinChildren(completions)),
            2);
        EXPECT_EQ(completions.load(std::memory_order_relaxed), 2);
    }

    TEST(RunBlockingTest, ScopeCancellationCancelsChildren) {
        EXPECT_TRUE(shuttle::async::runBlocking(cancelChildren()));
    }

    TEST(RunBlockingTest, CanBeCalledSequentiallyOnSameThread) {
        for (int value = 0; value < 32; ++value) {
            auto result = shuttle::async::runBlocking(returnValue(value));

            ASSERT_TRUE(result.has_value());
            EXPECT_EQ(*result, value);
        }
    }

    TEST(RunBlockingTest, CompletesAfterWorkerResumesTask) {
        auto resumed = std::make_shared<std::atomic_bool>(false);
        auto result = shuttle::async::runBlocking(
            awaitWorkerResume(resumed));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 64);
        while (!resumed->load(std::memory_order_acquire)) {
            resumed->wait(false, std::memory_order_acquire);
        }
    }

    TEST(RunBlockingTest, ExecutesOnCallingThread) {
        const auto callingThread = std::this_thread::get_id();
        auto task = [&]() -> Task<std::thread::id> {
            co_return std::this_thread::get_id();
        };

        EXPECT_EQ(shuttle::async::runBlocking(task()), callingThread);
    }

}
