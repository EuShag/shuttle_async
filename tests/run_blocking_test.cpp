#include <async/blocking_context.hpp>

#include <atomic>
#include <coroutine>
#include <memory>
#include <thread>
#include <utility>

#include <gtest/gtest.h>

namespace {

    using shuttle::async::Task;

    Task<int> returnValue(int value) {
        co_return value;
    }

    Task<void> returnVoid() {
        co_return;
    }

    Task<int> awaitChild(int value) {
        auto result = co_await returnValue(value);
        if (!result) {
            co_return -1;
        }
        co_return *result + 1;
    }

    Task<int> awaitNestedChildren(int value) {
        auto result = co_await awaitChild(value);
        if (!result) {
            co_return -1;
        }
        co_return *result + 1;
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

    Task<shuttle::async::TaskStatus> callNestedRunBlocking(Task<int>* task) {
        auto result = shuttle::async::runBlocking(std::move(*task));
        if (result) {
            co_return shuttle::async::TaskStatus::cancelled;
        }
        co_return result.error();
    }

    struct WorkerResumeAwaitable {
        std::shared_ptr<std::atomic_bool> resumed;

        [[nodiscard]] bool await_ready() const noexcept {
            return false;
        }

        void await_suspend(std::coroutine_handle<> continuation) const {
            auto* const stack =
                shuttle::async::detail::CoroutineFrameStack::stackForFrame(
                    continuation.address());
            auto signal = resumed;
            std::thread([continuation, stack, signal = std::move(signal)] {
                shuttle::async::detail::resumeCoroutine({continuation, stack});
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

    TEST(RunBlockingTest, ReturnsTaskValue) {
        auto result = shuttle::async::runBlocking(returnValue(42));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 42);
    }

    TEST(RunBlockingTest, SupportsVoidTasks) {
        auto result = shuttle::async::runBlocking(returnVoid());

        EXPECT_TRUE(result.has_value());
    }

    TEST(RunBlockingTest, AwaitsChildTasks) {
        auto result = shuttle::async::runBlocking(awaitChild(10));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 11);
    }

    TEST(RunBlockingTest, AwaitsNestedChildTasks) {
        auto result = shuttle::async::runBlocking(awaitNestedChildren(10));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 12);
    }

    TEST(RunBlockingTest, ReturnsMoveOnlyResult) {
        auto result = shuttle::async::runBlocking(returnMoveOnlyValue());

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->value, 31);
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
        auto result = shuttle::async::runBlocking(awaitWorkerResume(resumed));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 64);
        while (!resumed->load(std::memory_order_acquire)) {
            resumed->wait(false, std::memory_order_acquire);
        }
    }

    TEST(RunBlockingTest, RejectsNestedInvocation) {
        auto nestedTask = returnValue(23);
        auto result = shuttle::async::runBlocking(callNestedRunBlocking(&nestedTask));

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(
            *result,
            shuttle::async::TaskStatus::nested_run_blocking);
    }

}
