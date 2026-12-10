#include <async/one_thread_executor.hpp>
#include <async/task.hpp>

#include <chrono>
#include <condition_variable>
#include <gtest/gtest.h>
#include <mutex>

namespace {

    using shuttle::async::Error;
    using shuttle::async::OneThreadExecutor;

    shuttle::async::Task<int> taskForExecutor() {
        co_return 42;
    }

    TEST(OneThreadExecutorTest, RejectsInvalidHandle) {
        OneThreadExecutor executor;

        auto status = executor.execute({});

        ASSERT_FALSE(status.has_value());
        EXPECT_EQ(status.error(), Error::invalid_coroutine_handle);
    }

    TEST(OneThreadExecutorTest, RejectsWorkBeforeStart) {
        OneThreadExecutor executor;

        auto status = executor.execute(std::noop_coroutine());

        ASSERT_FALSE(status.has_value());
        EXPECT_EQ(status.error(), Error::executor_stopped);
    }

    TEST(OneThreadExecutorTest, StartIsIdempotentAndAcceptsNoopWork) {
        OneThreadExecutor executor;

        ASSERT_TRUE(executor.start().has_value());
        EXPECT_TRUE(executor.start().has_value());
        EXPECT_TRUE(executor.execute(std::noop_coroutine()).has_value());
    }

    TEST(OneThreadExecutorTest, RunsTaskOnWorkerAndPublishesCompletion) {
        struct CompletionSignal {
            std::mutex mutex;
            std::condition_variable condition;
            bool completed = false;
        } completion;

        shuttle::async::UniqueTask<int> task{
            shuttle::async::LaunchBuilder<int>{
                taskForExecutor()}};
        auto* const node = task.node();
        ASSERT_NE(node, nullptr);

        OneThreadExecutor executor;
        ASSERT_TRUE(executor.start().has_value());
        node->setCompletionCallback(
            &completion,
            [](void* context, shuttle::async::TaskControlBlockBase*) noexcept {
                auto& signal = *static_cast<CompletionSignal*>(context);
                {
                    std::lock_guard lock{signal.mutex};
                    signal.completed = true;
                }
                signal.condition.notify_one();
            });
        node->m_pExecutor = &executor;

        ASSERT_TRUE(executor.execute(node->activeCoroutine()).has_value());
        {
            std::unique_lock lock{completion.mutex};
            ASSERT_TRUE(completion.condition.wait_for(
                lock, std::chrono::seconds{2}, [&completion] {
                    return completion.completed;
                }));
        }

        EXPECT_EQ(
            shuttle::async::StateWord{
                node->m_state.load(std::memory_order_acquire)}
                .executionState(),
            shuttle::async::ExecutionState::Completed);
    }

}
