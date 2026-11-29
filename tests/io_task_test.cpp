#include <async/async_io.hpp>

#include <gtest/gtest.h>
namespace {

    class IntrusiveLifetimeProbe final : public shuttle::async::IntrusiveRefCounted {
    public:
        explicit IntrusiveLifetimeProbe(bool& destroyed) noexcept
            : destroyed{destroyed} {}

        ~IntrusiveLifetimeProbe() override {
            destroyed = true;
        }

        bool& destroyed;
    };

    class ImmediateIoToken final : public shuttle::async::IIoTaskToken<int> {
    public:
        explicit ImmediateIoToken(bool* destroyed = nullptr) noexcept
            : destroyed{destroyed} {}

        ~ImmediateIoToken() override {
            if (destroyed) {
                *destroyed = true;
            }
        }

        [[nodiscard]] bool isReady() const noexcept override {
            return true;
        }

        [[nodiscard]] bool awaitSuspend(
            std::coroutine_handle<>) noexcept override {
            return false;
        }

        [[nodiscard]] std::expected<int, shuttle::async::RuntimeResultCode>
        takeResult() override {
            if (cancelled) {
                return std::unexpected{
                    shuttle::async::RuntimeResultCode::operation_cancelled};
            }
            return 42;
        }

        void cancel() noexcept override {
            cancelled = true;
        }

        bool cancelled = false;
        bool* destroyed{};
    };

    TEST(IoTaskTest, AwaitsReadyOperationResult) {
        auto token =
            shuttle::async::IntrusivePtr<shuttle::async::IIoTaskToken<int>>::make<
                ImmediateIoToken>();
        shuttle::async::IoTask<int> task{
            std::move(token)};
        auto awaiter = std::move(task).operator co_await();

        ASSERT_TRUE(awaiter.await_ready());
        auto result = awaiter.await_resume();

        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, 42);
    }

    TEST(IoTaskTest, CancelRequestsCancellationOnToken) {
        auto token =
            shuttle::async::IntrusivePtr<shuttle::async::IIoTaskToken<int>>::make<
                ImmediateIoToken>();
        auto* const tokenObject =
            static_cast<ImmediateIoToken*>(token.get());
        shuttle::async::IoTask<int> task{std::move(token)};

        task.cancel();

        EXPECT_TRUE(tokenObject->cancelled);
        auto awaiter = std::move(task).operator co_await();
        auto result = awaiter.await_resume();
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
            result.error(),
            shuttle::async::RuntimeResultCode::operation_cancelled);
    }

    TEST(IoTaskTest, EmptyTaskReportsInvalidArgument) {
        shuttle::async::IoTask<int> task;
        auto awaiter = std::move(task).operator co_await();

        ASSERT_TRUE(awaiter.await_ready());
        auto result = awaiter.await_resume();

        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(
            result.error(),
            shuttle::async::RuntimeResultCode::invalid_argument);
    }

    TEST(IoTaskTest, AwaiterKeepsDerivedTokenAliveAfterTaskIsConsumed) {
        bool destroyed = false;
        auto token =
            shuttle::async::IntrusivePtr<shuttle::async::IIoTaskToken<int>>::make<
                ImmediateIoToken>(&destroyed);
        shuttle::async::IoTask<int> task{std::move(token)};

        {
            auto awaiter = std::move(task).operator co_await();
            EXPECT_FALSE(destroyed);
            auto result = awaiter.await_resume();
            ASSERT_TRUE(result.has_value());
            EXPECT_EQ(*result, 42);
            EXPECT_FALSE(destroyed);
        }

        EXPECT_TRUE(destroyed);
    }

    TEST(IntrusivePtrTest, StrongReferenceCanBeClonedAfterOwnerRelease) {
        bool destroyed = false;
        auto owner =
            shuttle::async::IntrusivePtr<
                shuttle::async::IntrusiveRefCounted>::make<
                    IntrusiveLifetimeProbe>(destroyed);
        auto reference = owner.tryGetStrongRef();
        ASSERT_TRUE(reference.has_value());

        owner.reset();
        auto clone = reference->tryClone();
        ASSERT_TRUE(clone.has_value());

        reference.reset();
        EXPECT_FALSE(destroyed);
        clone.reset();
        EXPECT_TRUE(destroyed);
    }

}
