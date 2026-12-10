#include <async/task.hpp>

#include <gtest/gtest.h>

namespace {

    shuttle::async::Task<int> produceValue() {
        co_return 42;
    }

    TEST(TaskOwnershipTest, UniqueTaskOwnsCoroutineFrame) {
        shuttle::async::UniqueTask<int> unique{
            shuttle::async::LaunchBuilder<int>{
                produceValue()}};

        EXPECT_TRUE(unique.hasHandle());
        EXPECT_NE(unique.node(), nullptr);
    }

    TEST(TaskOwnershipTest, PromotionToSharedTaskPreservesFrame) {
        shuttle::async::UniqueTask<int> unique{
            shuttle::async::LaunchBuilder<int>{
                produceValue()}};
        ASSERT_NE(unique.node(), nullptr);

        auto shared = std::move(unique).makeShared();

        EXPECT_FALSE(unique.hasHandle());
        ASSERT_TRUE(shared.hasHandle());
        auto copy = shared;
        EXPECT_TRUE(copy.hasHandle());
        EXPECT_EQ(shared.error(), shuttle::async::Error::no_error);
        EXPECT_EQ(copy.error(), shuttle::async::Error::no_error);
    }

    TEST(TaskOwnershipTest, CancellingCreatedUniqueTaskIsSafe) {
        shuttle::async::UniqueTask<int> unique{
            shuttle::async::LaunchBuilder<int>{
                produceValue()}};

        ASSERT_TRUE(unique.hasHandle());
        unique.cancel();

        EXPECT_TRUE(unique.hasHandle());
    }

    TEST(TaskOwnershipTest, EmptyTaskReportsNoHandle) {
        shuttle::async::UniqueTask<int> unique;
        shuttle::async::SharedTask<int> shared;

        EXPECT_FALSE(unique.hasHandle());
        EXPECT_FALSE(shared.hasHandle());
        EXPECT_EQ(unique.error(), shuttle::async::Error::no_error);
        EXPECT_EQ(shared.error(), shuttle::async::Error::no_error);
    }

}
