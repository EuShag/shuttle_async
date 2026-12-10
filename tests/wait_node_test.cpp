#include <async/detail/coroutine_node.hpp>
#include <async/detail/wait_node.hpp>

#include <barrier>
#include <thread>

#include <gtest/gtest.h>

namespace {

    class FrameFixture {
    public:
        FrameFixture() noexcept
            : m_frame(shuttle::async::detail::CoroutineNode::
                  allocateForCoroutine(
                      1, alignof(std::max_align_t))),
              m_node(m_frame
                  ? shuttle::async::detail::CoroutineNode::nodeForFrame(m_frame)
                  : nullptr) {}

        ~FrameFixture() {
            shuttle::async::detail::CoroutineNode::
                deallocateCoroutineFrame(m_frame);
        }

        [[nodiscard]] shuttle::async::detail::CoroutineNode* node() const noexcept {
            return m_node;
        }

    private:
        void* m_frame{};
        shuttle::async::detail::CoroutineNode* m_node{};
    };

    using WaitNode = shuttle::async::detail::WaitNode;

    TEST(WaitNodeTest, ConsumeResultTokenTransfersItsIdentifierOnce) {
        shuttle::async::ConsumeResultToken invalid;
        EXPECT_FALSE(invalid.valid());
        EXPECT_EQ(
            invalid.id(),
            shuttle::async::ConsumeResultToken::INVALID_ID);

        shuttle::async::ConsumeResultToken token{42};

        ASSERT_TRUE(token.valid());
        EXPECT_EQ(token.id(), 42U);

        shuttle::async::ConsumeResultToken moved{std::move(token)};

        EXPECT_FALSE(token.valid());
        EXPECT_EQ(
            token.id(),
            shuttle::async::ConsumeResultToken::INVALID_ID);
        EXPECT_TRUE(moved.valid());
        EXPECT_EQ(moved.id(), 42U);
    }

    TEST(WaitNodeTest, NotificationTransitionsWaitingNodeOnce) {
        FrameFixture frame;
        ASSERT_NE(frame.node(), nullptr);

        auto awaiter = WaitNode::create(*frame.node());
        ASSERT_TRUE(static_cast<bool>(awaiter));
        auto producer = awaiter.acquireProducer();
        ASSERT_TRUE(static_cast<bool>(producer));
        EXPECT_EQ(awaiter.phase(), WaitNode::Phase::Waiting);

        EXPECT_TRUE(producer.tryNotify());
        EXPECT_EQ(awaiter.phase(), WaitNode::Phase::Notified);
        EXPECT_FALSE(producer.tryNotify());
    }

    TEST(WaitNodeTest, ClosingNodePublishesClosedPhase) {
        FrameFixture frame;
        ASSERT_NE(frame.node(), nullptr);

        auto awaiter = WaitNode::create(*frame.node());
        ASSERT_TRUE(static_cast<bool>(awaiter));
        auto producer = awaiter.acquireProducer();
        ASSERT_TRUE(static_cast<bool>(producer));

        producer.notifyClosed();

        EXPECT_EQ(awaiter.phase(), WaitNode::Phase::Closed);
        EXPECT_TRUE(awaiter.isClosed());
        EXPECT_FALSE(producer.tryNotify());
    }

    TEST(WaitNodeTest, InvalidatedAwaiterCannotBeNotified) {
        FrameFixture frame;
        ASSERT_NE(frame.node(), nullptr);

        auto awaiter = WaitNode::create(*frame.node());
        ASSERT_TRUE(static_cast<bool>(awaiter));
        auto producer = awaiter.acquireProducer();
        ASSERT_TRUE(static_cast<bool>(producer));

        awaiter.reset();

        EXPECT_FALSE(producer.tryNotify());
    }

    TEST(WaitNodeTest, NotificationRacesAwaiterInvalidation) {
        FrameFixture frame;
        ASSERT_NE(frame.node(), nullptr);

        for (int iteration = 0; iteration < 256; ++iteration) {
            auto awaiter = WaitNode::create(*frame.node());
            ASSERT_TRUE(static_cast<bool>(awaiter));
            auto producer = awaiter.acquireProducer();
            ASSERT_TRUE(static_cast<bool>(producer));

            std::barrier start{2};
            bool notified = false;
            std::thread notifier{
                [producer = std::move(producer), &start, &notified]() mutable {
                    start.arrive_and_wait();
                    notified = producer.tryNotify();
                }};

            start.arrive_and_wait();
            awaiter.reset();
            notifier.join();
        }
    }

    TEST(WaitNodeTest, NotificationRacesClose) {
        FrameFixture frame;
        ASSERT_NE(frame.node(), nullptr);

        for (int iteration = 0; iteration < 256; ++iteration) {
            auto awaiter = WaitNode::create(*frame.node());
            ASSERT_TRUE(static_cast<bool>(awaiter));
            auto producer = awaiter.acquireProducer();
            ASSERT_TRUE(static_cast<bool>(producer));

            std::barrier start{3};
            std::thread notifier{[&] {
                start.arrive_and_wait();
                static_cast<void>(producer.tryNotify());
            }};
            std::thread closer{[&] {
                start.arrive_and_wait();
                producer.notifyClosed();
            }};

            start.arrive_and_wait();
            notifier.join();
            closer.join();

            const auto phase = awaiter.phase();
            EXPECT_TRUE(
                phase == WaitNode::Phase::Notified ||
                phase == WaitNode::Phase::Closed);
        }
    }

}
