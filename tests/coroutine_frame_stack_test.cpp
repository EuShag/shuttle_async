#include <async/detail/coroutine_frame_stack.hpp>

#include <cstddef>

#include <gtest/gtest.h>

namespace {

    using shuttle::async::detail::CoroutineFrameStack;

    TEST(CoroutineFrameStackTest, TracksFrameStackAndAlignment) {
        void* const frame = CoroutineFrameStack::allocateForCoroutine(96, 64);
        ASSERT_NE(frame, nullptr);
        auto* const stack = CoroutineFrameStack::stackForFrame(frame);

        EXPECT_NE(stack, nullptr);
        EXPECT_EQ(reinterpret_cast<std::uintptr_t>(frame) % 64U, 0U);

        CoroutineFrameStack::ContextGuard context{stack};
        void* const nestedFrame = stack->allocateForCoroutine(32, 32);
        ASSERT_NE(nestedFrame, nullptr);
        EXPECT_EQ(CoroutineFrameStack::stackForFrame(nestedFrame), stack);

        CoroutineFrameStack::deallocateCoroutineFrame(nestedFrame);
        CoroutineFrameStack::deallocateCoroutineFrame(frame);
    }

    TEST(CoroutineFrameStackTest, ContextGuardRestoresPreviousStack) {
        void* const firstFrame = CoroutineFrameStack::allocateForCoroutine(8);
        ASSERT_NE(firstFrame, nullptr);
        auto* const firstStack = CoroutineFrameStack::stackForFrame(firstFrame);
        EXPECT_EQ(CoroutineFrameStack::current(), nullptr);

        {
            CoroutineFrameStack::ContextGuard firstGuard{firstStack};
            EXPECT_EQ(CoroutineFrameStack::current(), firstStack);

            void* const nestedFrame = CoroutineFrameStack::allocateForCoroutine(8);
            ASSERT_NE(nestedFrame, nullptr);
            EXPECT_EQ(CoroutineFrameStack::stackForFrame(nestedFrame), firstStack);
            CoroutineFrameStack::deallocateCoroutineFrame(nestedFrame);

            {
                CoroutineFrameStack::ContextGuard emptyGuard{nullptr};
                EXPECT_EQ(CoroutineFrameStack::current(), nullptr);
            }
            EXPECT_EQ(CoroutineFrameStack::current(), firstStack);
        }

        EXPECT_EQ(CoroutineFrameStack::current(), nullptr);
        CoroutineFrameStack::deallocateCoroutineFrame(firstFrame);
    }

    TEST(CoroutineFrameStackTest, DeferredLaunchAllocatesIndependentStack) {
        void* const parentFrame = CoroutineFrameStack::allocateForCoroutine(8);
        ASSERT_NE(parentFrame, nullptr);
        auto* const parentStack = CoroutineFrameStack::stackForFrame(parentFrame);

        {
            CoroutineFrameStack::ContextGuard context{parentStack};
            CoroutineFrameStack::DeferredLaunchGuard deferred;
            void* const childFrame = CoroutineFrameStack::allocateForCoroutine(8);
            ASSERT_NE(childFrame, nullptr);
            auto* const childStack = CoroutineFrameStack::stackForFrame(childFrame);
            EXPECT_NE(childStack, parentStack);
            CoroutineFrameStack::deallocateCoroutineFrame(childFrame);
        }

        CoroutineFrameStack::deallocateCoroutineFrame(parentFrame);
    }

}
