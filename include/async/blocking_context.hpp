#ifndef SHUTTLE_ASYNC_BLOCKING_CONTEXT_HPP
#define SHUTTLE_ASYNC_BLOCKING_CONTEXT_HPP

#include <atomic>
#include <coroutine>
#include <expected>
#include <optional>

#include "async/task.hpp"
#include "async/thread_pool_executor/notifier.hpp"

namespace shuttle::async {

    /// Blocks the calling thread until the task and its children complete.
    /// The result is returned as a value or a non-exceptional TaskStatus.
    template<typename T>
    [[nodiscard]] std::expected<T, TaskStatus> runBlocking(Task<T>&& task) {
        if (detail::CoroutineFrameStack::current()) {
            return std::unexpected(TaskStatus::nested_run_blocking);
        }

        class BlockingExecutor final : public IThreadPinnedExecutor {
            class BlockingJoinToken final : public IJoinToken {
            public:
                explicit BlockingJoinToken(BlockingExecutor& executor) noexcept
                    : m_executor(executor) {}

                void wait() noexcept override {
                    m_executor.runUntil(m_woken);
                }

                void wake() noexcept override {
                    m_woken.store(true, std::memory_order_release);
                    m_executor.m_notifier.notify_all();
                }

            private:
                BlockingExecutor& m_executor;
                std::atomic_bool m_woken{false};
            };

        public:
            BlockingExecutor() noexcept {
                m_executorGuard.emplace(this);
            }

            [[nodiscard]] Status execute(
                std::coroutine_handle<> coroutine) noexcept override {
                if (!coroutine) {
                    return std::unexpected(Error::invalid_coroutine_handle);
                }
                if (coroutine == std::noop_coroutine()) {
                    m_notifier.notify_all();
                    return {};
                }
                if (!m_queue.enqueue(detail::makeCoroutineWorkItem(coroutine))) {
                    return std::unexpected(Error::queue_enqueue_failed);
                }
                m_pendingCount.fetch_add(1, std::memory_order_release);
                m_notifier.notify_all();
                return {};
            }

            [[nodiscard]] bool createJoinToken(
                ScopedJoinToken& token) noexcept override {
                token.emplace<BlockingJoinToken>(*this);
                return true;
            }

        private:
            void runUntil(const std::atomic_bool& shouldStop) noexcept {
                if (!m_consumerToken) {
                    m_consumerToken.emplace(m_queue);
                }

                while (!shouldStop.load(std::memory_order_acquire)) {
                    detail::CoroutineWorkItem item;
                    if (m_pendingCount.load(std::memory_order_acquire) > 0 &&
                        m_queue.try_dequeue(*m_consumerToken, item)) {
                        m_pendingCount.fetch_sub(1, std::memory_order_acq_rel);
                        detail::resumeCoroutine(item);
                        continue;
                    }
                    m_notifier.wait([this, &shouldStop]() noexcept {
                        return shouldStop.load(std::memory_order_acquire) ||
                            m_pendingCount.load(std::memory_order_acquire) > 0;
                    });
                }
            }

            moodycamel::ConcurrentQueue<detail::CoroutineWorkItem> m_queue;
            std::optional<moodycamel::ConsumerToken> m_consumerToken;
            std::atomic_uint64_t m_pendingCount{0};
            Notifier m_notifier;
            std::optional<ThreadPinnedExecutorGuard> m_executorGuard;
        };

        auto handle = task.m_owner.m_coroHandle;
        if (!handle) {
            return std::unexpected(TaskStatus::allocation_failure);
        }

        std::optional<BlockingExecutor> localExecutor;
        IThreadPinnedExecutor* executor = IExecutor::getThreadPinnedExecutor();
        if (!executor) {
            localExecutor.emplace();
            executor = &*localExecutor;
        }

        JoinableCoroutineScope rootScope{nullptr, nullptr};
        auto* const frameStack = handle.promise().frameStack();
        rootScope->attachChild();
        frameStack->setCompletionCallback(
            rootScope.get(),
            [](void* context) noexcept {
                static_cast<CoroutineScope*>(context)->detachChild();
            });
        task.initCoroutineScope(*rootScope.get());
        frameStack->m_pExecutor = executor;

        const Status scheduled = executor->execute(handle);
        if (!scheduled) {
            detail::resumeCoroutine(
                detail::makeCoroutineWorkItem(
                    std::coroutine_handle<>::from_address(handle.address())));
        }

        rootScope->joinChildren();
        if (handle.promise().isCancelled()) {
            return std::unexpected(TaskStatus::cancelled);
        }

        if constexpr (std::is_void_v<T>) {
            handle.promise().takeValue();
            return {};
        }
        else {
            return std::expected<T, TaskStatus>{
                std::in_place, handle.promise().takeValue()};
        }
    }

}

#endif
